use std::collections::HashMap;

use crate::ascii::{collect_with_tolerance, open_text, read_line};
use crate::dsg::{
    build_ragged_dsg, scatter_orthogonal_timeseries, OrthogonalTimeSeries, RaggedDsg,
};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::ymd_hms_ns;
use crate::numeric::tspack::tspack_interp_2d;

#[derive(Debug, Clone)]
pub enum AeronetDsg {
    Orthogonal(OrthogonalTimeSeries),
    Ragged(RaggedDsg),
}

#[derive(Debug, Clone)]
pub struct AeronetParsed {
    pub dsg: AeronetDsg,
    pub info: String,
    pub skipped: Vec<SkippedInput>,
}

/// Parse `dd:mm:yyyy` (or `dd-mm-yyyy` / `dd/mm/yyyy`) + `hh:mm:ss` into UTC epoch nanoseconds.
pub fn parse_aeronet_datetime_ns(date_s: &str, time_s: &str) -> Option<i64> {
    let mut dp = date_s.trim().split([':', '-', '/']);
    let a: i32 = dp.next()?.parse().ok()?;
    let b: u32 = dp.next()?.parse().ok()?;
    let c: i32 = dp.next()?.parse().ok()?;

    // AERONET V3 uses dd:mm:yyyy; also tolerate yyyy-mm-dd
    let (year, month, day) = if a > 31 {
        (a, b, c as u32)
    } else {
        (c, b, a as u32)
    };

    let mut tp = time_s.trim().split(':');
    let hour: u32 = tp.next()?.parse().ok()?;
    let minute: u32 = tp.next()?.parse().ok()?;
    let second: u32 = tp.next().and_then(|s| s.parse().ok()).unwrap_or(0);

    ymd_hms_ns(year, month, day, hour, minute, second, 0)
}

fn standardize_aeronet_col(raw: &str) -> String {
    let cl = raw.trim().to_ascii_lowercase();
    match cl.as_str() {
        "site" | "aeronet_site" | "aeronet_aeronet_site" => "siteid".into(),
        "site_latitude(degrees)" | "latitude(degrees)" => "latitude".into(),
        "site_longitude(degrees)" | "longitude(degrees)" => "longitude".into(),
        "site_elevation(m)" | "elevation(m)" => "elevation".into(),
        _ => cl,
    }
}

#[inline]
fn parse_aeronet_float(tok: &str) -> f64 {
    let t = tok.trim();
    if t.is_empty() || t.eq_ignore_ascii_case("n/a") || t.eq_ignore_ascii_case("nan") {
        return f64::NAN;
    }
    match t.parse::<f64>() {
        Ok(v) if (v - -999.0).abs() > 1e-3 && v > -998.9999 => v,
        _ => f64::NAN,
    }
}

/// Parse AERONET Version 3 Direct-Sun (`AOD10/15/20`, `SDA10/15/20`, `TOT10/15/20`)
/// and Inversion (`ALM15/20`, `HYB15/20`) ASCII/CSV files directly into CF-1.12 `timeSeries`.
///
/// Eliminates `pd.read_csv(..., engine="python")`, supports predicate pushdown (`drange_ns`,
/// `bbox`, `siteids`), fuses tension-spline AOD wavelength interpolation (`interp_wvs`) and
/// dust detection (`detect_dust`), and emits either Contiguous Ragged `(site, obs)` (avoiding
/// multi-site irregular timestamp `NaN` bloat) or Orthogonal `(time, site)` arrays.
#[allow(clippy::too_many_arguments)]
pub fn read_aeronet_files(
    files: &[String],
    orthogonal: bool,
    interp_wvs: Option<&[f64]>,
    tension: f64,
    detect_dust: bool,
    drange_ns: Option<(i64, i64)>,
    bbox: Option<(f64, f64, f64, f64)>, // (latmin, lonmin, latmax, lonmax)
    siteids_filter: Option<&[String]>,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<AeronetParsed> {
    let mut times_ns: Vec<i64> = Vec::new();
    let mut site_ids: Vec<String> = Vec::new();
    let mut lats: Vec<f64> = Vec::new();
    let mut lons: Vec<f64> = Vec::new();
    let mut elevs: Vec<f64> = Vec::new();
    let mut var_buffers: HashMap<String, Vec<f64>> = HashMap::new();
    let mut first_info = String::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let mut input = open_text(path, open)?;
        let mut buffer = Vec::new();
        let mut info = Vec::new();

        // The CSV header may follow either a Direct Sun or an Inversion preamble.
        let mut headers = None;
        for _ in 0..15 {
            let Some(line) = read_line(&mut *input, &mut buffer, path)? else {
                break;
            };
            let line = String::from_utf8_lossy(line);
            if first_info.is_empty() {
                info.push(line.trim().to_owned());
            }
            let lower = line.to_ascii_lowercase();
            if lower.contains(',') && lower.contains("date(") && lower.contains("time(") {
                headers = Some(
                    line.split(',')
                        .map(standardize_aeronet_col)
                        .collect::<Vec<_>>(),
                );
                break;
            }
        }
        let Some(headers) = headers else {
            return Err(CoreError::malformed(
                path,
                "no AERONET V3 CSV header row with Date(...) and Time(...) found",
            ));
        };

        let date_col = headers
            .iter()
            .position(|c| c.contains("date("))
            .ok_or_else(|| CoreError::malformed(path, "missing AERONET Date column"))?;
        let time_col = headers
            .iter()
            .position(|c| c.contains("time("))
            .ok_or_else(|| CoreError::malformed(path, "missing AERONET Time column"))?;
        let site_col = headers.iter().position(|c| c == "siteid");
        let lat_col = headers.iter().position(|c| c == "latitude");
        let lon_col = headers.iter().position(|c| c == "longitude");
        let elev_col = headers.iter().position(|c| c == "elevation");

        // Determine numeric science columns (exclude string metadata & coord columns)
        let non_numeric = [
            "siteid",
            "latitude",
            "longitude",
            "elevation",
            "data_quality_level",
            "aeronet_instrument_number",
            "last_processing_date(dd:mm:yyyy)",
            "inversion_data_quality_level",
        ];

        let mut added_cols = Vec::new();
        let mut active_cols: Vec<(usize, String)> = Vec::new();
        for (idx, cname) in headers.iter().enumerate() {
            if idx == date_col
                || idx == time_col
                || Some(idx) == site_col
                || Some(idx) == lat_col
                || Some(idx) == lon_col
                || Some(idx) == elev_col
                || cname.is_empty()
                || non_numeric.contains(&cname.as_str())
                || cname.contains("date(")
                || cname.contains("time(")
                || cname.ends_with("_empty")
                || cname.contains("_empty.")
            {
                continue;
            }
            let cur_len = times_ns.len();
            var_buffers.entry(cname.clone()).or_insert_with(|| {
                added_cols.push(cname.clone());
                vec![f64::NAN; cur_len]
            });
            active_cols.push((idx, cname.clone()));
        }

        let before = times_ns.len();
        let mut read_error = None;
        loop {
            let row = match read_line(&mut *input, &mut buffer, path) {
                Ok(Some(line)) => String::from_utf8_lossy(line),
                Ok(None) => break,
                Err(err) => {
                    read_error = Some(err);
                    break;
                }
            };
            let trimmed = row.trim();
            if trimmed.is_empty() || trimmed.starts_with('<') {
                continue;
            }
            let toks: Vec<&str> = trimmed.split(',').collect();
            if toks.len() <= date_col.max(time_col) {
                continue;
            }
            let Some(t_ns) = parse_aeronet_datetime_ns(toks[date_col], toks[time_col]) else {
                continue;
            };
            if let Some((t0, t1)) = drange_ns {
                if t_ns < t0 || t_ns > t1 {
                    continue;
                }
            }

            let sid = site_col
                .and_then(|i| toks.get(i))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "aeronet_site".into());
            if let Some(allowed_sites) = siteids_filter {
                if !allowed_sites.iter().any(|a| a == &sid) {
                    continue;
                }
            }

            let lat = lat_col
                .and_then(|i| toks.get(i))
                .map(|s| parse_aeronet_float(s))
                .unwrap_or(f64::NAN);
            let lon = lon_col
                .and_then(|i| toks.get(i))
                .map(|s| parse_aeronet_float(s))
                .unwrap_or(f64::NAN);

            // Scientific hygiene matching aeronet.py: drop rows missing latitude or longitude
            if !lat.is_finite() || !lon.is_finite() {
                continue;
            }
            if let Some((latmin, lonmin, latmax, lonmax)) = bbox {
                if lat < latmin || lat > latmax || lon < lonmin || lon > lonmax {
                    continue;
                }
            }

            let elev = elev_col
                .and_then(|i| toks.get(i))
                .map(|s| parse_aeronet_float(s))
                .unwrap_or(f64::NAN);

            times_ns.push(t_ns);
            site_ids.push(sid);
            lats.push(lat);
            lons.push(lon);
            elevs.push(elev);

            for &(c_idx, ref cname) in &active_cols {
                let val = toks
                    .get(c_idx)
                    .map(|s| parse_aeronet_float(s))
                    .unwrap_or(f64::NAN);
                var_buffers.get_mut(cname).unwrap().push(val);
            }

            let target_len = times_ns.len();
            for buf in var_buffers.values_mut() {
                if buf.len() < target_len {
                    buf.push(f64::NAN);
                }
            }
        }

        if read_error.is_some() || times_ns.len() == before {
            times_ns.truncate(before);
            site_ids.truncate(before);
            lats.truncate(before);
            lons.truncate(before);
            elevs.truncate(before);
            for name in added_cols {
                var_buffers.remove(&name);
            }
            for values in var_buffers.values_mut() {
                values.truncate(before);
            }
            return Err(read_error.unwrap_or_else(|| {
                CoreError::malformed(
                    path,
                    "no AERONET records could be parsed (or all rows filtered out)",
                )
            }));
        }
        if first_info.is_empty() {
            first_info = info.join("\n");
        }
        Ok(())
    })?;

    let n_obs = times_ns.len();
    if n_obs == 0 {
        return Err(CoreError::malformed(
            files[0].clone(),
            "no AERONET records could be parsed",
        ));
    }

    // Declared non-'_empty' AERONET columns are retained even when a short window is all-NaN
    // so multi-day / Dask schemas remain deterministic.

    // Optional fused TSPACK AOD wavelength interpolation
    if let Some(target_wvs) = interp_wvs {
        if !target_wvs.is_empty() {
            let mut aod_cols: Vec<(f64, String)> = var_buffers
                .keys()
                .filter_map(|k| {
                    let mid = k.strip_prefix("aod_")?.strip_suffix("nm")?;
                    let wv: f64 = mid.parse().ok()?;
                    Some((wv, k.clone()))
                })
                .collect();
            aod_cols.sort_by(|a, b| a.0.total_cmp(&b.0));

            if aod_cols.len() >= 2 {
                let n_src = aod_cols.len();
                let src_wvs: Vec<f64> = aod_cols.iter().map(|p| p.0).collect();
                let mut row_major = vec![f64::NAN; n_obs * n_src];
                for (j, (_, cname)) in aod_cols.iter().enumerate() {
                    let col = &var_buffers[cname];
                    for i in 0..n_obs {
                        row_major[i * n_src + j] = col[i];
                    }
                }

                let interp_flat =
                    tspack_interp_2d(&src_wvs, &row_major, n_obs, n_src, target_wvs, tension);
                let n_new = target_wvs.len();

                for (j, &twv) in target_wvs.iter().enumerate() {
                    let wl_int = twv.round() as i64;
                    let new_name = format!("aod_{wl_int}nm");
                    // Preserve colliding original column with `_orig` suffix (matching aeronet.py)
                    if let Some(orig_vals) = var_buffers.remove(&new_name) {
                        var_buffers.insert(format!("{new_name}_orig"), orig_vals);
                        let exact_key = format!("exact_wavelengths_of_aod(um)_{wl_int}nm");
                        if let Some(ex_vals) = var_buffers.remove(&exact_key) {
                            var_buffers.insert(format!("{exact_key}_orig"), ex_vals);
                        }
                    }
                    let col_vec: Vec<f64> =
                        (0..n_obs).map(|i| interp_flat[i * n_new + j]).collect();
                    var_buffers.insert(new_name, col_vec);
                }
            }
        }
    }

    // Optional fused dust detection: (aod_1020nm > 0.3) & (440-870_angstrom_exponent < 0.6)
    if detect_dust {
        let mut dust_col = vec![0.0_f64; n_obs];
        if let (Some(aod1020), Some(ae)) = (
            var_buffers.get("aod_1020nm"),
            var_buffers.get("440-870_angstrom_exponent"),
        ) {
            for i in 0..n_obs {
                if aod1020[i].is_finite() && ae[i].is_finite() && aod1020[i] > 0.3 && ae[i] < 0.6 {
                    dust_col[i] = 1.0;
                }
            }
        }
        var_buffers.insert("dust".into(), dust_col);
    }

    if orthogonal {
        let wide_vars: Vec<(String, Vec<f64>)> = var_buffers.into_iter().collect();
        let dsg = scatter_orthogonal_timeseries(
            &times_ns,
            &site_ids,
            Some(&lats),
            Some(&lons),
            Some(&elevs),
            &wide_vars,
            None,
            None,
        )?;
        Ok(AeronetParsed {
            dsg: AeronetDsg::Orthogonal(dsg),
            info: first_info,

            skipped,
        })
    } else {
        let owned_vars: Vec<(String, Vec<f64>)> = var_buffers.into_iter().collect();
        let var_refs: Vec<(&str, &[f64])> = owned_vars
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        let dsg = build_ragged_dsg(
            &site_ids,
            &times_ns,
            Some(&lats),
            Some(&lons),
            Some(&elevs),
            &var_refs,
            true,
            true, // CF-1.12 ragged timeSeries keeps lat/lon/elevation 1D on ('site',)
        )?;
        Ok(AeronetParsed {
            dsg: AeronetDsg::Ragged(dsg),
            info: first_info,

            skipped,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_aeronet_datetime() {
        let ns = parse_aeronet_datetime_ns("01:08:2021", "14:25:30").unwrap();
        assert_eq!(ns, ymd_hms_ns(2021, 8, 1, 14, 25, 30, 0).unwrap());
    }
}
