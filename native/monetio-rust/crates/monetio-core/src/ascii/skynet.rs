use std::collections::HashMap;

use crate::ascii::{collect_with_tolerance, open_text, read_decompressed_bytes, read_line};
use crate::dsg::{scatter_orthogonal_timeseries, OrthogonalTimeSeries};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::{
    detect_dmy_order, parse_date_time_ordered_ns, parse_ymd_hm_str_ns, ymd_hms_ns,
};

fn split_ws_or_comma(line: &str) -> Vec<&str> {
    line.split(|c: char| c.is_ascii_whitespace() || c == ',')
        .filter(|s| !s.is_empty())
        .collect()
}

fn harmonize_skynet_col(col: &str) -> String {
    let cl = col.trim().to_ascii_lowercase();
    match cl.as_str() {
        "lat" => "latitude".into(),
        "lon" => "longitude".into(),
        "alt" => "elevation".into(),
        "site" => "siteid".into(),
        "aot" => "aerosol_optical_thickness".into(),
        "ssa" => "single_scattering_albedo".into(),
        "ae" => "angstrom_exponent".into(),
        "ri" => "refractive_index".into(),
        _ => {
            if let Some(rest) = cl.strip_prefix("aot_") {
                format!("aod_{rest}")
            } else if let Some(num) = cl.strip_suffix("aot") {
                if !num.is_empty() && num.chars().all(|c| c.is_ascii_digit()) {
                    return format!("aod_{num}nm");
                }
                cl
            } else {
                cl
            }
        }
    }
}

/// Parse SKYNET `# key: value` preamble + dual whitespace/comma table into CF `timeSeries`.
pub fn read_skynet_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut elevs = Vec::new();
    let mut cols_map: HashMap<String, Vec<f64>> = HashMap::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);

        let mut meta: HashMap<String, String> = HashMap::new();
        let mut data_lines = Vec::new();
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(rest) = trimmed.strip_prefix('#') {
                if let Some((k, v)) = rest.split_once(':') {
                    meta.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                }
            } else {
                data_lines.push(trimmed);
            }
        }

        if data_lines.len() < 2 {
            return Err(CoreError::malformed(
                path,
                "SKYNET file lacks header + data rows",
            ));
        }

        let headers: Vec<String> = split_ws_or_comma(data_lines[0])
            .into_iter()
            .map(harmonize_skynet_col)
            .collect();

        let idx_of = |name: &str| headers.iter().position(|h| h == name);
        let date_i = idx_of("date");
        let time_i = idx_of("time");
        let year_i = idx_of("year");
        let month_i = idx_of("month");
        let day_i = idx_of("day");
        let hour_i = idx_of("hour");
        let min_i = idx_of("minute");
        let lat_i = idx_of("latitude");
        let lon_i = idx_of("longitude");
        let elev_i = idx_of("elevation");
        let site_i = idx_of("siteid");

        let meta_lat = meta
            .get("latitude")
            .or_else(|| meta.get("lat"))
            .and_then(|s| s.parse().ok())
            .unwrap_or(f64::NAN);
        let meta_lon = meta
            .get("longitude")
            .or_else(|| meta.get("lon"))
            .and_then(|s| s.parse().ok())
            .unwrap_or(f64::NAN);
        let meta_elev = meta
            .get("elevation")
            .or_else(|| meta.get("alt"))
            .or_else(|| meta.get("altitude"))
            .and_then(|s| s.parse().ok())
            .unwrap_or(f64::NAN);
        let meta_site = meta
            .get("siteid")
            .or_else(|| meta.get("site"))
            .cloned()
            .unwrap_or_else(|| "skynet_site".into());

        let skip_cols = [
            "date",
            "time",
            "year",
            "month",
            "day",
            "hour",
            "minute",
            "second",
            "latitude",
            "longitude",
            "elevation",
            "siteid",
        ];

        let prefer_dmy = if let Some(di) = date_i {
            let sample_dates = data_lines[1..].iter().take(64).filter_map(|r| {
                let t = split_ws_or_comma(r);
                t.get(di).copied()
            });
            detect_dmy_order(sample_dates)
        } else {
            false
        };

        let before = times_ns.len();
        for &row in &data_lines[1..] {
            let toks = split_ws_or_comma(row);
            if toks.len() < headers.len() {
                continue;
            }
            let t_ns_opt = if let (Some(di), Some(ti)) = (date_i, time_i) {
                parse_date_time_ordered_ns(toks[di], toks[ti], prefer_dmy)
            } else if let (Some(yi), Some(mi), Some(di), Some(hi), Some(mni)) =
                (year_i, month_i, day_i, hour_i, min_i)
            {
                let y = toks[yi].parse().ok();
                let m = toks[mi].parse().ok();
                let d = toks[di].parse().ok();
                let h = toks[hi].parse().ok();
                let mn = toks[mni].parse().ok();
                match (y, m, d, h, mn) {
                    (Some(y), Some(m), Some(d), Some(h), Some(mn)) => {
                        ymd_hms_ns(y, m, d, h, mn, 0, 0)
                    }
                    _ => None,
                }
            } else {
                None
            };
            let Some(t_ns) = t_ns_opt else { continue };

            let cur_len = times_ns.len();
            times_ns.push(t_ns);
            site_ids.push(
                site_i
                    .map(|i| toks[i].to_string())
                    .unwrap_or_else(|| meta_site.clone()),
            );
            lats.push(lat_i.and_then(|i| toks[i].parse().ok()).unwrap_or(meta_lat));
            lons.push(lon_i.and_then(|i| toks[i].parse().ok()).unwrap_or(meta_lon));
            elevs.push(
                elev_i
                    .and_then(|i| toks[i].parse().ok())
                    .unwrap_or(meta_elev),
            );

            for (c_i, cname) in headers.iter().enumerate() {
                if skip_cols.contains(&cname.as_str()) {
                    continue;
                }
                let raw_s = toks[c_i];
                let val = if matches!(raw_s, "-999" | "-999.9" | "-9.999") {
                    f64::NAN
                } else {
                    raw_s.parse::<f64>().unwrap_or(f64::NAN)
                };
                let buf = cols_map
                    .entry(cname.clone())
                    .or_insert_with(|| vec![f64::NAN; cur_len]);
                buf.push(val);
            }
            let target_len = times_ns.len();
            for buf in cols_map.values_mut() {
                if buf.len() < target_len {
                    buf.push(f64::NAN);
                }
            }
        }

        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "SKYNET file contained zero valid observation rows",
            ));
        }
        Ok(())
    })?;

    let wide_vars: Vec<(String, Vec<f64>)> = cols_map.into_iter().collect();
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
    Ok((dsg, skipped))
}

/// Parse EPA AirNow pipe-delimited hourly (9-col) or daily (8-col) `.dat` files into CF `timeSeries`.
/// Supports optional station `(latitude, longitude)` lookup table, `bad_utcoffset` filtering
/// (`"drop"` | `"null"` | `"leave"` when `utcoffset == 0 && |lon| > 20`), `drange_ns`, and orthogonal/ragged layout.
#[allow(clippy::too_many_arguments)]
pub fn read_airnow_files(
    files: &[String],
    orthogonal: bool,
    station_coords: Option<&HashMap<String, (f64, f64)>>,
    bad_utcoffset: &str,
    drange_ns: Option<(i64, i64)>,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(
    crate::ascii::epa_openaq::EpaDsg,
    HashMap<String, String>,
    Vec<SkippedInput>,
)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut var_names = Vec::new();
    let mut values = Vec::new();
    let mut unit_mapping: HashMap<String, String> = HashMap::new();
    let has_station_table = station_coords.is_some_and(|m| !m.is_empty());

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let mut input = open_text(path, open)?;
        let mut buffer = Vec::new();
        let mut file_units = HashMap::new();
        let before = times_ns.len();
        let mut saw_any = false;

        loop {
            let line = match read_line(&mut *input, &mut buffer, path) {
                Ok(Some(line)) => String::from_utf8_lossy(line),
                Ok(None) => break,
                Err(err) => {
                    times_ns.truncate(before);
                    site_ids.truncate(before);
                    var_names.truncate(before);
                    for column in [&mut lats, &mut lons, &mut values] {
                        column.truncate(before);
                    }
                    return Err(err);
                }
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let fields: Vec<&str> = trimmed.split('|').collect();
            let (t_opt, sid_raw, uo_opt, var_raw, unit_raw, obs_raw) = if fields.len() >= 9 {
                (
                    parse_ymd_hm_str_ns(fields[0], fields[1]),
                    fields[2],
                    fields[4].trim().parse::<f64>().ok(),
                    fields[5],
                    fields[6],
                    fields[7],
                )
            } else if fields.len() == 8 {
                (
                    parse_ymd_hm_str_ns(fields[0], ""),
                    fields[1],
                    None,
                    fields[3],
                    fields[4],
                    fields[5],
                )
            } else {
                continue;
            };
            let Some(t_ns) = t_opt else { continue };
            saw_any = true;

            if let Some((t0, t1)) = drange_ns {
                if t_ns < t0 || t_ns > t1 {
                    continue;
                }
            }

            let Ok(raw_val) = obs_raw.trim().parse::<f64>() else {
                continue;
            };
            let val = if (0.0..=3000.0).contains(&raw_val) {
                raw_val
            } else {
                f64::NAN
            };

            let sid = format!("{:0>9}", sid_raw.trim());
            let (lat, lon) = station_coords
                .and_then(|m| m.get(&sid).copied())
                .unwrap_or((f64::NAN, f64::NAN));

            if has_station_table && (!lat.is_finite() || !lon.is_finite()) {
                continue;
            }
            if bad_utcoffset == "drop" {
                if let Some(uo) = uo_opt {
                    if uo == 0.0 && lon.is_finite() && lon.abs() > 20.0 {
                        continue;
                    }
                }
            }

            let vname = var_raw.trim().to_string();
            let u = unit_raw.trim();
            if !u.is_empty() {
                file_units
                    .entry(vname.clone())
                    .or_insert_with(|| u.to_string());
            }

            times_ns.push(t_ns);
            site_ids.push(sid);
            lats.push(lat);
            lons.push(lon);
            var_names.push(vname);
            values.push(val);
        }

        if !saw_any || (drange_ns.is_none() && !has_station_table && times_ns.len() == before) {
            return Err(CoreError::malformed(
                path,
                "AirNow input contained zero valid pipe-delimited records",
            ));
        }
        for (name, unit) in file_units {
            unit_mapping.entry(name).or_insert(unit);
        }
        Ok(())
    })?;

    if times_ns.is_empty() {
        return Err(CoreError::malformed(
            files[0].clone(),
            "AirNow inputs contained zero valid records after filtering",
        ));
    }

    let lat_opt = if has_station_table { Some(lats) } else { None };
    let lon_opt = if has_station_table { Some(lons) } else { None };
    let parsed = crate::ascii::epa_openaq::finalize_long_epa_dsg(
        orthogonal,
        times_ns,
        site_ids,
        lat_opt,
        lon_opt,
        None,
        var_names,
        values,
        unit_mapping,
        skipped,
    )?;
    Ok((parsed.dsg, parsed.unit_mapping, parsed.skipped))
}
