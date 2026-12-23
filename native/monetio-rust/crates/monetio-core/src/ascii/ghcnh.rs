use std::collections::HashMap;

use crate::ascii::{collect_with_tolerance, open_text, read_decompressed_bytes, read_line};
use crate::dsg::{
    build_ragged_dsg, scatter_orthogonal_timeseries, OrthogonalTimeSeries, RaggedDsg,
};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::{parse_iso8601_utc_ns, parse_ymd_hm_str_ns};

pub const DEFAULT_GHCNH_VARIABLES: &[&str] = &[
    "temperature",
    "dew_point_temperature",
    "sea_level_pressure",
    "station_level_pressure",
    "wind_speed",
    "wind_direction",
    "relative_humidity",
];

#[derive(Debug, Clone)]
pub enum GhcnhDsg {
    Orthogonal(OrthogonalTimeSeries),
    Ragged(RaggedDsg),
}

#[derive(Debug, Clone)]
pub struct GhcnhParsed {
    pub dsg: GhcnhDsg,
    pub skipped: Vec<SkippedInput>,
}

#[derive(Debug, Clone)]
pub struct GhcnhStationTable {
    pub site_ids: Vec<String>,
    pub latitude: Vec<f64>,
    pub longitude: Vec<f64>,
    pub elevation: Vec<f64>,
    pub state: Vec<String>,
    pub country: Vec<String>,
    pub station_name: Vec<String>,
}

#[inline]
fn parse_ghcnh_timestamp_ns(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(ns) = parse_iso8601_utc_ns(trimmed) {
        return Some(ns);
    }
    parse_ymd_hm_str_ns(trimmed, "")
}

/// Parse a simple CSV line respecting double-quoted fields (for `ghcnh-station-list.csv`).
fn split_csv_quoted(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '"' {
            if in_quotes && chars.peek() == Some(&'"') {
                cur.push('"');
                chars.next();
            } else {
                in_quotes = !in_quotes;
            }
        } else if c == ',' && !in_quotes {
            out.push(cur.trim().to_string());
            cur.clear();
        } else {
            cur.push(c);
        }
    }
    out.push(cur.trim().to_string());
    out
}

/// Read and optionally filter NOAA `ghcnh-station-list.csv` in Rust.
pub fn read_ghcnh_station_list(
    path: &str,
    siteids: Option<&[String]>,
    bbox: Option<(f64, f64, f64, f64)>, // (latmin, lonmin, latmax, lonmax)
    countries: Option<&[String]>,
    states: Option<&[String]>,
    open: &OpenInput<'_>,
) -> CoreResult<GhcnhStationTable> {
    let bytes = read_decompressed_bytes(path, open)?;
    let text = String::from_utf8_lossy(&bytes);
    let mut lines = text.lines();

    let hdr_line = lines
        .next()
        .ok_or_else(|| CoreError::malformed(path, "empty GHCNh station list CSV"))?;
    let headers: Vec<String> = split_csv_quoted(hdr_line)
        .into_iter()
        .map(|h| h.to_ascii_uppercase())
        .collect();

    let idx_of = |names: &[&str]| -> Option<usize> {
        headers.iter().position(|h| names.contains(&h.as_str()))
    };
    let id_col = idx_of(&["GHCN_ID", "STATION", "SITEID"])
        .ok_or_else(|| CoreError::malformed(path, "missing GHCN_ID column in station list"))?;
    let lat_col = idx_of(&["LATITUDE", "LAT"]);
    let lon_col = idx_of(&["LONGITUDE", "LON"]);
    let elev_col = idx_of(&["ELEVATION", "ELEV"]);
    let state_col = idx_of(&["STATE"]);
    let country_col = idx_of(&["ISO_CODE", "COUNTRY"]);
    let name_col = idx_of(&["NAME", "STATION_NAME"]);

    let mut site_ids = Vec::new();
    let mut latitude = Vec::new();
    let mut longitude = Vec::new();
    let mut elevation = Vec::new();
    let mut state = Vec::new();
    let mut country = Vec::new();
    let mut station_name = Vec::new();

    for raw_line in lines {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let cols = split_csv_quoted(trimmed);
        let Some(sid) = cols.get(id_col).filter(|s| !s.is_empty()) else {
            continue;
        };
        if let Some(allowed) = siteids {
            if !allowed.iter().any(|a| a == sid) {
                continue;
            }
        }

        let lat = lat_col
            .and_then(|i| cols.get(i))
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(f64::NAN);
        let lon = lon_col
            .and_then(|i| cols.get(i))
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(f64::NAN);
        if let Some((latmin, lonmin, latmax, lonmax)) = bbox {
            if !lat.is_finite()
                || !lon.is_finite()
                || lat < latmin
                || lat > latmax
                || lon < lonmin
                || lon > lonmax
            {
                continue;
            }
        }

        let st = state_col
            .and_then(|i| cols.get(i))
            .cloned()
            .unwrap_or_default();
        if let Some(allowed_st) = states {
            let stu = st.to_ascii_uppercase();
            if !allowed_st.iter().any(|a| a.eq_ignore_ascii_case(&stu)) {
                continue;
            }
        }

        let ctry = country_col
            .and_then(|i| cols.get(i))
            .cloned()
            .unwrap_or_default();
        if let Some(allowed_c) = countries {
            let cu = ctry.to_ascii_uppercase();
            if !allowed_c.iter().any(|a| a.eq_ignore_ascii_case(&cu)) {
                continue;
            }
        }

        let elev = elev_col
            .and_then(|i| cols.get(i))
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(f64::NAN);
        let sname = name_col
            .and_then(|i| cols.get(i))
            .cloned()
            .unwrap_or_default();

        site_ids.push(sid.clone());
        latitude.push(lat);
        longitude.push(lon);
        elevation.push(elev);
        state.push(st);
        country.push(ctry);
        station_name.push(sname);
    }

    Ok(GhcnhStationTable {
        site_ids,
        latitude,
        longitude,
        elevation,
        state,
        country,
        station_name,
    })
}

/// Parse NOAA GHCNh pipe-separated (`.psv`, `.psv.gz`, `.psv.zip`) station-year or period-of-record
/// files directly into CF-1.12 `timeSeries` (Orthogonal `(time, site)` or Contiguous Ragged `(site, obs)`).
///
/// Honors `variables` projection, `quality_filter` (`{var}_Quality_Code` non-blank -> `NaN` while
/// retaining observation timestamps), half-open `[start_ns, end_ns)` date trimming (`drange_ns`),
/// `bbox`, `siteids`, and `tolerate_input`.
#[allow(clippy::too_many_arguments)]
pub fn read_ghcnh_psv_files(
    files: &[String],
    variables: Option<&[String]>,
    quality_filter: bool,
    orthogonal: bool,
    drange_ns: Option<(i64, i64)>, // half-open [start_ns, end_ns) matching ghcnh.py
    bbox: Option<(f64, f64, f64, f64)>,
    siteids_filter: Option<&[String]>,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<GhcnhParsed> {
    let requested_vars: Vec<String> = match variables {
        Some(v) if !v.is_empty() => v.to_vec(),
        _ => DEFAULT_GHCNH_VARIABLES
            .iter()
            .map(|&s| s.to_string())
            .collect(),
    };

    let mut times_ns: Vec<i64> = Vec::new();
    let mut site_ids: Vec<String> = Vec::new();
    let mut lats: Vec<f64> = Vec::new();
    let mut lons: Vec<f64> = Vec::new();
    let mut elevs: Vec<f64> = Vec::new();
    let mut var_buffers: HashMap<String, Vec<f64>> = HashMap::new();

    let has_filter = drange_ns.is_some() || bbox.is_some() || siteids_filter.is_some();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let mut input = open_text(path, open)?;
        let mut buffer = Vec::new();
        let header = read_line(&mut *input, &mut buffer, path)?
            .ok_or_else(|| CoreError::malformed(path, "empty GHCNh PSV file"))?;
        let header_line = String::from_utf8_lossy(header);
        if !header_line.contains('|') {
            return Err(CoreError::malformed(
                path,
                "GHCNh PSV header lacks '|' pipe delimiter",
            ));
        }

        let headers: Vec<&str> = header_line.split('|').map(|s| s.trim()).collect();
        let col_pos = |target: &str| -> Option<usize> {
            headers.iter().position(|&h| h.eq_ignore_ascii_case(target))
        };

        let station_col = col_pos("STATION")
            .ok_or_else(|| CoreError::malformed(path, "missing STATION column in GHCNh PSV"))?;
        let date_col = col_pos("DATE")
            .ok_or_else(|| CoreError::malformed(path, "missing DATE column in GHCNh PSV"))?;
        let lat_col = col_pos("LATITUDE");
        let lon_col = col_pos("LONGITUDE");
        let elev_col = col_pos("ELEVATION");

        // Bind each requested variable to (val_col_idx, optional_qc_col_idx)
        let mut added_cols = Vec::new();
        let mut bindings: Vec<(String, usize, Option<usize>)> = Vec::new();
        for vname in &requested_vars {
            if let Some(vi) = col_pos(vname) {
                let qc_name = format!("{vname}_Quality_Code");
                let qci = col_pos(&qc_name);
                let cur_len = times_ns.len();
                var_buffers.entry(vname.clone()).or_insert_with(|| {
                    added_cols.push(vname.clone());
                    vec![f64::NAN; cur_len]
                });
                bindings.push((vname.clone(), vi, qci));
            }
        }

        if bindings.is_empty() {
            return Err(CoreError::malformed(
                path,
                "GHCNh PSV header matched none of the requested variables",
            ));
        }

        let mut saw_valid_row = false;
        let before = times_ns.len();

        loop {
            let raw_row = match read_line(&mut *input, &mut buffer, path) {
                Ok(Some(line)) => String::from_utf8_lossy(line),
                Ok(None) => break,
                Err(err) => {
                    times_ns.truncate(before);
                    site_ids.truncate(before);
                    for column in [&mut lats, &mut lons, &mut elevs] {
                        column.truncate(before);
                    }
                    for name in added_cols {
                        var_buffers.remove(&name);
                    }
                    for column in var_buffers.values_mut() {
                        column.truncate(before);
                    }
                    return Err(err);
                }
            };
            let trimmed = raw_row.trim();
            if trimmed.is_empty() {
                continue;
            }
            let toks: Vec<&str> = trimmed.split('|').collect();
            if toks.len() <= station_col.max(date_col) {
                continue;
            }
            let Some(t_ns) = parse_ghcnh_timestamp_ns(toks[date_col]) else {
                continue;
            };
            saw_valid_row = true;

            if let Some((t0, t1)) = drange_ns {
                if t_ns < t0 || t_ns >= t1 {
                    continue;
                }
            }

            let sid = toks[station_col].trim();
            if sid.is_empty() {
                continue;
            }
            if let Some(allowed) = siteids_filter {
                if !allowed.iter().any(|a| a == sid) {
                    continue;
                }
            }

            let lat = lat_col
                .and_then(|i| toks.get(i))
                .and_then(|s| s.trim().parse::<f64>().ok())
                .unwrap_or(f64::NAN);
            let lon = lon_col
                .and_then(|i| toks.get(i))
                .and_then(|s| s.trim().parse::<f64>().ok())
                .unwrap_or(f64::NAN);
            if let Some((latmin, lonmin, latmax, lonmax)) = bbox {
                if !lat.is_finite()
                    || !lon.is_finite()
                    || lat < latmin
                    || lat > latmax
                    || lon < lonmin
                    || lon > lonmax
                {
                    continue;
                }
            }

            let elev = elev_col
                .and_then(|i| toks.get(i))
                .and_then(|s| s.trim().parse::<f64>().ok())
                .unwrap_or(f64::NAN);

            times_ns.push(t_ns);
            site_ids.push(sid.to_string());
            lats.push(lat);
            lons.push(lon);
            elevs.push(elev);

            for &(ref vname, vi, qci) in &bindings {
                let flagged = if quality_filter {
                    qci.and_then(|qi| toks.get(qi))
                        .is_some_and(|qs| !qs.trim().is_empty())
                } else {
                    false
                };
                let val = if flagged {
                    f64::NAN
                } else {
                    toks.get(vi)
                        .and_then(|s| s.trim().parse::<f64>().ok())
                        .unwrap_or(f64::NAN)
                };
                var_buffers.get_mut(vname).unwrap().push(val);
            }

            let target_len = times_ns.len();
            for buf in var_buffers.values_mut() {
                if buf.len() < target_len {
                    buf.push(f64::NAN);
                }
            }
        }

        if !saw_valid_row || (!has_filter && times_ns.len() == before) {
            return Err(CoreError::malformed(
                path,
                "GHCNh PSV file contained zero valid observation records",
            ));
        }
        Ok(())
    })?;

    if times_ns.is_empty() {
        return Err(CoreError::malformed(
            files[0].clone(),
            "GHCNh files contained no records matching the requested period/stations",
        ));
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
        Ok(GhcnhParsed {
            dsg: GhcnhDsg::Orthogonal(dsg),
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
            true, // CF-1.12 ragged timeSeries keeps lat/lon/elev 1D on ('site',)
        )?;
        Ok(GhcnhParsed {
            dsg: GhcnhDsg::Ragged(dsg),
            skipped,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_csv_quoted_handles_commas_in_names() {
        let cols =
            split_csv_quoted(r#"USW00013743,38.85,-77.03,4.0,VA,US,"WASHINGTON, REAGAN AP""#);
        assert_eq!(cols[0], "USW00013743");
        assert_eq!(cols[6], "WASHINGTON, REAGAN AP");
    }
}
