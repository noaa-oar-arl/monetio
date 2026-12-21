use std::collections::HashMap;
use std::path::Path;

use crate::ascii::epa_openaq::{finalize_long_epa_dsg, split_delimited_quoted, EpaDsg, EpaParsed};
use crate::ascii::igra2::Igra2ProfileDataset;
use crate::ascii::{collect_with_tolerance, read_decompressed_bytes};
use crate::dsg::{build_ragged_dsg, scatter_orthogonal_timeseries, OrthogonalTimeSeries};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::{path_name, OpenInput};
use crate::numeric::time::{
    detect_dmy_order, parse_date_time_ordered_ns, parse_ymd_hm_str_ns, ymd_hms_ns,
};

const USCRN_HOURLY_COLS: &[&str] = &[
    "wbanno",
    "utc_date",
    "utc_time",
    "lst_date",
    "lst_time",
    "crx_vn",
    "longitude",
    "latitude",
    "t_calc",
    "t_hr_avg",
    "t_max",
    "t_min",
    "p_calc",
    "solarad",
    "solarad_flag",
    "solarad_max",
    "solarad_max_flag",
    "solarad_min",
    "solarad_min_flag",
    "sur_temp_type",
    "sur_temp",
    "sur_temp_flag",
    "sur_temp_max",
    "sur_temp_max_flag",
    "sur_temp_min",
    "sur_temp_min_flag",
    "rh_hr_avg",
    "rh_hr_avg_flag",
    "soil_moisture_5",
    "soil_moisture_10",
    "soil_moisture_20",
    "soil_moisture_50",
    "soil_moisture_100",
    "soil_temp_5",
    "soil_temp_10",
    "soil_temp_20",
    "soil_temp_50",
    "soil_temp_100",
];

const USCRN_DAILY_COLS: &[&str] = &[
    "wbanno",
    "lst_date",
    "crx_vn",
    "longitude",
    "latitude",
    "t_daily_max",
    "t_daily_min",
    "t_daily_mean",
    "t_daily_avg",
    "p_daily_calc",
    "solarad_daily",
    "sur_temp_daily_type",
    "sur_temp_daily_max",
    "sur_temp_daily_min",
    "sur_temp_daily_avg",
    "rh_daily_max",
    "rh_daily_min",
    "rh_daily_avg",
    "soil_moisture_5_daily",
    "soil_moisture_10_daily",
    "soil_moisture_20_daily",
    "soil_moisture_50_daily",
    "soil_moisture_100_daily",
    "soil_temp_5_daily",
    "soil_temp_10_daily",
    "soil_temp_20_daily",
    "soil_temp_50_daily",
    "soil_temp_100_daily",
];

const USCRN_SUBHOURLY_COLS: &[&str] = &[
    "wbanno",
    "utc_date",
    "utc_time",
    "lst_date",
    "lst_time",
    "crx_vn",
    "longitude",
    "latitude",
    "air_temperature",
    "precipitation",
    "solar_radiation",
    "sr_flag",
    "surface_temperature",
    "st_type",
    "st_flag",
    "relative_humidity",
    "rh_flag",
    "soil_moisture_5",
    "soil_temperature_5",
    "wetness",
    "wet_flag",
    "wind_1_5",
    "wind_flag",
];

#[inline]
fn clean_crn(tok: &str) -> f64 {
    match tok.parse::<f64>() {
        Ok(v)
            if (v - -9999.0).abs() > 1e-2
                && (v - -99999.0).abs() > 1e-2
                && (v - -99.0).abs() > 1e-3 =>
        {
            v
        }
        _ => f64::NAN,
    }
}

fn parse_yyyymmdd_int(s: &str) -> Option<(i32, u32, u32)> {
    if s.len() != 8 {
        return None;
    }
    Some((
        s[0..4].parse().ok()?,
        s[4..6].parse().ok()?,
        s[6..8].parse().ok()?,
    ))
}

/// Parse NOAA USCRN (`crn`) whitespace files (hourly02, daily01, subhourly01) into CF `timeSeries`.
pub fn read_crn_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut cols_map: HashMap<String, Vec<f64>> = HashMap::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let before = times_ns.len();

        for line in text.lines() {
            let toks: Vec<&str> = line.split_ascii_whitespace().collect();
            let (schema, is_daily) = if toks.len() >= 37 {
                (USCRN_HOURLY_COLS, false)
            } else if toks.len() == 28 {
                (USCRN_DAILY_COLS, true)
            } else if toks.len() == 23 {
                (USCRN_SUBHOURLY_COLS, false)
            } else {
                continue;
            };

            let sid = toks[0].to_string();
            let t_opt = if is_daily {
                parse_yyyymmdd_int(toks[1]).and_then(|(y, m, d)| ymd_hms_ns(y, m, d, 0, 0, 0, 0))
            } else {
                let hm: u32 = toks[2].parse().unwrap_or(9999);
                parse_yyyymmdd_int(toks[1])
                    .and_then(|(y, m, d)| ymd_hms_ns(y, m, d, hm / 100, hm % 100, 0, 0))
            };
            let Some(t_ns) = t_opt else { continue };

            let (lon_i, lat_i, var_start) = if is_daily { (3, 4, 5) } else { (6, 7, 8) };
            let lon = clean_crn(toks[lon_i]);
            let lat = clean_crn(toks[lat_i]);
            if !lat.is_finite() || !lon.is_finite() {
                continue;
            }

            let cur_len = times_ns.len();
            times_ns.push(t_ns);
            site_ids.push(sid);
            lats.push(lat);
            lons.push(lon);

            for (idx, &cname) in schema.iter().enumerate().skip(var_start) {
                if cname.ends_with("_type") || cname.ends_with("_flag") {
                    continue;
                }
                if let Some(&tok) = toks.get(idx) {
                    let buf = cols_map
                        .entry(cname.to_string())
                        .or_insert_with(|| vec![f64::NAN; cur_len]);
                    buf.push(clean_crn(tok));
                }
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
                "USCRN file contained zero valid hourly/daily/subhourly rows",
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
        None,
        &wide_vars,
        None,
        None,
    )?;
    Ok((dsg, skipped))
}

/// Parse AmeriFlux / FLUXNET BASE CSV files (optional `#` comment preamble + `TIMESTAMP_START`
/// `YYYYMMDDHHMM` or `TIMESTAMP` + `-9999` sentinels) directly into CF-1.12 `timeSeries`.
pub fn read_ameriflux_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut cols_map: HashMap<String, Vec<f64>> = HashMap::new();

    let parse_af_ts = |s: &str| -> Option<i64> {
        let t = s.trim();
        match t.len() {
            12 => ymd_hms_ns(
                t[0..4].parse().ok()?,
                t[4..6].parse().ok()?,
                t[6..8].parse().ok()?,
                t[8..10].parse().ok()?,
                t[10..12].parse().ok()?,
                0,
                0,
            ),
            8 => ymd_hms_ns(
                t[0..4].parse().ok()?,
                t[4..6].parse().ok()?,
                t[6..8].parse().ok()?,
                0,
                0,
                0,
                0,
            ),
            6 => ymd_hms_ns(t[0..4].parse().ok()?, t[4..6].parse().ok()?, 1, 0, 0, 0, 0),
            4 => ymd_hms_ns(t[0..4].parse().ok()?, 1, 1, 0, 0, 0, 0),
            _ => parse_ymd_hm_str_ns(t, ""),
        }
    };

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let stem = Path::new(path_name(path))
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("ameriflux_tower");
        // Extract e.g. US-Ha1 from AMF_US-Ha1_BASE_HH_...
        let default_site = stem
            .split('_')
            .find(|seg| seg.len() == 6 && seg.as_bytes()[2] == b'-')
            .unwrap_or(stem)
            .to_string();

        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut non_comment = text
            .lines()
            .map(|l| l.trim())
            .filter(|l| !l.is_empty() && !l.starts_with('#'));

        let hdr_line = non_comment
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty AmeriFlux CSV"))?;
        let headers: Vec<String> = split_delimited_quoted(hdr_line, ',');
        let ts_col = headers
            .iter()
            .position(|h| h.eq_ignore_ascii_case("TIMESTAMP_START"))
            .or_else(|| {
                headers
                    .iter()
                    .position(|h| h.eq_ignore_ascii_case("TIMESTAMP"))
            })
            .ok_or_else(|| {
                CoreError::malformed(
                    path,
                    "missing TIMESTAMP_START or TIMESTAMP in AmeriFlux CSV",
                )
            })?;
        let ts_end_col = headers
            .iter()
            .position(|h| h.eq_ignore_ascii_case("TIMESTAMP_END"));

        let mut active_cols = Vec::new();
        for (i, h) in headers.iter().enumerate() {
            if i == ts_col || Some(i) == ts_end_col {
                continue;
            }
            let cur_len = times_ns.len();
            cols_map
                .entry(h.clone())
                .or_insert_with(|| vec![f64::NAN; cur_len]);
            active_cols.push((i, h.clone()));
        }

        let before = times_ns.len();
        for row in non_comment {
            let cols = split_delimited_quoted(row, ',');
            if cols.len() <= ts_col {
                continue;
            }
            let Some(t_ns) = parse_af_ts(&cols[ts_col]) else {
                continue;
            };
            times_ns.push(t_ns);
            site_ids.push(default_site.clone());

            for &(ci, ref cname) in &active_cols {
                let v = cols
                    .get(ci)
                    .and_then(|s| s.parse::<f64>().ok())
                    .map(|x| {
                        if (x - -9999.0).abs() < 1e-3 {
                            f64::NAN
                        } else {
                            x
                        }
                    })
                    .unwrap_or(f64::NAN);
                cols_map.get_mut(cname).unwrap().push(v);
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
                "AmeriFlux CSV contained zero valid timestamp rows",
            ));
        }
        Ok(())
    })?;

    let wide_vars: Vec<(String, Vec<f64>)> = cols_map.into_iter().collect();
    let dsg = scatter_orthogonal_timeseries(
        &times_ns, &site_ids, None, None, None, &wide_vars, None, None,
    )?;
    Ok((dsg, skipped))
}

/// Parse NOAA NDBC standard meteorological buoy files (`realtime2/*.txt` & `historical/stdmet/*.txt.gz`).
pub fn read_ndbc_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let rename_ndbc = |raw: &str| -> &'static str {
        match raw {
            "WDIR" => "wind_direction",
            "WSPD" => "wind_speed",
            "GST" => "wind_gust",
            "WVHT" => "wave_height",
            "DPD" => "dominant_wave_period",
            "APD" => "average_wave_period",
            "MWD" => "mean_wave_direction",
            "PRES" | "BAR" => "air_pressure",
            "ATMP" => "air_temperature",
            "WTMP" => "sea_surface_temperature",
            "DEWP" => "dew_point_temperature",
            "VIS" => "visibility",
            "PTDY" => "pressure_tendency",
            "TIDE" => "tide_height",
            _ => "",
        }
    };

    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut cols_map: HashMap<String, Vec<f64>> = HashMap::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bname = Path::new(path_name(path))
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("BUOY");
        let siteid = bname
            .split('.')
            .next()
            .unwrap_or("BUOY")
            .split('h')
            .next()
            .unwrap_or("BUOY")
            .to_ascii_uppercase();

        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines().filter(|l| !l.trim().is_empty()).peekable();

        let hdr_raw = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty NDBC file"))?;
        let headers: Vec<String> = hdr_raw
            .trim_start_matches('#')
            .split_ascii_whitespace()
            .map(|s| s.to_ascii_uppercase())
            .collect();
        // Skip row 2 whenever its first token is a units label (`#yr` or un-hashed `yr`)
        if let Some(&second_line) = lines.peek() {
            let first_tok = second_line
                .trim_start_matches('#')
                .split_ascii_whitespace()
                .next()
                .unwrap_or("");
            if first_tok.parse::<i32>().is_err() {
                let _ = lines.next();
            }
        }

        let yr_i = headers
            .iter()
            .position(|h| h == "YYYY" || h == "YY")
            .ok_or_else(|| CoreError::malformed(path, "missing YY/YYYY column in NDBC file"))?;
        let mo_i = headers
            .iter()
            .position(|h| h == "MM")
            .ok_or_else(|| CoreError::malformed(path, "missing MM column in NDBC file"))?;
        let dy_i = headers
            .iter()
            .position(|h| h == "DD")
            .ok_or_else(|| CoreError::malformed(path, "missing DD column in NDBC file"))?;
        let hr_i = headers
            .iter()
            .position(|h| h == "HH")
            .ok_or_else(|| CoreError::malformed(path, "missing hh/HH column in NDBC file"))?;
        // Minute column is lowercase `mm` in raw file (second `MM` after uppercasing)
        let mn_i = headers
            .iter()
            .enumerate()
            .skip(hr_i + 1)
            .find(|(_, h)| h.as_str() == "MM")
            .map(|(i, _)| i);

        let mut active_cols = Vec::new();
        for (i, h) in headers.iter().enumerate() {
            let mapped = rename_ndbc(h);
            if !mapped.is_empty() {
                let cur_len = times_ns.len();
                cols_map
                    .entry(mapped.to_string())
                    .or_insert_with(|| vec![f64::NAN; cur_len]);
                active_cols.push((i, mapped.to_string()));
            }
        }

        let before = times_ns.len();
        for row in lines {
            if row.trim_start().starts_with('#') {
                continue;
            }
            let toks: Vec<&str> = row.split_ascii_whitespace().collect();
            if toks.len() <= hr_i {
                continue;
            }
            let Ok(mut yy) = toks[yr_i].parse::<i32>() else {
                continue;
            };
            if yy < 100 {
                yy += if yy >= 70 { 1900 } else { 2000 };
            }
            let Ok(mo) = toks[mo_i].parse::<u32>() else {
                continue;
            };
            let Ok(dy) = toks[dy_i].parse::<u32>() else {
                continue;
            };
            let Ok(hr) = toks[hr_i].parse::<u32>() else {
                continue;
            };
            let mn: u32 = mn_i
                .and_then(|i| toks.get(i))
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let Some(t_ns) = ymd_hms_ns(yy, mo, dy, hr, mn, 0, 0) else {
                continue;
            };

            times_ns.push(t_ns);
            site_ids.push(siteid.clone());

            for &(ci, ref cname) in &active_cols {
                let v = match toks.get(ci).copied().unwrap_or("MM") {
                    "MM" => f64::NAN,
                    s => match s.parse::<f64>() {
                        Ok(x) => {
                            let is_miss = match cname.as_str() {
                                "air_pressure" => (x - 9999.0).abs() < 1e-2,
                                "wind_direction"
                                | "mean_wave_direction"
                                | "air_temperature"
                                | "sea_surface_temperature"
                                | "dew_point_temperature" => (x - 999.0).abs() < 1e-2,
                                _ => (x - 99.0).abs() < 1e-2 || (x - 999.0).abs() < 1e-2,
                            };
                            if is_miss {
                                f64::NAN
                            } else {
                                x
                            }
                        }
                        Err(_) => f64::NAN,
                    },
                };
                cols_map.get_mut(cname).unwrap().push(v);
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
                "NDBC file contained zero valid rows",
            ));
        }
        Ok(())
    })?;

    let wide_vars: Vec<(String, Vec<f64>)> = cols_map.into_iter().collect();
    let dsg = scatter_orthogonal_timeseries(
        &times_ns, &site_ids, None, None, None, &wide_vars, None, None,
    )?;
    Ok((dsg, skipped))
}

/// Parse IMPROVE Aerosol (CIRA/FED integrated ASCII/CSV, `,`, `|`, or `\t` delimited) in Both Long & Wide layouts.
pub fn read_improve_files(
    files: &[String],
    orthogonal: bool,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<EpaParsed> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut elevs = Vec::new();
    let mut var_names = Vec::new();
    let mut values = Vec::new();
    let mut wide_map: HashMap<String, Vec<f64>> = HashMap::new();
    let mut unit_mapping: HashMap<String, String> = HashMap::new();
    let mut is_long_mode = false;

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text
            .lines()
            .map(|l| l.trim())
            .filter(|l| !l.is_empty() && !l.starts_with('#'));

        let hdr_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty IMPROVE file"))?;
        let delim = if hdr_line.contains('|') {
            '|'
        } else if hdr_line.contains('\t') {
            '\t'
        } else {
            ','
        };
        let headers = split_delimited_quoted(hdr_line, delim);
        let hl: Vec<String> = headers.iter().map(|h| h.to_ascii_lowercase()).collect();

        let pos = |names: &[&str]| hl.iter().position(|h| names.contains(&h.as_str()));
        let site_i = pos(&["sitecode", "site_code", "siteid", "site", "epacode"])
            .ok_or_else(|| CoreError::malformed(path, "missing SiteCode column in IMPROVE file"))?;
        let date_i = pos(&["date", "factdate", "sample_date", "datetime"])
            .ok_or_else(|| CoreError::malformed(path, "missing Date column in IMPROVE file"))?;
        let lat_i = pos(&["latitude", "lat"]);
        let lon_i = pos(&["longitude", "lon"]);
        let elev_i = pos(&["elevation", "elev"]);
        let param_i = pos(&["paramcode", "param_code", "parameter", "variable"]);
        let val_i = pos(&["value", "factvalue", "obs", "conc"]);
        let unit_i = pos(&["unit", "units"]);

        let file_is_long = param_i.is_some() && val_i.is_some();
        if file_is_long {
            is_long_mode = true;
        }

        let skip_wide = [
            "dataset",
            "sitecode",
            "site_code",
            "siteid",
            "site",
            "epacode",
            "date",
            "factdate",
            "sample_date",
            "datetime",
            "latitude",
            "lat",
            "longitude",
            "lon",
            "elevation",
            "elev",
            "state",
            "county",
            "poc",
            "site_name",
            "sitename",
        ];
        let mut wide_cols = Vec::new();
        if !file_is_long {
            for (i, h) in headers.iter().enumerate() {
                let low = h.to_ascii_lowercase();
                if skip_wide.contains(&low.as_str())
                    || low.ends_with(":status")
                    || low.ends_with("_flag")
                {
                    continue;
                }
                let clean_name = h.trim_end_matches(":Value").to_string();
                let cur_len = times_ns.len();
                wide_map
                    .entry(clean_name.clone())
                    .or_insert_with(|| vec![f64::NAN; cur_len]);
                wide_cols.push((i, clean_name));
            }
        }

        let before = times_ns.len();
        for row in lines {
            let cols = split_delimited_quoted(row, delim);
            if cols.len() <= site_i.max(date_i) {
                continue;
            }
            let Some(t_ns) = parse_ymd_hm_str_ns(&cols[date_i], "") else {
                continue;
            };
            let lat = lat_i
                .and_then(|i| cols.get(i))
                .and_then(|s| s.parse().ok())
                .unwrap_or(f64::NAN);
            let lon = lon_i
                .and_then(|i| cols.get(i))
                .and_then(|s| s.parse().ok())
                .unwrap_or(f64::NAN);
            let elev = elev_i
                .and_then(|i| cols.get(i))
                .and_then(|s| s.parse().ok())
                .unwrap_or(f64::NAN);

            if file_is_long {
                let pi = param_i.unwrap();
                let vi = val_i.unwrap();
                if cols.len() <= pi.max(vi) {
                    continue;
                }
                let Ok(raw_v) = cols[vi].parse::<f64>() else {
                    continue;
                };
                let v = if (raw_v - -999.0).abs() < 1e-3 || (raw_v - -9999.0).abs() < 1e-3 {
                    f64::NAN
                } else {
                    raw_v
                };
                let pname = cols[pi].clone();
                if let Some(ui) = unit_i {
                    if let Some(u) = cols.get(ui).filter(|s| !s.is_empty()) {
                        unit_mapping
                            .entry(pname.clone())
                            .or_insert_with(|| u.clone());
                    }
                }
                times_ns.push(t_ns);
                site_ids.push(cols[site_i].clone());
                lats.push(lat);
                lons.push(lon);
                elevs.push(elev);
                var_names.push(pname);
                values.push(v);
            } else {
                times_ns.push(t_ns);
                site_ids.push(cols[site_i].clone());
                lats.push(lat);
                lons.push(lon);
                elevs.push(elev);
                for &(ci, ref cname) in &wide_cols {
                    let v = cols
                        .get(ci)
                        .and_then(|s| s.parse::<f64>().ok())
                        .map(|x| {
                            if (x - -999.0).abs() < 1e-3 || (x - -9999.0).abs() < 1e-3 {
                                f64::NAN
                            } else {
                                x
                            }
                        })
                        .unwrap_or(f64::NAN);
                    wide_map.get_mut(cname).unwrap().push(v);
                }
                let target_len = times_ns.len();
                for buf in wide_map.values_mut() {
                    if buf.len() < target_len {
                        buf.push(f64::NAN);
                    }
                }
            }
        }

        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "IMPROVE file contained zero valid rows",
            ));
        }
        Ok(())
    })?;

    let has_coords = lats.iter().any(|x| x.is_finite()) && lons.iter().any(|x| x.is_finite());
    let has_elev = elevs.iter().any(|x| x.is_finite());
    let lat_opt = if has_coords { Some(lats) } else { None };
    let lon_opt = if has_coords { Some(lons) } else { None };
    let elev_opt = if has_elev { Some(elevs) } else { None };

    if is_long_mode {
        finalize_long_epa_dsg(
            orthogonal,
            times_ns,
            site_ids,
            lat_opt,
            lon_opt,
            elev_opt,
            var_names,
            values,
            unit_mapping,
            skipped,
        )
    } else if orthogonal {
        let wide_vars: Vec<(String, Vec<f64>)> = wide_map.into_iter().collect();
        let dsg = scatter_orthogonal_timeseries(
            &times_ns,
            &site_ids,
            lat_opt.as_deref(),
            lon_opt.as_deref(),
            elev_opt.as_deref(),
            &wide_vars,
            None,
            None,
        )?;
        Ok(EpaParsed {
            dsg: EpaDsg::Orthogonal(dsg),
            unit_mapping,
            skipped,
        })
    } else {
        let owned: Vec<(String, Vec<f64>)> = wide_map.into_iter().collect();
        let refs: Vec<(&str, &[f64])> = owned
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        let dsg = build_ragged_dsg(
            &site_ids,
            &times_ns,
            lat_opt.as_deref(),
            lon_opt.as_deref(),
            elev_opt.as_deref(),
            &refs,
            true,
            true,
        )?;
        Ok(EpaParsed {
            dsg: EpaDsg::Ragged(dsg),
            unit_mapping,
            skipped,
        })
    }
}

/// Parse NADP (NTN / MDN / AMoN) CSV deposition files (`siteID`, `dateOn`/`dateOff`, `ph`, `SO4`, `NO3`, `NH4`, `HgConc`, etc.).
pub fn read_nadp_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut cols_map: HashMap<String, Vec<f64>> = HashMap::new();
    let mut has_coords = false;

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines().map(|l| l.trim()).filter(|l| !l.is_empty());

        let hdr_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty NADP CSV file"))?;
        let headers = split_delimited_quoted(hdr_line, ',');
        let hl: Vec<String> = headers.iter().map(|h| h.to_ascii_lowercase()).collect();

        let pos = |names: &[&str]| hl.iter().position(|h| names.contains(&h.as_str()));
        let site_i = pos(&["siteid", "site_id", "site"])
            .ok_or_else(|| CoreError::malformed(path, "missing siteID column in NADP CSV"))?;
        let date_i = pos(&["dateoff", "date_off", "dateon", "date_on", "date"])
            .ok_or_else(|| CoreError::malformed(path, "missing dateOff/dateOn in NADP CSV"))?;
        let lat_i = pos(&["latitude", "lat"]);
        let lon_i = pos(&["longitude", "lon"]);
        if lat_i.is_some() && lon_i.is_some() {
            has_coords = true;
        }

        let skip_cols = [
            "siteid",
            "site_id",
            "site",
            "dateon",
            "date_on",
            "dateoff",
            "date_off",
            "date",
            "yrmonth",
            "labno",
            "sampletype",
            "qr",
            "notes",
            "datemod",
            "latitude",
            "lat",
            "longitude",
            "lon",
            "elevation",
        ];
        let mut active_cols = Vec::new();
        for (i, h) in headers.iter().enumerate() {
            let low = h.to_ascii_lowercase();
            if skip_cols.contains(&low.as_str())
                || low.ends_with("flag")
                || low.ends_with("valcode")
            {
                continue;
            }
            let cur_len = times_ns.len();
            cols_map
                .entry(low.clone())
                .or_insert_with(|| vec![f64::NAN; cur_len]);
            active_cols.push((i, low));
        }

        let before = times_ns.len();
        for row in lines {
            let cols = split_delimited_quoted(row, ',');
            if cols.len() <= site_i.max(date_i) {
                continue;
            }
            let dt_str = &cols[date_i];
            let (d_part, t_part) = dt_str.split_once(' ').unwrap_or((dt_str.as_str(), ""));
            let Some(t_ns) = parse_ymd_hm_str_ns(d_part, t_part) else {
                continue;
            };

            times_ns.push(t_ns);
            site_ids.push(cols[site_i].clone());
            lats.push(
                lat_i
                    .and_then(|i| cols.get(i))
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(f64::NAN),
            );
            lons.push(
                lon_i
                    .and_then(|i| cols.get(i))
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(f64::NAN),
            );

            for &(ci, ref cname) in &active_cols {
                let v = cols
                    .get(ci)
                    .and_then(|s| s.parse::<f64>().ok())
                    .map(|x| {
                        if (x - -9.0).abs() < 1e-4 || (x - -9.99).abs() < 1e-4 || x <= -999.0 {
                            f64::NAN
                        } else {
                            x
                        }
                    })
                    .unwrap_or(f64::NAN);
                cols_map.get_mut(cname).unwrap().push(v);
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
                "NADP CSV contained zero valid rows",
            ));
        }
        Ok(())
    })?;

    let wide_vars: Vec<(String, Vec<f64>)> = cols_map.into_iter().collect();
    let dsg = scatter_orthogonal_timeseries(
        &times_ns,
        &site_ids,
        if has_coords { Some(&lats) } else { None },
        if has_coords { Some(&lons) } else { None },
        None,
        &wide_vars,
        None,
        None,
    )?;
    Ok((dsg, skipped))
}

// NOAA GML .l100 has a two-line header. For example, "O3 # DN" and "O3 Res"
// are distinct single columns, and the three "Ozone" columns have different units.
const GML_L100_COLUMNS: &[(&str, &[f64])] = &[
    ("lev", &[]),
    ("press", &[9999.9]),
    ("altitude", &[99.9, 999.9, 99.999, 999.999]),
    ("theta", &[9999.9]),
    ("temp", &[999.9]),
    ("ftempv", &[999.9]),
    ("rh", &[999.0]),
    ("o3_mpa", &[99.90]),
    ("o3_mixing_ratio", &[99.999]),
    ("o3_int", &[99.9990]),
    ("ptemp", &[999.9]),
    ("o3_nd", &[999.999]),
    ("o3_res", &[9999.0, 99999.0, 99.999]),
    ("o3_uncert", &[99999.0, 99.999]),
];

fn gml_column_name(column: &str) -> &str {
    if column.starts_with("press") {
        "press"
    } else if column.starts_with("alt") || column.starts_with("height") || column == "z" {
        "altitude"
    } else if column.starts_with("temp") {
        "temp"
    } else if column == "rh" || column.contains("humid") {
        "rh"
    } else if column.contains("mpa") || column == "p_o3" {
        "o3_mpa"
    } else if column.contains("ppmv") || column.contains("ppbv") || column == "o3" {
        "o3_mixing_ratio"
    } else {
        column
    }
}

fn gml_station_name(station: &str) -> &str {
    match station {
        "Boulder, CO" => "Boulder, Colorado",
        "Hilo,Hawaii" => "Hilo, Hawaii",
        "Huntsville" | "Huntsville, AL" => "Huntsville, Alabama",
        "San Cristobal, Galapagos, Ecuador" => "San Cristobal, Galapagos",
        "South Pole" => "South Pole, Antarctica",
        "Trinidad Head, CA" => "Trinidad Head, California",
        other => other,
    }
}

fn gml_launch_timestamp(date: &str, time: &str) -> Option<i64> {
    let mut time_parts = time.split_ascii_whitespace();
    let clock = time_parts.next()?;
    if time_parts.next().is_some_and(|zone| {
        !zone.eq_ignore_ascii_case("GMT") && !zone.eq_ignore_ascii_case("UTC") && zone != "Z"
    }) || time_parts.next().is_some()
    {
        return None;
    }

    let mut date_parts = date.split_ascii_whitespace();
    let day = date_parts.next()?;
    if let Some(month) = date_parts.next() {
        const MONTHS: [&str; 12] = [
            "january",
            "february",
            "march",
            "april",
            "may",
            "june",
            "july",
            "august",
            "september",
            "october",
            "november",
            "december",
        ];
        let month = MONTHS.iter().position(|name| {
            name.eq_ignore_ascii_case(month) || name[..3].eq_ignore_ascii_case(month)
        })? + 1;
        let day: u32 = day.parse().ok()?;
        let year: i32 = date_parts.next()?.parse().ok()?;
        if date_parts.next().is_some() {
            return None;
        }
        let iso_date = format!("{year:04}-{month:02}-{day:02}");
        parse_date_time_ordered_ns(&iso_date, clock, false)
    } else {
        parse_date_time_ordered_ns(date, clock, detect_dmy_order([date]))
    }
}

/// Parse NOAA GML .l100 archives and simple tabular ozonesonde profiles into CF-1.12
/// timeSeriesProfile arrays.
pub fn read_gml_ozonesonde_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<Igra2ProfileDataset> {
    let mut site_map: HashMap<String, usize> = HashMap::new();
    let mut site_ids = Vec::new();
    let mut site_lat = Vec::new();
    let mut site_lon = Vec::new();
    let mut profile_ids = Vec::new();
    let mut reltimes = Vec::new();
    let mut launch_times_ns = Vec::new();
    let mut station_index = Vec::new();
    let mut row_size = Vec::new();
    let mut vars: HashMap<String, Vec<f64>> = HashMap::new();
    let mut observations = 0;

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines().peekable();

        let mut station = Path::new(path_name(path))
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("gml_site")
            .split('_')
            .next()
            .unwrap_or("gml_site");
        let mut lat = f64::NAN;
        let mut lon = f64::NAN;
        let mut launch_date = "";
        let mut launch_time = "";
        let mut archive = false;
        let mut columns: Vec<(String, &[f64])> = Vec::new();
        let mut values: Vec<Vec<f64>> = Vec::new();

        while let Some(raw) = lines.next() {
            let line = raw.trim();
            if line.is_empty() {
                continue;
            }
            if columns.is_empty() {
                let header = line.trim_start_matches('#').trim();
                if let Some((key, value)) = header.split_once(':') {
                    let value = value.trim();
                    match key.trim().to_ascii_lowercase().as_str() {
                        "station" | "station name" | "site" | "siteid" if !value.is_empty() => {
                            station = value;
                        }
                        "lat" | "latitude" => {
                            lat = value
                                .split_ascii_whitespace()
                                .next()
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(lat);
                        }
                        "lon" | "longitude" => {
                            lon = value
                                .split_ascii_whitespace()
                                .next()
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(lon);
                        }
                        "date" | "launch date" => launch_date = value,
                        "time" | "launch time" => launch_time = value,
                        _ => {}
                    }
                    continue;
                }
                let lower = header.to_ascii_lowercase();
                if !(lower.contains("press") || lower.contains("level"))
                    || !(lower.contains("temp") || lower.contains("o3") || lower.contains("alt"))
                {
                    continue;
                }
                let fields: Vec<_> = lower.split_ascii_whitespace().collect();
                archive = fields.starts_with(&["level", "press", "alt", "pottp"])
                    || (fields.starts_with(&["level", "press", "alt"])
                        && lines.peek().is_some_and(|units| {
                            units
                                .split_ascii_whitespace()
                                .any(|unit| unit.eq_ignore_ascii_case("atmcm"))
                        }));
                if archive {
                    let count = GML_L100_COLUMNS.len() - usize::from(!lower.contains("uncert"));
                    columns = GML_L100_COLUMNS[..count]
                        .iter()
                        .map(|&(name, missing)| (name.to_owned(), missing))
                        .collect();
                } else {
                    let names = if lower.contains(',') {
                        split_delimited_quoted(&lower, ',')
                    } else {
                        fields.iter().map(|s| (*s).to_owned()).collect()
                    };
                    for name in &names {
                        let name = gml_column_name(name);
                        if columns.iter().any(|(existing, _)| existing == name) {
                            return Err(CoreError::malformed(
                                path,
                                format!("duplicate ozonesonde column {name:?}"),
                            ));
                        }
                        columns.push((name.to_owned(), &[]));
                    }
                }
                values = vec![Vec::new(); columns.len()];
                continue;
            }

            let csv;
            let tokens: Vec<&str> = if !archive && line.contains(',') {
                csv = split_delimited_quoted(line, ',');
                csv.iter().map(String::as_str).collect()
            } else {
                line.split_ascii_whitespace().collect()
            };
            // Unit rows and comments have no numeric level index.
            if tokens
                .first()
                .and_then(|token| token.parse::<f64>().ok())
                .is_none()
            {
                continue;
            }
            if archive && tokens.len() != columns.len() {
                return Err(CoreError::malformed(
                    path,
                    format!(
                        "expected {} columns in GML .l100 profile row, found {}",
                        columns.len(),
                        tokens.len()
                    ),
                ));
            }
            if tokens.len() < columns.len() {
                continue;
            }
            for ((token, (_, missing)), output) in tokens.iter().zip(&columns).zip(&mut values) {
                let value = token.parse::<f64>().unwrap_or(f64::NAN);
                let valid = if archive {
                    value.is_finite() && !missing.contains(&value)
                } else {
                    value < 8999.0 && value > -899.0 && (value - 99.9).abs() > 1e-4
                };
                output.push(if valid { value } else { f64::NAN });
            }
        }

        let levels = values.first().map_or(0, Vec::len);
        if levels == 0 {
            return Err(CoreError::malformed(
                path,
                "GML ozonesonde file contained zero valid vertical profile levels",
            ));
        }
        let count = i32::try_from(levels)
            .map_err(|_| CoreError::malformed(path, "too many levels in GML ozonesonde profile"))?;

        // Only merge a profile after validation, so a tolerated malformed file leaves no partial rows.
        let station = if archive {
            gml_station_name(station)
        } else {
            station
        };
        let site = *site_map.entry(station.to_owned()).or_insert_with(|| {
            let index = site_ids.len();
            site_ids.push(station.to_owned());
            site_lat.push(lat);
            site_lon.push(lon);
            index
        });
        profile_ids.push(format!("{station}_{}", profile_ids.len()));
        reltimes.push(launch_time.to_owned());
        // NumPy uses i64::MIN for missing datetime64 values.
        launch_times_ns.push(gml_launch_timestamp(launch_date, launch_time).unwrap_or(i64::MIN));
        station_index.push(site as i32);
        row_size.push(count);
        for ((name, _), column) in columns.into_iter().zip(values) {
            vars.entry(name)
                .or_insert_with(|| vec![f64::NAN; observations])
                .extend(column);
        }
        observations += levels;
        for column in vars.values_mut() {
            column.resize(observations, f64::NAN);
        }
        Ok(())
    })?;

    Ok(Igra2ProfileDataset {
        site_ids,
        site_lat,
        site_lon,
        profile_ids,
        reltimes,
        launch_times_ns,
        station_index,
        row_size,
        pw: None,
        cape: None,
        cin: None,
        vars,
        skipped,
    })
}
