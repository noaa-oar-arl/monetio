use std::collections::HashMap;
use std::path::Path;

use crate::ascii::{collect_with_tolerance, read_decompressed_bytes};
use crate::dsg::{scatter_orthogonal_timeseries, OrthogonalTimeSeries};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::{path_name, OpenInput};
use crate::numeric::time::{y_jday_hm_ns, ymd_hms_ns};

fn clean_rad(s: &str) -> f64 {
    match s.parse::<f64>() {
        Ok(v)
            if (v - -9999.9).abs() > 1e-3
                && (v - -999.9).abs() > 1e-3
                && (v - -99.9).abs() > 1e-3
                && (v - -9999.0).abs() > 1e-3 =>
        {
            v
        }
        _ => f64::NAN,
    }
}

pub fn read_surfrad_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut elevs = Vec::new();

    let mut zen = Vec::new();
    let mut ghi = Vec::new();
    let mut dni = Vec::new();
    let mut dhi = Vec::new();
    let mut air_temperature = Vec::new();
    let mut relative_humidity = Vec::new();
    let mut wind_speed = Vec::new();
    let mut wind_direction = Vec::new();
    let mut surface_pressure = Vec::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines();
        let station_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty SURFRAD file"))?;
        let meta_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "missing SURFRAD coordinate line"))?;

        let station = station_line.trim().to_string();
        let meta: Vec<&str> = meta_line.split_ascii_whitespace().collect();
        let lat = meta
            .first()
            .and_then(|s| s.parse().ok())
            .unwrap_or(f64::NAN);
        let lon = meta.get(1).and_then(|s| s.parse().ok()).unwrap_or(f64::NAN);
        let elev = meta.get(2).and_then(|s| s.parse().ok()).unwrap_or(f64::NAN);

        let before = times_ns.len();
        for row in lines {
            let toks: Vec<&str> = row.split_ascii_whitespace().collect();
            if toks.len() < 48 {
                continue;
            }
            let Ok(year) = toks[0].parse::<i32>() else {
                continue;
            };
            let Ok(jday) = toks[1].parse::<u32>() else {
                continue;
            };
            let Ok(hour) = toks[4].parse::<u32>() else {
                continue;
            };
            let Ok(min) = toks[5].parse::<u32>() else {
                continue;
            };
            let Some(t_ns) = y_jday_hm_ns(year, jday, hour, min) else {
                continue;
            };

            times_ns.push(t_ns);
            site_ids.push(station.clone());
            lats.push(lat);
            lons.push(lon);
            elevs.push(elev);

            zen.push(clean_rad(toks[7]));
            ghi.push(clean_rad(toks[8]));
            dni.push(clean_rad(toks[12]));
            dhi.push(clean_rad(toks[14]));
            air_temperature.push(clean_rad(toks[38]));
            relative_humidity.push(clean_rad(toks[40]));
            wind_speed.push(clean_rad(toks[42]));
            wind_direction.push(clean_rad(toks[44]));
            surface_pressure.push(clean_rad(toks[46]));
        }

        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "SURFRAD input contains no valid 48-column observation rows",
            ));
        }
        Ok(())
    })?;

    let wide_vars = vec![
        ("zen".into(), zen),
        ("ghi".into(), ghi),
        ("dni".into(), dni),
        ("dhi".into(), dhi),
        ("air_temperature".into(), air_temperature),
        ("relative_humidity".into(), relative_humidity),
        ("wind_speed".into(), wind_speed),
        ("wind_direction".into(), wind_direction),
        ("surface_pressure".into(), surface_pressure),
    ];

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

/// Parse NOAA SOLRAD `.dat` files (standard 22-column & Madison `msn` 31-column DPIR layout).
pub fn read_solrad_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    const STD_COLS: &[&str] = &[
        "year",
        "jday",
        "month",
        "day",
        "hour",
        "minute",
        "dt",
        "solar_zenith",
        "ghi",
        "ghi_flag",
        "dni",
        "dni_flag",
        "dhi",
        "dhi_flag",
        "uvb",
        "uvb_flag",
        "uvb_temp",
        "uvb_temp_flag",
        "std_ghi",
        "std_dni",
        "std_dhi",
        "std_uvb",
    ];
    const MSN_COLS: &[&str] = &[
        "year",
        "jday",
        "month",
        "day",
        "hour",
        "minute",
        "dt",
        "solar_zenith",
        "ghi",
        "ghi_flag",
        "dni",
        "dni_flag",
        "dhi",
        "dhi_flag",
        "uvb",
        "uvb_flag",
        "uvb_temp",
        "uvb_temp_flag",
        "dpir",
        "dpir_flag",
        "dpirc",
        "dpirc_flag",
        "dpird",
        "dpird_flag",
        "std_ghi",
        "std_dni",
        "std_dhi",
        "std_uvb",
        "std_dpir",
        "std_dpirc",
        "std_dpird",
    ];

    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut elevs = Vec::new();
    let mut cols_map: HashMap<String, Vec<f64>> = HashMap::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let is_madison = Path::new(path_name(path))
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|f| f.to_ascii_lowercase().contains("msn"));

        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines();
        let station_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty SOLRAD file"))?;
        let meta_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "missing SOLRAD coordinate line"))?;

        let station = station_line.trim().to_string();
        let meta: Vec<&str> = meta_line.split_ascii_whitespace().collect();
        let lat = meta
            .first()
            .and_then(|s| s.parse().ok())
            .unwrap_or(f64::NAN);
        let lon = meta.get(1).and_then(|s| s.parse().ok()).unwrap_or(f64::NAN);
        let elev = meta.get(2).and_then(|s| s.parse().ok()).unwrap_or(f64::NAN);

        let before = times_ns.len();
        for row in lines {
            let toks: Vec<&str> = row.split_ascii_whitespace().collect();
            if toks.len() < 18 {
                continue;
            }
            let headers = if is_madison || toks.len() >= 28 {
                MSN_COLS
            } else {
                STD_COLS
            };
            let Ok(year) = toks[0].parse::<i32>() else {
                continue;
            };
            let Ok(month) = toks[2].parse::<u32>() else {
                continue;
            };
            let Ok(day) = toks[3].parse::<u32>() else {
                continue;
            };
            let Ok(hour) = toks[4].parse::<u32>() else {
                continue;
            };
            let Ok(min) = toks[5].parse::<u32>() else {
                continue;
            };
            let Some(t_ns) = ymd_hms_ns(year, month, day, hour, min, 0, 0) else {
                continue;
            };

            let cur_len = times_ns.len();
            times_ns.push(t_ns);
            site_ids.push(station.clone());
            lats.push(lat);
            lons.push(lon);
            elevs.push(elev);

            for (idx, &cname) in headers.iter().enumerate().skip(6) {
                if let Some(&tok) = toks.get(idx) {
                    let buf = cols_map
                        .entry(cname.to_string())
                        .or_insert_with(|| vec![f64::NAN; cur_len]);
                    buf.push(clean_rad(tok));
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
                "SOLRAD input contains no valid observation rows",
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
