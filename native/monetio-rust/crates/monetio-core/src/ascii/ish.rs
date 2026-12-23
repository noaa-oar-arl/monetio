use std::path::Path;

use crate::ascii::{collect_with_tolerance, open_text, read_line, slice_bytes_trimmed};
use crate::dsg::{scatter_orthogonal_timeseries, OrthogonalTimeSeries};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::{path_name, OpenInput};
use crate::numeric::time::ymd_hms_ns;

pub fn read_ish_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut elevs = Vec::new();

    let mut wdir = Vec::new();
    let mut ws = Vec::new();
    let mut ceiling = Vec::new();
    let mut vsb = Vec::new();
    let mut t = Vec::new();
    let mut dpt = Vec::new();
    let mut p = Vec::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let mut input = open_text(path, open)?;
        let mut buffer = Vec::new();
        let before = times_ns.len();

        loop {
            let line = match read_line(&mut *input, &mut buffer, path) {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(err) => {
                    times_ns.truncate(before);
                    site_ids.truncate(before);
                    for values in [
                        &mut lats,
                        &mut lons,
                        &mut elevs,
                        &mut wdir,
                        &mut ws,
                        &mut ceiling,
                        &mut vsb,
                        &mut t,
                        &mut dpt,
                        &mut p,
                    ] {
                        values.truncate(before);
                    }
                    return Err(err);
                }
            };
            if line.len() < 105 {
                continue;
            }
            let sid = slice_bytes_trimmed(line, 4, 15).to_string();
            let Ok(year) = slice_bytes_trimmed(line, 15, 19).parse::<i32>() else {
                continue;
            };
            let Ok(month) = slice_bytes_trimmed(line, 19, 21).parse::<u32>() else {
                continue;
            };
            let Ok(day) = slice_bytes_trimmed(line, 21, 23).parse::<u32>() else {
                continue;
            };
            let Ok(hour) = slice_bytes_trimmed(line, 23, 25).parse::<u32>() else {
                continue;
            };
            let Ok(min) = slice_bytes_trimmed(line, 25, 27).parse::<u32>() else {
                continue;
            };
            let Some(t_ns) = ymd_hms_ns(year, month, day, hour, min, 0, 0) else {
                continue;
            };

            let lat_raw = slice_bytes_trimmed(line, 28, 34)
                .parse::<f64>()
                .unwrap_or(99999.0);
            let lon_raw = slice_bytes_trimmed(line, 34, 41)
                .parse::<f64>()
                .unwrap_or(999999.0);
            let elev_raw = slice_bytes_trimmed(line, 46, 51)
                .parse::<f64>()
                .unwrap_or(9999.0);

            let lat = if (lat_raw.abs() - 99999.0).abs() < 1.0 || lat_raw.abs() > 90_000.0 {
                f64::NAN
            } else {
                lat_raw / 1000.0
            };
            let lon = if (lon_raw.abs() - 999999.0).abs() < 1.0 || lon_raw.abs() > 180_000.0 {
                f64::NAN
            } else {
                lon_raw / 1000.0
            };
            let elev = if (elev_raw.abs() - 9999.0).abs() < 1.0 {
                f64::NAN
            } else {
                elev_raw
            };

            let clean = |s: &str, miss: &[i32], div: f64| -> f64 {
                match s.parse::<i32>() {
                    Ok(v) if !miss.contains(&v) && !miss.contains(&v.abs()) => (v as f64) / div,
                    _ => f64::NAN,
                }
            };

            times_ns.push(t_ns);
            site_ids.push(sid);
            lats.push(lat);
            lons.push(lon);
            elevs.push(elev);
            wdir.push(clean(slice_bytes_trimmed(line, 60, 63), &[999], 1.0));
            ws.push(clean(slice_bytes_trimmed(line, 65, 69), &[9999], 10.0));
            ceiling.push(clean(slice_bytes_trimmed(line, 70, 75), &[99999], 1.0));
            vsb.push(clean(
                slice_bytes_trimmed(line, 78, 84),
                &[99999, 999999],
                1.0,
            ));
            t.push(clean(slice_bytes_trimmed(line, 87, 92), &[9999], 10.0));
            dpt.push(clean(slice_bytes_trimmed(line, 93, 98), &[9999], 10.0));
            p.push(clean(slice_bytes_trimmed(line, 99, 104), &[99999], 10.0));
        }

        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "ISH input contains no valid 105-byte mandatory-section records",
            ));
        }
        Ok(())
    })?;

    let wide_vars = vec![
        ("wdir".into(), wdir),
        ("ws".into(), ws),
        ("ceiling".into(), ceiling),
        ("vsb".into(), vsb),
        ("t".into(), t),
        ("dpt".into(), dpt),
        ("p".into(), p),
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

pub fn read_ish_lite_files(
    files: &[String],
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(OrthogonalTimeSeries, Vec<SkippedInput>)> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();

    let mut t2m = Vec::new();
    let mut dew_pt_temp = Vec::new();
    let mut press = Vec::new();
    let mut wdir = Vec::new();
    let mut ws = Vec::new();
    let mut sky_condition = Vec::new();
    let mut precip_1hr = Vec::new();
    let mut precip_6hr = Vec::new();

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let fname = Path::new(path_name(path))
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("unknown");
        let parts: Vec<&str> = fname.split('-').collect();
        let sid = if parts.len() >= 2 {
            format!("{}{}", parts[0], parts[1])
        } else {
            "unknown".to_string()
        };

        let mut input = open_text(path, open)?;
        let mut buffer = Vec::new();
        let before = times_ns.len();

        let clean = |tok: &str, div: f64| -> f64 {
            match tok.parse::<i32>() {
                Ok(v) if v != -9999 => (v as f64) / div,
                _ => f64::NAN,
            }
        };

        loop {
            let line = match read_line(&mut *input, &mut buffer, path) {
                Ok(Some(line)) => String::from_utf8_lossy(line),
                Ok(None) => break,
                Err(err) => {
                    times_ns.truncate(before);
                    site_ids.truncate(before);
                    for values in [
                        &mut t2m,
                        &mut dew_pt_temp,
                        &mut press,
                        &mut wdir,
                        &mut ws,
                        &mut sky_condition,
                        &mut precip_1hr,
                        &mut precip_6hr,
                    ] {
                        values.truncate(before);
                    }
                    return Err(err);
                }
            };
            let cols: Vec<&str> = line.split_ascii_whitespace().collect();
            if cols.len() < 12 {
                continue;
            }
            let Ok(y) = cols[0].parse::<i32>() else {
                continue;
            };
            let Ok(m) = cols[1].parse::<u32>() else {
                continue;
            };
            let Ok(d) = cols[2].parse::<u32>() else {
                continue;
            };
            let Ok(h) = cols[3].parse::<u32>() else {
                continue;
            };
            let Some(t_ns) = ymd_hms_ns(y, m, d, h, 0, 0, 0) else {
                continue;
            };

            times_ns.push(t_ns);
            site_ids.push(sid.clone());
            t2m.push(clean(cols[4], 10.0));
            dew_pt_temp.push(clean(cols[5], 10.0));
            press.push(clean(cols[6], 10.0));
            wdir.push(clean(cols[7], 1.0));
            ws.push(clean(cols[8], 10.0));
            sky_condition.push(clean(cols[9], 1.0));
            precip_1hr.push(clean(cols[10], 10.0));
            precip_6hr.push(clean(cols[11], 10.0));
        }

        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "ISH-Lite input contains no valid 12-column observation rows",
            ));
        }
        Ok(())
    })?;

    let wide_vars = vec![
        ("t2m".into(), t2m),
        ("dew_pt_temp".into(), dew_pt_temp),
        ("press".into(), press),
        ("wdir".into(), wdir),
        ("ws".into(), ws),
        ("sky_condition".into(), sky_condition),
        ("precip_1hr".into(), precip_1hr),
        ("precip_6hr".into(), precip_6hr),
    ];

    let dsg = scatter_orthogonal_timeseries(
        &times_ns, &site_ids, None, None, None, &wide_vars, None, None,
    )?;
    Ok((dsg, skipped))
}
