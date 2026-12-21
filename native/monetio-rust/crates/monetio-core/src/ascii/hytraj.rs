use std::collections::HashMap;

use crate::ascii::{collect_with_tolerance, read_decompressed_bytes};
use crate::dsg::{build_ragged_dsg, RaggedDsg};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::ymd_hms_ns;

pub fn read_hytraj_files(
    files: &[String],
    renumber: bool,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<(RaggedDsg, Vec<SkippedInput>)> {
    let mut traj_ids = Vec::new();
    let mut times_ns = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut alts = Vec::new();
    let mut traj_ages = Vec::new();
    let mut extra_vars: HashMap<String, Vec<f64>> = HashMap::new();
    let mut file_counter = 0usize;

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let file_idx = file_counter;
        file_counter += 1;

        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines();

        let line1 = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty hytraj file"))?;
        let n_met: usize = line1
            .split_ascii_whitespace()
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| CoreError::malformed(path, "invalid n_met header"))?;
        for _ in 0..n_met {
            lines.next();
        }

        let line_start = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "missing n_start line"))?;
        let n_start: usize = line_start
            .split_ascii_whitespace()
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| CoreError::malformed(path, "invalid n_start header"))?;
        for _ in 0..n_start {
            lines.next();
        }

        let var_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "missing diagnostic variable header"))?;
        let var_names: Vec<String> = var_line
            .split_ascii_whitespace()
            .skip(1)
            .map(|s| s.to_ascii_lowercase())
            .collect();

        for vn in &var_names {
            let cur_len = times_ns.len();
            extra_vars
                .entry(vn.clone())
                .or_insert_with(|| vec![f64::NAN; cur_len]);
        }

        let before = times_ns.len();
        for row in lines {
            let toks: Vec<&str> = row.split_ascii_whitespace().collect();
            if toks.len() < 12 {
                continue;
            }
            let tnum = toks[0];
            let Ok(mut yy) = toks[2].parse::<i32>() else {
                continue;
            };
            if yy < 100 {
                yy += if yy < 50 { 2000 } else { 1900 };
            }
            let Ok(mm) = toks[3].parse::<u32>() else {
                continue;
            };
            let Ok(dd) = toks[4].parse::<u32>() else {
                continue;
            };
            let Ok(hh) = toks[5].parse::<u32>() else {
                continue;
            };
            let Ok(mi) = toks[6].parse::<u32>() else {
                continue;
            };
            let Some(t_ns) = ymd_hms_ns(yy, mm, dd, hh, mi, 0, 0) else {
                continue;
            };

            let age = toks[8].parse::<f64>().unwrap_or(f64::NAN);
            let lat = toks[9].parse::<f64>().unwrap_or(f64::NAN);
            let lon = toks[10].parse::<f64>().unwrap_or(f64::NAN);
            let alt = toks[11].parse::<f64>().unwrap_or(f64::NAN);

            let tid = if renumber {
                format!("{file_idx}_{tnum}")
            } else {
                tnum.to_string()
            };

            traj_ids.push(tid);
            times_ns.push(t_ns);
            lats.push(lat);
            lons.push(lon);
            alts.push(alt);
            traj_ages.push(age);

            for (v_i, vn) in var_names.iter().enumerate() {
                let v = toks
                    .get(12 + v_i)
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(f64::NAN);
                extra_vars.get_mut(vn).unwrap().push(v);
            }
            let target_len = times_ns.len();
            for vec in extra_vars.values_mut() {
                if vec.len() < target_len {
                    vec.push(f64::NAN);
                }
            }
        }

        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "HYTRAJ file contained no valid trajectory endpoints",
            ));
        }
        Ok(())
    })?;

    let mut owned_vars: Vec<(String, Vec<f64>)> = vec![("traj_age".into(), traj_ages)];
    for (k, v) in extra_vars {
        owned_vars.push((k, v));
    }
    let var_refs: Vec<(&str, &[f64])> = owned_vars
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_slice()))
        .collect();

    let dsg = build_ragged_dsg(
        &traj_ids,
        &times_ns,
        Some(&lats),
        Some(&lons),
        Some(&alts),
        &var_refs,
        true,
        false,
    )?;
    Ok((dsg, skipped))
}
