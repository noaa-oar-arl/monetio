use std::collections::HashMap;
use std::path::Path;

use crate::ascii::{collect_with_tolerance, read_decompressed_bytes};
use crate::dsg::{build_ragged_dsg, RaggedDsg};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::{path_name, OpenInput};
use crate::numeric::time::ymd_hms_ns;

#[derive(Debug, Clone)]
pub struct NasaAmesParsed {
    pub dsg: RaggedDsg,
    pub global_attrs: HashMap<String, String>,
    pub skipped: Vec<SkippedInput>,
}

/// Parse NASA-Ames 1001 files:
/// - `comma_delimited = false`: ACTRIS / EBAS space-delimited (`featureType="timeSeries"`, IVAR in days since ref date)
/// - `comma_delimited = true`: ICARTT `.ict` comma-delimited (`featureType="trajectory"`, IVAR in seconds since ref date)
pub fn read_nasa_ames_1001_files(
    files: &[String],
    comma_delimited: bool,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<NasaAmesParsed> {
    let mut inst_ids = Vec::new();
    let mut times_ns = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut elevs = Vec::new();
    let mut var_buffers: HashMap<String, Vec<f64>> = HashMap::new();
    let mut global_attrs: HashMap<String, String> = HashMap::new();

    let split_tokens = |line: &str| -> Vec<String> {
        if comma_delimited {
            line.split(',').map(|s| s.trim().to_string()).collect()
        } else {
            line.split_ascii_whitespace()
                .map(|s| s.to_string())
                .collect()
        }
    };

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines();

        let l1 = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty NASA-Ames 1001 file"))?;
        let l1_toks = split_tokens(l1);
        let n_header: usize = l1_toks
            .first()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| CoreError::malformed(path, "invalid n_header in line 1"))?;
        let ffi: usize = l1_toks.get(1).and_then(|s| s.parse().ok()).unwrap_or(0);
        if ffi != 1001 || n_header < 13 {
            return Err(CoreError::malformed(
                path,
                format!("expected NASA-Ames FFI 1001 with n_header>=13, got FFI={ffi}, n_header={n_header}"),
            ));
        }

        let pi = lines.next().unwrap_or("").trim().to_string();
        let org = lines.next().unwrap_or("").trim().to_string();
        let submitter = lines.next().unwrap_or("").trim().to_string();
        let project = lines.next().unwrap_or("").trim().to_string();
        let _vol = lines.next().unwrap_or("");

        global_attrs.entry("PI".into()).or_insert(pi);
        global_attrs.entry("organization".into()).or_insert(org);
        global_attrs.entry("source".into()).or_insert(submitter);
        global_attrs.entry("project".into()).or_insert(project);

        let date_toks = split_tokens(lines.next().unwrap_or(""));
        if date_toks.len() < 3 {
            return Err(CoreError::malformed(
                path,
                "invalid reference date line in header",
            ));
        }
        let ref_y: i32 = date_toks[0]
            .parse()
            .map_err(|_| CoreError::malformed(path, "bad ref year"))?;
        let ref_m: u32 = date_toks[1]
            .parse()
            .map_err(|_| CoreError::malformed(path, "bad ref month"))?;
        let ref_d: u32 = date_toks[2]
            .parse()
            .map_err(|_| CoreError::malformed(path, "bad ref day"))?;
        let ref_ns = ymd_hms_ns(ref_y, ref_m, ref_d, 0, 0, 0, 0)
            .ok_or_else(|| CoreError::malformed(path, "invalid calendar date in header"))?;

        let _interval = lines.next().unwrap_or("");
        let ivar_raw = lines.next().unwrap_or("");
        let ivar_parts = split_tokens(ivar_raw);
        let ivar_unit_hint = ivar_raw.to_ascii_lowercase();
        let ivar_in_seconds = comma_delimited || ivar_unit_hint.contains("sec");
        let _ivar_name = ivar_parts.first().cloned().unwrap_or_else(|| "time".into());

        let n_vars: usize = lines
            .next()
            .unwrap_or("0")
            .trim()
            .parse()
            .map_err(|_| CoreError::malformed(path, "invalid n_vars"))?;
        let scales: Vec<f64> = split_tokens(lines.next().unwrap_or(""))
            .iter()
            .filter_map(|s| s.parse().ok())
            .collect();
        let missing: Vec<f64> = split_tokens(lines.next().unwrap_or(""))
            .iter()
            .map(|s| s.parse().unwrap_or(f64::NAN))
            .collect();

        let mut dvar_names = Vec::with_capacity(n_vars);
        for _ in 0..n_vars {
            let raw_v = lines.next().unwrap_or("");
            let vname = raw_v.split(',').next().unwrap_or(raw_v).trim().to_string();
            dvar_names.push(vname);
        }

        let mut header_lat = f64::NAN;
        let mut header_lon = f64::NAN;
        let mut header_elev = f64::NAN;
        let mut header_site: Option<String> = None;

        let consumed = 12 + n_vars;
        for _ in consumed..n_header {
            let Some(mline) = lines.next() else { break };
            if mline.contains("Station latitude:") {
                if let Some(v) = mline.split(':').nth(1) {
                    header_lat = v
                        .split_ascii_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(f64::NAN);
                }
            } else if mline.contains("Station longitude:") {
                if let Some(v) = mline.split(':').nth(1) {
                    header_lon = v
                        .split_ascii_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(f64::NAN);
                }
            } else if mline.contains("Station altitude:") {
                if let Some(v) = mline.split(':').nth(1) {
                    header_elev = v
                        .split_ascii_whitespace()
                        .next()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(f64::NAN);
                }
            } else if mline.contains("Station code:") || mline.contains("Station name:") {
                if header_site.is_none() {
                    if let Some(v) = mline.split(':').nth(1) {
                        let s = v.trim();
                        if !s.is_empty() {
                            header_site = Some(s.to_string());
                        }
                    }
                }
            }
        }

        let default_inst = header_site.unwrap_or_else(|| {
            Path::new(path_name(path))
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("flight_0")
                .to_string()
        });

        // Identify if columns carry dynamic lat/lon/altitude (ICARTT aircraft tracks)
        let mut lat_col: Option<usize> = None;
        let mut lon_col: Option<usize> = None;
        let mut alt_col: Option<usize> = None;
        for (i, vn) in dvar_names.iter().enumerate() {
            let l = vn.to_ascii_lowercase();
            if (l == "latitude" || l == "lat" || l.starts_with("lat_")) && lat_col.is_none() {
                lat_col = Some(i);
            } else if (l == "longitude" || l == "lon" || l.starts_with("lon_")) && lon_col.is_none()
            {
                lon_col = Some(i);
            } else if (l == "altitude" || l == "alt" || l == "gps_alt") && alt_col.is_none() {
                alt_col = Some(i);
            }
        }

        for (i, vn) in dvar_names.iter().enumerate() {
            if Some(i) == lat_col || Some(i) == lon_col || Some(i) == alt_col {
                continue;
            }
            let cur_len = times_ns.len();
            var_buffers
                .entry(vn.clone())
                .or_insert_with(|| vec![f64::NAN; cur_len]);
        }

        let before = times_ns.len();
        for dline in lines {
            let trimmed = dline.trim();
            if trimmed.is_empty() {
                continue;
            }
            let toks = split_tokens(trimmed);
            if toks.len() < 1 + n_vars {
                continue;
            }
            // Occasionally row 0 after n_header repeats column names in ICARTT v2
            let Ok(ivar_val) = toks[0].parse::<f64>() else {
                continue;
            };
            let offset_ns = if ivar_in_seconds {
                (ivar_val * 1_000_000_000.0).round() as i64
            } else {
                (ivar_val * 86_400.0 * 1_000_000_000.0).round() as i64
            };
            let t_ns = ref_ns + offset_ns;

            let decode_dvar = |i: usize| -> f64 {
                let Ok(raw) = toks[1 + i].parse::<f64>() else {
                    return f64::NAN;
                };
                let miss = missing.get(i).copied().unwrap_or(f64::NAN);
                if miss.is_finite() && (raw - miss).abs() <= 1e-4 {
                    return f64::NAN;
                }
                let scale = scales.get(i).copied().unwrap_or(1.0);
                raw * scale
            };

            let row_lat = lat_col.map(&decode_dvar).unwrap_or(header_lat);
            let row_lon = lon_col.map(&decode_dvar).unwrap_or(header_lon);
            let row_elev = alt_col.map(&decode_dvar).unwrap_or(header_elev);

            inst_ids.push(default_inst.clone());
            times_ns.push(t_ns);
            lats.push(row_lat);
            lons.push(row_lon);
            elevs.push(row_elev);

            for (i, vn) in dvar_names.iter().enumerate() {
                if Some(i) == lat_col || Some(i) == lon_col || Some(i) == alt_col {
                    continue;
                }
                let val = decode_dvar(i);
                var_buffers.get_mut(vn).unwrap().push(val);
            }
            let target_len = times_ns.len();
            for buf in var_buffers.values_mut() {
                if buf.len() < target_len {
                    buf.push(f64::NAN);
                }
            }
        }

        if times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "NASA-Ames 1001 file contained zero valid data rows",
            ));
        }
        Ok(())
    })?;

    let owned_vars: Vec<(String, Vec<f64>)> = var_buffers.into_iter().collect();
    let var_refs: Vec<(&str, &[f64])> = owned_vars
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_slice()))
        .collect();

    let coords_on_instance = !comma_delimited;
    let dsg = build_ragged_dsg(
        &inst_ids,
        &times_ns,
        Some(&lats),
        Some(&lons),
        Some(&elevs),
        &var_refs,
        true,
        coords_on_instance,
    )?;

    Ok(NasaAmesParsed {
        dsg,
        global_attrs,
        skipped,
    })
}
