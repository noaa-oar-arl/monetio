use std::collections::HashMap;

use crate::ascii::{collect_with_tolerance, read_decompressed_bytes};
use crate::dsg::{scatter_orthogonal_timeseries, OrthogonalTimeSeries};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::parse_pandora_iso_ns;

#[derive(Debug, Clone)]
pub struct PandoraParsed {
    pub dsg: OrthogonalTimeSeries,
    pub units: HashMap<String, String>,
    pub long_names: HashMap<String, String>,
    pub skipped: Vec<SkippedInput>,
}

#[derive(Debug, Clone)]
struct GasColumnBinding {
    var_name: String,
    gas_phrase: &'static str,
    col_idx: usize,
    unc_idx: Option<usize>,
    unc_is_total: bool,
    qa_idx: Option<usize>,
}

const KNOWN_GASES: &[(&str, &str)] = &[
    ("nitrogen dioxide", "nitrogen_dioxide"),
    ("ozone", "ozone"),
    ("formaldehyde", "formaldehyde"),
    ("sulfur dioxide", "sulfur_dioxide"),
    ("water vapor", "water_vapor"),
];

pub fn read_pandora_txt_files(
    files: &[String],
    allowed_qa_flags: Option<&[i32]>,
    drop_qa_rows: bool,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<PandoraParsed> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut elevs = Vec::new();
    let mut sza_vals = Vec::new();

    let mut gas_buffers: HashMap<String, Vec<f64>> = HashMap::new();
    let mut units = HashMap::new();
    let mut long_names = HashMap::new();
    units.insert("solar_zenith_angle".into(), "degrees".into());
    long_names.insert("solar_zenith_angle".into(), "Solar zenith angle".into());

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);

        let mut section = 0usize;
        let mut siteid = String::from("pandora_site");
        let mut lat = f64::NAN;
        let mut lon = f64::NAN;
        let mut elev = f64::NAN;

        let mut sza_idx: Option<usize> = None;
        let mut default_qa_idx: Option<usize> = None;
        let mut bindings: Vec<GasColumnBinding> = Vec::new();
        let mut pending_unc: Vec<(usize, String)> = Vec::new();
        let mut pending_qa: Vec<(usize, String)> = Vec::new();
        let mut file_timestamps = 0usize;

        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with("--------") {
                section += 1;
                if section == 2 {
                    if bindings.is_empty() {
                        return Err(CoreError::malformed(
                            path,
                            "Section 2 contains no recognizable Pandora vertical column definitions",
                        ));
                    }
                    for b in &mut bindings {
                        for (qi, qd) in &pending_qa {
                            if qd.contains(b.gas_phrase) && b.qa_idx.is_none() {
                                b.qa_idx = Some(*qi);
                            }
                        }
                        if b.qa_idx.is_none() {
                            b.qa_idx = default_qa_idx;
                        }
                        for (ui, ud) in &pending_unc {
                            let is_trop = b.var_name.ends_with("_tropospheric");
                            let ud_trop = ud.contains("tropospheric");
                            if ud.contains(b.gas_phrase) && (is_trop == ud_trop) {
                                let is_tot = ud.contains("total uncertainty");
                                if b.unc_idx.is_none() || (is_tot && !b.unc_is_total) {
                                    b.unc_idx = Some(*ui);
                                    b.unc_is_total = is_tot;
                                }
                            }
                        }
                        let cur_len = times_ns.len();
                        gas_buffers
                            .entry(b.var_name.clone())
                            .or_insert_with(|| vec![f64::NAN; cur_len]);
                        if b.unc_idx.is_some() {
                            let unc_name = format!("{}_uncertainty", b.var_name);
                            if let Some(u) = units.get(&b.var_name).cloned() {
                                units.entry(unc_name.clone()).or_insert(u);
                            }
                            gas_buffers
                                .entry(unc_name)
                                .or_insert_with(|| vec![f64::NAN; cur_len]);
                        }
                    }
                }
                continue;
            }
            if trimmed.is_empty() {
                continue;
            }

            if section == 0 {
                if let Some((k, v)) = trimmed.split_once(':') {
                    let kl = k.trim().to_ascii_lowercase();
                    let val = v.trim();
                    if kl.contains("short location name") {
                        siteid = val.to_string();
                    } else if kl.contains("location latitude") {
                        lat = val.parse().unwrap_or(f64::NAN);
                    } else if kl.contains("location longitude") {
                        lon = val.parse().unwrap_or(f64::NAN);
                    } else if kl.contains("location altitude") {
                        elev = val.parse().unwrap_or(f64::NAN);
                    }
                }
            } else if section == 1 {
                if let Some(rest) = trimmed.strip_prefix("Column ") {
                    if let Some((num_s, desc)) = rest.split_once(':') {
                        if let Ok(col_1based) = num_s.trim().parse::<usize>() {
                            let c_idx = col_1based.saturating_sub(1);
                            let dl = desc.to_ascii_lowercase();
                            if dl.contains("solar zenith angle") && sza_idx.is_none() {
                                sza_idx = Some(c_idx);
                            } else if dl.contains("l2 data quality flag") {
                                if default_qa_idx.is_none() {
                                    default_qa_idx = Some(c_idx);
                                }
                                pending_qa.push((c_idx, dl));
                            } else if dl.contains("uncertainty") && dl.contains("vertical column") {
                                pending_unc.push((c_idx, dl));
                            } else if (dl.contains("total vertical column amount")
                                || dl.contains("tropospheric vertical column amount"))
                                && !dl.contains("uncertainty")
                            {
                                let is_trop = dl.contains("tropospheric vertical column amount");
                                for &(phrase, base_name) in KNOWN_GASES {
                                    if dl.contains(phrase) {
                                        let vname = if is_trop {
                                            format!("{base_name}_tropospheric")
                                        } else {
                                            base_name.to_string()
                                        };
                                        if !bindings.iter().any(|b| b.var_name == vname) {
                                            let unit = extract_bracket_unit(desc)
                                                .unwrap_or_else(|| "mol m-2".into());
                                            units.insert(vname.clone(), unit);
                                            long_names
                                                .insert(vname.clone(), desc.trim().to_string());
                                            bindings.push(GasColumnBinding {
                                                var_name: vname,
                                                gas_phrase: phrase,
                                                col_idx: c_idx,
                                                unc_idx: None,
                                                unc_is_total: false,
                                                qa_idx: None,
                                            });
                                        }
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            } else if section >= 2 {
                let toks: Vec<&str> = trimmed.split_ascii_whitespace().collect();
                if toks.is_empty() {
                    continue;
                }
                let Some(t_ns) = parse_pandora_iso_ns(toks[0]) else {
                    continue;
                };
                file_timestamps += 1;

                let parse_tok = |idx: Option<usize>| -> f64 {
                    idx.and_then(|i| toks.get(i))
                        .and_then(|s| s.parse::<f64>().ok())
                        .map(|v| {
                            if !(-9e98..=9e98).contains(&v) {
                                f64::NAN
                            } else {
                                v
                            }
                        })
                        .unwrap_or(f64::NAN)
                };

                if drop_qa_rows {
                    if let Some(allowed) = allowed_qa_flags {
                        let any_ok = bindings.iter().any(|b| {
                            b.qa_idx
                                .and_then(|i| toks.get(i))
                                .and_then(|s| s.parse::<i32>().ok())
                                .is_none_or(|flag| allowed.contains(&flag))
                        });
                        if !any_ok {
                            continue;
                        }
                    }
                }

                times_ns.push(t_ns);
                site_ids.push(siteid.clone());
                lats.push(lat);
                lons.push(lon);
                elevs.push(elev);
                sza_vals.push(parse_tok(sza_idx));

                for b in &bindings {
                    let qa_ok = match (
                        allowed_qa_flags,
                        b.qa_idx
                            .and_then(|i| toks.get(i))
                            .and_then(|s| s.parse::<i32>().ok()),
                    ) {
                        (Some(allowed), Some(flag)) => allowed.contains(&flag),
                        _ => true,
                    };
                    let val = if qa_ok {
                        parse_tok(Some(b.col_idx))
                    } else {
                        f64::NAN
                    };
                    gas_buffers.get_mut(&b.var_name).unwrap().push(val);
                    if let Some(ui) = b.unc_idx {
                        let uval = if qa_ok { parse_tok(Some(ui)) } else { f64::NAN };
                        let uname = format!("{}_uncertainty", b.var_name);
                        gas_buffers.get_mut(&uname).unwrap().push(uval);
                    }
                }

                let target_len = times_ns.len();
                for buf in gas_buffers.values_mut() {
                    if buf.len() < target_len {
                        buf.push(f64::NAN);
                    }
                }
            }
        }

        if section < 2 || file_timestamps == 0 {
            return Err(CoreError::malformed(
                path,
                "no valid Pandora Blick L2 measurement timestamps parsed",
            ));
        }
        Ok(())
    })?;

    if times_ns.is_empty() {
        return Err(CoreError::malformed(
            files[0].clone(),
            "all Pandora rows were excluded by quality filtering",
        ));
    }

    let mut wide_vars: Vec<(String, Vec<f64>)> = vec![("solar_zenith_angle".into(), sza_vals)];
    for (k, v) in gas_buffers {
        wide_vars.push((k, v));
    }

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

    Ok(PandoraParsed {
        dsg,
        units,
        long_names,
        skipped,
    })
}

fn extract_bracket_unit(desc: &str) -> Option<String> {
    let start = desc.find('[')?;
    let end = desc[start + 1..].find(']')?;
    let raw = desc[start + 1..start + 1 + end].trim();
    if raw.eq_ignore_ascii_case("moles per square meter") {
        Some("mol m-2".into())
    } else {
        Some(raw.to_string())
    }
}
