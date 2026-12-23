use std::collections::HashMap;

use crate::ascii::{collect_with_tolerance, open_text, read_decompressed_bytes, read_line};
use crate::dsg::{
    build_ragged_dsg, build_ragged_from_long, scatter_orthogonal_timeseries, OrthogonalTimeSeries,
    RaggedDsg,
};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::{
    detect_dmy_order, parse_date_time_ordered_ns, parse_iso8601_utc_ns, parse_ymd_hm_str_ns,
};

#[derive(Debug, Clone)]
pub enum EpaDsg {
    Orthogonal(OrthogonalTimeSeries),
    Ragged(RaggedDsg),
}

#[derive(Debug, Clone)]
pub struct EpaParsed {
    pub dsg: EpaDsg,
    pub unit_mapping: HashMap<String, String>,
    pub skipped: Vec<SkippedInput>,
}

/// Split a delimited line honoring double-quoted fields (e.g. EPA AQS CSVs with commas inside addresses).
pub fn split_delimited_quoted(line: &str, delim: char) -> Vec<String> {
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
        } else if c == delim && !in_quotes {
            out.push(cur.trim().to_string());
            cur.clear();
        } else {
            cur.push(c);
        }
    }
    out.push(cur.trim().to_string());
    out
}

/// Map EPA AQS numeric parameter code -> MONETIO short species name (from `aqs.py`).
pub fn map_aqs_parameter_code(code_str: &str) -> Option<&'static str> {
    let Ok(code) = code_str.trim().parse::<u32>() else {
        return None;
    };
    match code {
        88101 | 88502 => Some("PM2.5"),
        44201 => Some("OZONE"),
        81102 => Some("PM10"),
        42401 => Some("SO2"),
        42602 => Some("NO2"),
        42101 => Some("CO"),
        62101 => Some("TEMP"),
        88305 => Some("OC"),
        88306 | 88310 => Some("NO3f"),
        88307 => Some("ECf"),
        88316 => Some("ECf_optical"),
        88403 => Some("SO4f"),
        88312 => Some("TCf"),
        88104 => Some("Alf"),
        88107 => Some("Baf"),
        88313 => Some("BCf"),
        88109 => Some("Brf"),
        88110 => Some("Cdf"),
        88111 => Some("Caf"),
        88117 => Some("Cef"),
        88118 => Some("Csf"),
        88203 => Some("Cl-f"),
        88115 => Some("Clf"),
        88112 => Some("Crf"),
        88113 => Some("Cof"),
        88114 => Some("Cuf"),
        88121 => Some("Euf"),
        88143 => Some("Auf"),
        88127 => Some("Hff"),
        88131 => Some("Inf"),
        88126 => Some("Fef"),
        88146 => Some("Laf"),
        88128 => Some("Pbf"),
        88140 => Some("Mgf"),
        88132 => Some("Mnf"),
        88142 => Some("Hgf"),
        88134 => Some("Mof"),
        88136 => Some("Nif"),
        88147 => Some("Nbf"),
        88152 => Some("Pf"),
        88303 => Some("K+f"),
        88176 => Some("Rbf"),
        88162 => Some("Smf"),
        88163 => Some("Scf"),
        88154 => Some("Sef"),
        88165 => Some("Sif"),
        88166 => Some("Agf"),
        88302 => Some("Na+f"),
        88184 => Some("Naf"),
        88168 => Some("Srf"),
        88169 => Some("Sf"),
        88170 => Some("Taf"),
        88172 => Some("Tbf"),
        88160 => Some("Snf"),
        88161 => Some("Tif"),
        88186 => Some("Wf"),
        88314 => Some("C_370nmf"),
        88179 => Some("Uf"),
        88164 => Some("Vf"),
        88183 => Some("Yf"),
        88167 => Some("Znf"),
        88185 => Some("Zrf"),
        88103 => Some("Asf"),
        88105 => Some("Bef"),
        88124 => Some("Gaf"),
        88180 => Some("Kf"),
        88301 => Some("NH4+f"),
        42600 => Some("NOY"),
        42601 => Some("NO"),
        42603 => Some("NOX"),
        61103 | 61101 => Some("WS"),
        61104 | 61102 => Some("WD"),
        62201 => Some("RH"),
        62103 => Some("DP"),
        _ => None,
    }
}

/// Standardize EPA AQS units and scale factors (matching `epa_utils.standardize_epa_units`):
/// e.g. `"Parts per million"` -> `"ppb"` (`* 1000.0`) for OZONE/NO2/SO2/NO/NOX/NOY, or `"ppm"` for CO.
pub fn normalize_epa_unit_and_value(var_name: &str, raw_unit: &str, val: f64) -> (String, f64) {
    let u = raw_unit.trim();
    let ul = u.to_ascii_lowercase();
    if ul == "parts per million" || ul == "ppm" {
        if matches!(var_name, "OZONE" | "SO2" | "NO2" | "NO" | "NOX" | "NOY") {
            return ("ppb".into(), val * 1000.0);
        }
        return ("ppm".into(), val);
    }
    if ul == "parts per billion" || ul == "ppb" {
        return ("ppb".into(), val);
    }
    if ul == "parts per billion carbon" || ul == "ppbc" {
        return ("ppbC".into(), val);
    }
    if ul.contains("micrograms/cubic meter") || ul == "ug/m3" {
        return ("ug/m3".into(), val);
    }
    if ul.contains("degrees fahrenheit") {
        return ("degK".into(), (val - 32.0) * (5.0 / 9.0) + 273.15);
    }
    if ul.contains("knots") {
        return ("m/s".into(), val * 0.514_444);
    }
    (u.to_string(), val)
}

/// Parse EPA AQS hourly & daily CSV / `.zip` files directly into CF-1.12 `timeSeries`.
/// Supports date pushdown (`drange_ns`), site filtering, VOC naming, and orthogonal/ragged output.
#[allow(clippy::too_many_arguments)]
pub fn read_aqs_files(
    files: &[String],
    orthogonal: bool,
    drange_ns: Option<(i64, i64)>,
    siteids_filter: Option<&[String]>,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<EpaParsed> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut var_names = Vec::new();
    let mut values = Vec::new();
    let mut unit_mapping: HashMap<String, String> = HashMap::new();
    let has_filter = drange_ns.is_some() || siteids_filter.is_some();
    let mut expected_hourly: Option<bool> = None;

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let is_voc = path.to_ascii_uppercase().contains("VOC");
        let mut input = open_text(path, open)?;
        let mut buffer = Vec::new();
        let header = read_line(&mut *input, &mut buffer, path)?
            .ok_or_else(|| CoreError::malformed(path, "empty AQS CSV file"))?;
        let headers: Vec<String> = split_delimited_quoted(&String::from_utf8_lossy(header), ',')
            .into_iter()
            .map(|h| h.to_ascii_lowercase())
            .collect();

        let pos = |name: &str| headers.iter().position(|h| h == name);
        let st_i = pos("state code")
            .ok_or_else(|| CoreError::malformed(path, "missing 'State Code' column in AQS CSV"))?;
        let co_i = pos("county code")
            .ok_or_else(|| CoreError::malformed(path, "missing 'County Code' column in AQS CSV"))?;
        let sn_i = pos("site num")
            .ok_or_else(|| CoreError::malformed(path, "missing 'Site Num' column in AQS CSV"))?;
        let pc_i = pos("parameter code");
        let pn_i = pos("parameter name");
        let lat_i = pos("latitude");
        let lon_i = pos("longitude");
        let dgmt_i = pos("date gmt");
        let tgmt_i = pos("time gmt");
        let dloc_i = pos("date local");
        let tloc_i = pos("time local");
        let obs_i = pos("sample measurement")
            .or_else(|| pos("arithmetic mean"))
            .ok_or_else(|| {
                CoreError::malformed(
                    path,
                    "missing 'Sample Measurement' or 'Arithmetic Mean' in AQS CSV",
                )
            })?;
        let unit_i = pos("units of measure");
        let is_hourly_layout = dgmt_i.is_some() && tgmt_i.is_some();
        if let Some(prev_hourly) = expected_hourly {
            if prev_hourly != is_hourly_layout {
                return Err(CoreError::InvalidArgument(
                    "AQS inputs mix hourly (GMT) and daily (local) file layouts".into(),
                ));
            }
        }

        let min_columns = [
            Some(st_i),
            Some(co_i),
            Some(sn_i),
            Some(obs_i),
            dgmt_i,
            tgmt_i,
            dloc_i,
            tloc_i,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(obs_i)
            + 1;
        let mut file_units = HashMap::new();
        let mut saw_valid = false;
        let before = times_ns.len();

        loop {
            let raw = match read_line(&mut *input, &mut buffer, path) {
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
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let cols = split_delimited_quoted(trimmed, ',');
            if cols.len() < min_columns {
                continue;
            }

            let t_opt = if let (Some(di), Some(ti)) = (dgmt_i, tgmt_i) {
                parse_ymd_hm_str_ns(&cols[di], &cols[ti])
            } else if let (Some(di), Some(ti)) = (dloc_i, tloc_i) {
                parse_ymd_hm_str_ns(&cols[di], &cols[ti])
            } else if let Some(di) = dloc_i {
                parse_ymd_hm_str_ns(&cols[di], "")
            } else {
                None
            };
            let Some(t_ns) = t_opt else { continue };
            saw_valid = true;

            if let Some((t0, t1)) = drange_ns {
                if t_ns < t0 || t_ns > t1 {
                    continue;
                }
            }

            let sid = format!("{:0>2}{:0>3}{:0>4}", cols[st_i], cols[co_i], cols[sn_i]);
            if let Some(allowed) = siteids_filter {
                if !allowed.iter().any(|a| a == &sid) {
                    continue;
                }
            }

            let Ok(raw_obs) = cols[obs_i].parse::<f64>() else {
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
            if !lat.is_finite() || !lon.is_finite() {
                continue;
            }

            let vname = if is_voc {
                pn_i.and_then(|i| cols.get(i))
                    .map(|s| s.to_ascii_uppercase())
                    .unwrap_or_else(|| "VOC".into())
            } else {
                pc_i.and_then(|i| cols.get(i))
                    .and_then(|s| map_aqs_parameter_code(s))
                    .map(|s| s.to_string())
                    .or_else(|| pn_i.and_then(|i| cols.get(i)).cloned())
                    .unwrap_or_else(|| "UNKNOWN".into())
            };

            let raw_unit = unit_i
                .and_then(|i| cols.get(i))
                .map(|s| s.as_str())
                .unwrap_or("");
            let (norm_unit, scaled_obs) = normalize_epa_unit_and_value(&vname, raw_unit, raw_obs);
            if !norm_unit.is_empty() {
                file_units.entry(vname.clone()).or_insert(norm_unit);
            }

            times_ns.push(t_ns);
            site_ids.push(sid);
            lats.push(lat);
            lons.push(lon);
            var_names.push(vname);
            values.push(scaled_obs);
        }

        if !saw_valid || (!has_filter && times_ns.len() == before) {
            return Err(CoreError::malformed(
                path,
                "AQS CSV contained zero valid records",
            ));
        }
        expected_hourly = Some(is_hourly_layout);
        for (name, unit) in file_units {
            unit_mapping.entry(name).or_insert(unit);
        }
        Ok(())
    })?;

    if times_ns.is_empty() {
        return Err(CoreError::malformed(
            files[0].clone(),
            "AQS inputs contained zero records matching filters",
        ));
    }

    finalize_long_epa_dsg(
        orthogonal,
        times_ns,
        site_ids,
        Some(lats),
        Some(lons),
        None,
        var_names,
        values,
        unit_mapping,
        skipped,
    )
}

/// Parse EPA CEMS hourly emissions CSV / `.zip` files directly into CF-1.12 `timeSeries`.
/// Matches `cems.py` keyword column harmonization (`so2_lbs`, `nox_lbs`, `co2_short_tons`, `gross_load_mw`, etc.).
pub fn read_cems_files(
    files: &[String],
    orthogonal: bool,
    drange_ns: Option<(i64, i64)>,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<EpaParsed> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut cols_map: HashMap<String, Vec<f64>> = HashMap::new();
    let mut has_latlon = false;

    let standardize_cems_col = |raw: &str| -> String {
        let cl = raw.trim().to_ascii_lowercase();
        if cl.contains("orispl") || cl == "facility id" || cl == "facility_id" {
            return "orispl_code".into();
        }
        if cl.contains("so2") && cl.contains("lbs") && !cl.contains("rate") {
            return "so2_lbs".into();
        }
        if cl.contains("nox") && cl.contains("lbs") && !cl.contains("rate") {
            return "nox_lbs".into();
        }
        if cl.contains("co2")
            && (cl.contains("tons") || cl.contains("mass"))
            && !cl.contains("rate")
        {
            return "co2_short_tons".into();
        }
        if cl.contains("gross") && cl.contains("load") {
            return "gross_load_mw".into();
        }
        if cl.contains("steam") && cl.contains("load") {
            return "steam_load_1000lb_hr".into();
        }
        if cl.contains("heat") && cl.contains("input") {
            return "heat_input_mmbtu".into();
        }
        if cl == "date" || cl == "op_date" {
            return "date".into();
        }
        if cl == "hour" || cl == "op_hour" {
            return "hour".into();
        }
        if cl.contains("lat") {
            return "latitude".into();
        }
        if cl.contains("lon") {
            return "longitude".into();
        }
        cl.replace(' ', "_")
    };

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines();

        let hdr_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty CEMS CSV file"))?;
        let headers: Vec<String> = split_delimited_quoted(hdr_line, ',')
            .into_iter()
            .map(|h| standardize_cems_col(&h))
            .collect();

        let date_i = headers
            .iter()
            .position(|h| h == "date")
            .ok_or_else(|| CoreError::malformed(path, "missing Date column in CEMS CSV"))?;
        let hour_i = headers
            .iter()
            .position(|h| h == "hour")
            .ok_or_else(|| CoreError::malformed(path, "missing Hour column in CEMS CSV"))?;
        let site_i = headers.iter().position(|h| h == "orispl_code");
        let lat_i = headers.iter().position(|h| h == "latitude");
        let lon_i = headers.iter().position(|h| h == "longitude");
        if lat_i.is_some() && lon_i.is_some() {
            has_latlon = true;
        }

        let numeric_targets = [
            "so2_lbs",
            "nox_lbs",
            "co2_short_tons",
            "gross_load_mw",
            "steam_load_1000lb_hr",
            "heat_input_mmbtu",
        ];
        let mut active_cols: Vec<(usize, String)> = Vec::new();
        for (idx, h) in headers.iter().enumerate() {
            if numeric_targets.contains(&h.as_str()) {
                let cur_len = times_ns.len();
                cols_map
                    .entry(h.clone())
                    .or_insert_with(|| vec![f64::NAN; cur_len]);
                active_cols.push((idx, h.clone()));
            }
        }

        let remaining_lines: Vec<&str> = lines.collect();
        let prefer_dmy = detect_dmy_order(remaining_lines.iter().take(64).filter_map(|r| {
            let t = r.trim();
            if t.is_empty() {
                return None;
            }
            t.split(',').nth(date_i).map(|s| s.trim_matches('"').trim())
        }));

        let before = times_ns.len();
        for raw in remaining_lines {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let cols = split_delimited_quoted(trimmed, ',');
            if cols.len() <= date_i.max(hour_i) {
                continue;
            }
            let Some(base_ns) = parse_date_time_ordered_ns(&cols[date_i], "", prefer_dmy) else {
                continue;
            };
            let Ok(hr) = cols[hour_i].parse::<i64>() else {
                continue;
            };
            let t_ns = base_ns + hr * 3_600 * 1_000_000_000;
            if let Some((t0, t1)) = drange_ns {
                if t_ns < t0 || t_ns > t1 {
                    continue;
                }
            }

            let sid = site_i
                .and_then(|i| cols.get(i))
                .cloned()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "cems_facility".into());
            let lat = lat_i
                .and_then(|i| cols.get(i))
                .and_then(|s| s.parse().ok())
                .unwrap_or(f64::NAN);
            let lon = lon_i
                .and_then(|i| cols.get(i))
                .and_then(|s| s.parse().ok())
                .unwrap_or(f64::NAN);

            times_ns.push(t_ns);
            site_ids.push(sid);
            lats.push(lat);
            lons.push(lon);

            for &(ci, ref cname) in &active_cols {
                let v = cols
                    .get(ci)
                    .and_then(|s| s.parse::<f64>().ok())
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

        if drange_ns.is_none() && times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "CEMS CSV contained zero valid rows",
            ));
        }
        Ok(())
    })?;

    if times_ns.is_empty() {
        return Err(CoreError::malformed(
            files[0].clone(),
            "no CEMS records matched",
        ));
    }

    let mut unit_mapping = HashMap::new();
    for (k, u) in [
        ("so2_lbs", "lbs"),
        ("nox_lbs", "lbs"),
        ("co2_short_tons", "short tons"),
        ("gross_load_mw", "MW"),
        ("steam_load_1000lb_hr", "1000 lb/hr"),
        ("heat_input_mmbtu", "MMBtu"),
    ] {
        if cols_map.contains_key(k) {
            unit_mapping.insert(k.to_string(), u.to_string());
        }
    }

    let lat_opt = if has_latlon {
        Some(lats.as_slice())
    } else {
        None
    };
    let lon_opt = if has_latlon {
        Some(lons.as_slice())
    } else {
        None
    };

    if orthogonal {
        let wide_vars: Vec<(String, Vec<f64>)> = cols_map.into_iter().collect();
        let dsg = scatter_orthogonal_timeseries(
            &times_ns, &site_ids, lat_opt, lon_opt, None, &wide_vars, None, None,
        )?;
        Ok(EpaParsed {
            dsg: EpaDsg::Orthogonal(dsg),
            unit_mapping,
            skipped,
        })
    } else {
        let owned: Vec<(String, Vec<f64>)> = cols_map.into_iter().collect();
        let refs: Vec<(&str, &[f64])> = owned
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        let dsg = build_ragged_dsg(
            &site_ids, &times_ns, lat_opt, lon_opt, None, &refs, true, true,
        )?;
        Ok(EpaParsed {
            dsg: EpaDsg::Ragged(dsg),
            unit_mapping,
            skipped,
        })
    }
}

/// Parse OpenAQ AWS Open Data archive `.csv` / `.csv.gz` files (`openaq_aws.py` / `openaq_v2`).
/// Schema: `location_id,sensors_id,location,datetime,lat,lon,parameter,units,value`
/// Converts gas species reported in `µg/m³` / `ug/m3` to `ppm` and appends `_ppm` / `_ugm3` suffixes
/// when `harmonize_openaq_units = true` (matching `OpenAQAWSReader`).
pub fn read_openaq_aws_csv_files(
    files: &[String],
    orthogonal: bool,
    harmonize_openaq_units: bool,
    drange_ns: Option<(i64, i64)>,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<EpaParsed> {
    let mut times_ns = Vec::new();
    let mut site_ids = Vec::new();
    let mut lats = Vec::new();
    let mut lons = Vec::new();
    let mut var_names = Vec::new();
    let mut values = Vec::new();
    let mut unit_mapping: HashMap<String, String> = HashMap::new();

    let ppm_factor = |p: &str| -> Option<f64> {
        match p {
            "o3" => Some(1990.0),
            "co" => Some(1160.0),
            "no2" | "nox" => Some(1900.0),
            "no" => Some(1240.0),
            "so2" => Some(2650.0),
            "ch4" => Some(664.0),
            "co2" => Some(1820.0),
            _ => None,
        }
    };

    let (_, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let text = String::from_utf8_lossy(&bytes);
        let mut lines = text.lines();

        let hdr_line = lines
            .next()
            .ok_or_else(|| CoreError::malformed(path, "empty OpenAQ CSV file"))?;
        let headers: Vec<String> = split_delimited_quoted(hdr_line, ',')
            .into_iter()
            .map(|h| h.to_ascii_lowercase())
            .collect();

        let pos = |names: &[&str]| headers.iter().position(|h| names.contains(&h.as_str()));
        let loc_i = pos(&["location_id", "locationid", "siteid"])
            .ok_or_else(|| CoreError::malformed(path, "missing location_id in OpenAQ CSV"))?;
        let dt_i = pos(&["datetime", "utc", "date_utc", "time"])
            .ok_or_else(|| CoreError::malformed(path, "missing datetime in OpenAQ CSV"))?;
        let lat_i = pos(&["lat", "latitude"]);
        let lon_i = pos(&["lon", "longitude"]);
        let param_i = pos(&["parameter", "variable"])
            .ok_or_else(|| CoreError::malformed(path, "missing parameter in OpenAQ CSV"))?;
        let unit_i = pos(&["units", "unit"]);
        let val_i = pos(&["value", "obs"])
            .ok_or_else(|| CoreError::malformed(path, "missing value in OpenAQ CSV"))?;

        let before = times_ns.len();
        for raw in lines {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let cols = split_delimited_quoted(trimmed, ',');
            if cols.len() <= val_i.max(dt_i) {
                continue;
            }
            let Some(t_ns) = parse_iso8601_utc_ns(&cols[dt_i]) else {
                continue;
            };
            if let Some((t0, t1)) = drange_ns {
                if t_ns < t0 || t_ns > t1 {
                    continue;
                }
            }
            let Ok(mut val) = cols[val_i].parse::<f64>() else {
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
            if !lat.is_finite() || !lon.is_finite() {
                continue;
            }

            let base_param = cols[param_i].to_ascii_lowercase();
            let raw_u = unit_i
                .and_then(|i| cols.get(i))
                .map(|s| s.as_str())
                .unwrap_or("");
            let is_ug = matches!(raw_u, "µg/m³" | "ug/m3" | "ugm-3" | "µgm-3");

            let (final_var, final_unit) = if harmonize_openaq_units {
                if let Some(fac) = ppm_factor(&base_param) {
                    if is_ug {
                        val /= fac;
                    }
                    (format!("{base_param}_ppm"), "ppm".to_string())
                } else if matches!(base_param.as_str(), "pm1" | "pm25" | "pm4" | "pm10" | "bc") {
                    (format!("{base_param}_ugm3"), "µg m-3".to_string())
                } else {
                    (base_param, raw_u.to_string())
                }
            } else {
                (base_param, raw_u.to_string())
            };

            if !final_unit.is_empty() {
                unit_mapping.entry(final_var.clone()).or_insert(final_unit);
            }

            times_ns.push(t_ns);
            site_ids.push(cols[loc_i].clone());
            lats.push(lat);
            lons.push(lon);
            var_names.push(final_var);
            values.push(val);
        }

        if drange_ns.is_none() && times_ns.len() == before {
            return Err(CoreError::malformed(
                path,
                "OpenAQ CSV contained zero valid rows",
            ));
        }
        Ok(())
    })?;

    if times_ns.is_empty() {
        return Err(CoreError::malformed(
            files[0].clone(),
            "no OpenAQ CSV records matched",
        ));
    }

    finalize_long_epa_dsg(
        orthogonal,
        times_ns,
        site_ids,
        Some(lats),
        Some(lons),
        None,
        var_names,
        values,
        unit_mapping,
        skipped,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn finalize_long_epa_dsg(
    orthogonal: bool,
    times_ns: Vec<i64>,
    site_ids: Vec<String>,
    lats: Option<Vec<f64>>,
    lons: Option<Vec<f64>>,
    elevs: Option<Vec<f64>>,
    var_names: Vec<String>,
    values: Vec<f64>,
    unit_mapping: HashMap<String, String>,
    skipped: Vec<SkippedInput>,
) -> CoreResult<EpaParsed> {
    if orthogonal {
        let dsg = scatter_orthogonal_timeseries(
            &times_ns,
            &site_ids,
            lats.as_deref(),
            lons.as_deref(),
            elevs.as_deref(),
            &[],
            Some(&var_names),
            Some(&values),
        )?;
        Ok(EpaParsed {
            dsg: EpaDsg::Orthogonal(dsg),
            unit_mapping,
            skipped,
        })
    } else {
        let dsg = build_ragged_from_long(
            &times_ns,
            &site_ids,
            lats.as_deref(),
            lons.as_deref(),
            elevs.as_deref(),
            &var_names,
            &values,
            true,
        )?;
        Ok(EpaParsed {
            dsg: EpaDsg::Ragged(dsg),
            unit_mapping,
            skipped,
        })
    }
}
