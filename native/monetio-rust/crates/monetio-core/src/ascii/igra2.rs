use std::collections::HashMap;

use crate::ascii::{
    collect_with_tolerance, read_decompressed_bytes, slice_bytes_trimmed, split_byte_lines,
};
use crate::error::{CoreError, CoreResult, SkippedInput};
use crate::input::OpenInput;
use crate::numeric::time::ymd_hms_ns;

#[derive(Debug, Clone)]
pub struct Igra2ProfileDataset {
    pub site_ids: Vec<String>,
    pub site_lat: Vec<f64>,
    pub site_lon: Vec<f64>,
    pub profile_ids: Vec<String>,
    pub reltimes: Vec<String>,
    pub launch_times_ns: Vec<i64>,
    pub station_index: Vec<i32>,
    pub row_size: Vec<i32>,
    pub pw: Option<Vec<f64>>,
    pub cape: Option<Vec<f64>>,
    pub cin: Option<Vec<f64>>,
    pub vars: HashMap<String, Vec<f64>>,
    pub skipped: Vec<SkippedInput>,
}

#[derive(Debug, Clone)]
pub struct Igra2StationTable {
    pub site_ids: Vec<String>,
    pub latitude: Vec<f64>,
    pub longitude: Vec<f64>,
    pub elevation: Vec<f64>,
    pub state: Vec<String>,
    pub name: Vec<String>,
    pub fstyear: Vec<i32>,
    pub lstyear: Vec<i32>,
    pub nobs: Vec<i32>,
}

#[inline]
fn clean_igra(val: Option<i32>, scale: f64, derived: bool) -> f64 {
    match val {
        None => f64::NAN,
        Some(v) => {
            if derived {
                if v == -99999 {
                    f64::NAN
                } else {
                    (v as f64) / scale
                }
            } else if v == -9999 || v == -8888 {
                f64::NAN
            } else {
                (v as f64) / scale
            }
        }
    }
}

/// Byte-safe fixed-width parser for NCEI `igra2-station-list.txt`.
/// Column spans match `monetio/readers/igra2.py` (`read_station_list`):
/// (0,11) siteid, (12,20) lat, (21,30) lon, (31,37) elev, (38,40) state,
/// (41,71) name, (72,76) fstyear, (77,81) lstyear, (82,88) nobs.
pub fn read_igra2_station_list(path: &str, open: &OpenInput<'_>) -> CoreResult<Igra2StationTable> {
    let bytes = read_decompressed_bytes(path, open)?;
    let mut site_ids = Vec::new();
    let mut latitude = Vec::new();
    let mut longitude = Vec::new();
    let mut elevation = Vec::new();
    let mut state = Vec::new();
    let mut name = Vec::new();
    let mut fstyear = Vec::new();
    let mut lstyear = Vec::new();
    let mut nobs = Vec::new();

    for line in split_byte_lines(&bytes) {
        if line.len() < 31 {
            continue;
        }
        let sid = slice_bytes_trimmed(line, 0, 11);
        if sid.is_empty() {
            continue;
        }
        let lat = slice_bytes_trimmed(line, 12, 20)
            .parse::<f64>()
            .ok()
            .filter(|&v| (-90.0..=90.0).contains(&v))
            .unwrap_or(f64::NAN);
        let lon = slice_bytes_trimmed(line, 21, 30)
            .parse::<f64>()
            .ok()
            .filter(|&v| (-180.0..=180.0).contains(&v))
            .unwrap_or(f64::NAN);
        let elev = slice_bytes_trimmed(line, 31, 37)
            .parse::<f64>()
            .ok()
            .filter(|&v| v > -998.0)
            .unwrap_or(f64::NAN);

        site_ids.push(sid.to_string());
        latitude.push(lat);
        longitude.push(lon);
        elevation.push(elev);
        state.push(slice_bytes_trimmed(line, 38, 40).to_string());
        name.push(slice_bytes_trimmed(line, 41, 71).to_string());
        fstyear.push(slice_bytes_trimmed(line, 72, 76).parse().unwrap_or(-1));
        lstyear.push(slice_bytes_trimmed(line, 77, 81).parse().unwrap_or(-1));
        nobs.push(slice_bytes_trimmed(line, 82, 88).parse().unwrap_or(0));
    }

    if site_ids.is_empty() {
        return Err(CoreError::malformed(
            path,
            "IGRA2 station list contained zero valid station entries",
        ));
    }

    Ok(Igra2StationTable {
        site_ids,
        latitude,
        longitude,
        elevation,
        state,
        name,
        fstyear,
        lstyear,
        nobs,
    })
}

/// Parse IGRA2 raw or derived sounding archives (`.txt`, `.gz`, `.zip`) into CF-1.12
/// `timeSeriesProfile` contiguous ragged arrays with `drange_ns` and `siteids` pushdown.
pub fn read_igra2_files(
    files: &[String],
    derived: bool,
    drange_ns: Option<(i64, i64)>,
    siteids_filter: Option<&[String]>,
    tolerate_input: bool,
    open: &OpenInput<'_>,
) -> CoreResult<Igra2ProfileDataset> {
    let (buffers, skipped) = collect_with_tolerance(files, tolerate_input, |path| {
        let bytes = read_decompressed_bytes(path, open)?;
        let has_header = split_byte_lines(&bytes).any(|l| l.first() == Some(&b'#'));
        if !has_header {
            return Err(CoreError::malformed(
                path,
                "no IGRA2 '#' sounding header records found",
            ));
        }
        Ok((path.to_string(), bytes))
    })?;

    let mut site_map: HashMap<String, usize> = HashMap::new();
    let mut site_ids: Vec<String> = Vec::new();
    let mut site_lat: Vec<f64> = Vec::new();
    let mut site_lon: Vec<f64> = Vec::new();

    let mut profile_ids: Vec<String> = Vec::new();
    let mut reltimes: Vec<String> = Vec::new();
    let mut launch_times_ns: Vec<i64> = Vec::new();
    let mut station_index: Vec<i32> = Vec::new();
    let mut row_size: Vec<i32> = Vec::new();

    let mut pw_vec = if derived { Some(Vec::new()) } else { None };
    let mut cape_vec = if derived { Some(Vec::new()) } else { None };
    let mut cin_vec = if derived { Some(Vec::new()) } else { None };

    let mut lvltyp1 = Vec::new();
    let mut lvltyp2 = Vec::new();
    let mut press = Vec::new();
    let mut gph = Vec::new();
    let mut temp = Vec::new();
    let mut rh = Vec::new();
    let mut dpdp = Vec::new();
    let mut wdir = Vec::new();
    let mut wspd = Vec::new();
    let mut etime = Vec::new();
    let mut calcgph = Vec::new();
    let mut uwnd = Vec::new();
    let mut vwnd = Vec::new();

    let has_filter = drange_ns.is_some() || siteids_filter.is_some();

    for (path, bytes) in buffers {
        let mut active_profile = false;
        let mut saw_any_valid_header = false;
        let before_obs = press.len();

        for line in split_byte_lines(&bytes) {
            if line.is_empty() {
                continue;
            }
            if line[0] == b'#' {
                let sid = slice_bytes_trimmed(line, 1, 12).to_string();
                let Ok(year) = slice_bytes_trimmed(line, 13, 17).parse::<i32>() else {
                    active_profile = false;
                    continue;
                };
                let Ok(month) = slice_bytes_trimmed(line, 18, 20).parse::<u32>() else {
                    active_profile = false;
                    continue;
                };
                let Ok(day) = slice_bytes_trimmed(line, 21, 23).parse::<u32>() else {
                    active_profile = false;
                    continue;
                };
                let mut hour = slice_bytes_trimmed(line, 24, 26)
                    .parse::<u32>()
                    .unwrap_or(0);
                if hour == 99 {
                    hour = 0;
                }
                let Some(t_ns) = ymd_hms_ns(year, month, day, hour, 0, 0, 0) else {
                    active_profile = false;
                    continue;
                };
                saw_any_valid_header = true;

                // O(1) sounding-level predicate pushdown: skip all levels of out-of-range launches!
                if let Some((t0, t1)) = drange_ns {
                    if t_ns < t0 || t_ns > t1 {
                        active_profile = false;
                        continue;
                    }
                }
                if let Some(allowed) = siteids_filter {
                    if !allowed.iter().any(|a| a == &sid) {
                        active_profile = false;
                        continue;
                    }
                }

                let relt = slice_bytes_trimmed(line, 27, 31).to_string();

                let (lat, lon) = if !derived && line.len() >= 62 {
                    // Coordinates are the two final fields. Reading whole tokens also
                    // handles shortened headers without parsing a fragment of a sentinel.
                    let mut fields = line[35..]
                        .rsplit(|b| b.is_ascii_whitespace())
                        .filter(|field| !field.is_empty());
                    let parse = |s: Option<&[u8]>, bound: i32| {
                        s.and_then(|field| std::str::from_utf8(field).ok())
                            .and_then(|field| field.parse::<i32>().ok())
                            .filter(|v| (-bound..=bound).contains(v) && *v != -999_999)
                            .map_or(f64::NAN, |v| f64::from(v) / 10_000.0)
                    };
                    let lon = parse(fields.next(), 1_800_000);
                    let lat = parse(fields.next(), 900_000);
                    (lat, lon)
                } else {
                    (f64::NAN, f64::NAN)
                };

                let s_idx = match site_map.get(&sid) {
                    Some(&idx) => {
                        if site_lat[idx].is_nan() && lat.is_finite() {
                            site_lat[idx] = lat;
                        }
                        if site_lon[idx].is_nan() && lon.is_finite() {
                            site_lon[idx] = lon;
                        }
                        idx
                    }
                    None => {
                        let idx = site_ids.len();
                        site_map.insert(sid.clone(), idx);
                        site_ids.push(sid.clone());
                        site_lat.push(lat);
                        site_lon.push(lon);
                        idx
                    }
                };

                profile_ids.push(format!("{sid}_{year:04}{month:02}{day:02}T{hour:02}Z"));
                reltimes.push(relt);
                launch_times_ns.push(t_ns);
                station_index.push(s_idx as i32);
                row_size.push(0);
                active_profile = true;

                if derived {
                    let pw_v =
                        clean_igra(slice_bytes_trimmed(line, 37, 43).parse().ok(), 100.0, true);
                    let cape_v =
                        clean_igra(slice_bytes_trimmed(line, 145, 151).parse().ok(), 1.0, true);
                    let cin_v =
                        clean_igra(slice_bytes_trimmed(line, 151, 157).parse().ok(), 1.0, true);
                    pw_vec.as_mut().unwrap().push(pw_v);
                    cape_vec.as_mut().unwrap().push(cape_v);
                    cin_vec.as_mut().unwrap().push(cin_v);
                }
            } else if active_profile {
                if !derived {
                    let l1 = slice_bytes_trimmed(line, 0, 1)
                        .parse::<i32>()
                        .map(|v| v as f64)
                        .unwrap_or(f64::NAN);
                    let l2 = slice_bytes_trimmed(line, 1, 2)
                        .parse::<i32>()
                        .map(|v| v as f64)
                        .unwrap_or(f64::NAN);
                    let p = clean_igra(slice_bytes_trimmed(line, 9, 15).parse().ok(), 1.0, false);
                    let g = clean_igra(slice_bytes_trimmed(line, 16, 21).parse().ok(), 1.0, false);
                    let t = clean_igra(slice_bytes_trimmed(line, 22, 27).parse().ok(), 10.0, false);
                    let r = clean_igra(slice_bytes_trimmed(line, 28, 33).parse().ok(), 10.0, false);
                    let d = clean_igra(slice_bytes_trimmed(line, 34, 39).parse().ok(), 10.0, false);
                    let wd = clean_igra(slice_bytes_trimmed(line, 40, 45).parse().ok(), 1.0, false);
                    let ws =
                        clean_igra(slice_bytes_trimmed(line, 46, 51).parse().ok(), 10.0, false);
                    let et = clean_igra(slice_bytes_trimmed(line, 3, 8).parse().ok(), 1.0, false);

                    lvltyp1.push(l1);
                    lvltyp2.push(l2);
                    press.push(p);
                    gph.push(g);
                    temp.push(t);
                    rh.push(r);
                    dpdp.push(d);
                    wdir.push(wd);
                    wspd.push(ws);
                    etime.push(et);
                } else {
                    let p = clean_igra(slice_bytes_trimmed(line, 0, 7).parse().ok(), 1.0, true);
                    let rg = clean_igra(slice_bytes_trimmed(line, 8, 15).parse().ok(), 1.0, true);
                    let cg = clean_igra(slice_bytes_trimmed(line, 16, 23).parse().ok(), 1.0, true);
                    let tk = clean_igra(slice_bytes_trimmed(line, 24, 31).parse().ok(), 10.0, true);
                    let tc = if tk.is_finite() {
                        tk - 273.15
                    } else {
                        f64::NAN
                    };
                    let u =
                        clean_igra(slice_bytes_trimmed(line, 112, 119).parse().ok(), 10.0, true);
                    let v =
                        clean_igra(slice_bytes_trimmed(line, 128, 135).parse().ok(), 10.0, true);

                    press.push(p);
                    gph.push(rg);
                    calcgph.push(cg);
                    temp.push(tc);
                    uwnd.push(u);
                    vwnd.push(v);
                }
                if let Some(last) = row_size.last_mut() {
                    *last += 1;
                }
            }
        }

        if !saw_any_valid_header && !tolerate_input {
            return Err(CoreError::malformed(
                path,
                "IGRA2 file contained no valid sounding launch headers",
            ));
        }
        if !has_filter && press.len() == before_obs && !tolerate_input {
            return Err(CoreError::malformed(
                path,
                "IGRA2 file contained zero valid sounding levels",
            ));
        }
    }

    if press.is_empty() {
        return Err(CoreError::malformed(
            files[0].clone(),
            "no matching IGRA2 sounding levels parsed",
        ));
    }

    let mut vars = HashMap::new();
    vars.insert("press".into(), press);
    vars.insert("gph".into(), gph);
    vars.insert("temp".into(), temp);
    if !derived {
        vars.insert("lvltyp1".into(), lvltyp1);
        vars.insert("lvltyp2".into(), lvltyp2);
        vars.insert("rh".into(), rh);
        vars.insert("dpdp".into(), dpdp);
        vars.insert("wdir".into(), wdir);
        vars.insert("wspd".into(), wspd);
        vars.insert("etime".into(), etime);
    } else {
        vars.insert("calcgph".into(), calcgph);
        vars.insert("uwnd".into(), uwnd);
        vars.insert("vwnd".into(), vwnd);
    }

    Ok(Igra2ProfileDataset {
        site_ids,
        site_lat,
        site_lon,
        profile_ids,
        reltimes,
        launch_times_ns,
        station_index,
        row_size,
        pw: pw_vec,
        cape: cape_vec,
        cin: cin_vec,
        vars,
        skipped,
    })
}
