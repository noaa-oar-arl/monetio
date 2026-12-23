use rayon::prelude::*;
use std::collections::HashMap;

use crate::error::{CoreError, CoreResult};

#[derive(Debug, Clone)]
pub struct OrthogonalTimeSeries {
    pub times_ns: Vec<i64>,
    pub site_ids: Vec<String>,
    pub latitude: Option<Vec<f64>>,
    pub longitude: Option<Vec<f64>>,
    pub elevation: Option<Vec<f64>>,
    pub vars: HashMap<String, Vec<f64>>,
}

#[derive(Debug, Clone)]
pub struct RaggedDsg {
    pub instance_ids: Vec<String>,
    pub row_size: Option<Vec<i32>>,
    pub instance_index: Option<Vec<i32>>,
    pub times_ns: Vec<i64>,
    pub coords_on_instance: bool,
    pub latitude: Option<Vec<f64>>,
    pub longitude: Option<Vec<f64>>,
    pub elevation: Option<Vec<f64>>,
    pub vars: HashMap<String, Vec<f64>>,
}

fn reduce_by_site(vals: Option<&[f64]>, s_indices: &[usize], n_s: usize) -> Option<Vec<f64>> {
    let slice = vals?;
    let n = s_indices.len();
    if slice.len() != n {
        return None;
    }
    let mut sums = vec![0.0_f64; n_s];
    let mut counts = vec![0_u64; n_s];
    for i in 0..n {
        let v = slice[i];
        if v.is_finite() {
            let si = s_indices[i];
            sums[si] += v;
            counts[si] += 1;
        }
    }
    Some(
        sums.into_iter()
            .zip(counts)
            .map(|(s, c)| if c > 0 { s / (c as f64) } else { f64::NAN })
            .collect(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn scatter_orthogonal_indexed(
    times_ns: &[i64],
    site_codes: &[u32],
    unique_sites: Vec<String>,
    latitudes: Option<&[f64]>,
    longitudes: Option<&[f64]>,
    elevations: Option<&[f64]>,
    wide_vars: &[(&str, &[f64])],
    long_var_codes: Option<&[u32]>,
    unique_vars: Option<&[String]>,
    long_values: Option<&[f64]>,
) -> CoreResult<OrthogonalTimeSeries> {
    let n = times_ns.len();
    if site_codes.len() != n {
        return Err(CoreError::InvalidArgument(format!(
            "times_ns length ({n}) != site_codes length ({})",
            site_codes.len()
        )));
    }
    let n_s = unique_sites.len();

    let mut unique_times: Vec<i64> = times_ns.to_vec();
    unique_times.sort_unstable();
    unique_times.dedup();
    let n_t = unique_times.len();

    // Sort unique_sites lexicographically so output site axis order is canonical
    let mut site_perm: Vec<usize> = (0..n_s).collect();
    site_perm.sort_by(|&a, &b| unique_sites[a].cmp(&unique_sites[b]));
    let mut old_to_sorted = vec![0usize; n_s];
    let mut sorted_sites = Vec::with_capacity(n_s);
    for (new_idx, &old_idx) in site_perm.iter().enumerate() {
        old_to_sorted[old_idx] = new_idx;
        sorted_sites.push(unique_sites[old_idx].clone());
    }

    let mut t_indices = Vec::with_capacity(n);
    let mut s_indices = Vec::with_capacity(n);
    for i in 0..n {
        let raw_si = site_codes[i] as usize;
        if raw_si >= n_s {
            return Err(CoreError::InvalidArgument(format!(
                "site_code {raw_si} >= unique_sites length {n_s}"
            )));
        }
        let ti = unique_times
            .binary_search(&times_ns[i])
            .expect("unique_times contains every element of times_ns");
        t_indices.push(ti);
        s_indices.push(old_to_sorted[raw_si]);
    }

    let lat_out = reduce_by_site(latitudes, &s_indices, n_s);
    let lon_out = reduce_by_site(longitudes, &s_indices, n_s);
    let elev_out = reduce_by_site(elevations, &s_indices, n_s);

    let mut vars: HashMap<String, Vec<f64>> = wide_vars
        .par_iter()
        .map(|&(name, vals)| {
            let mut grid = vec![f64::NAN; n_t * n_s];
            for i in 0..n.min(vals.len()) {
                let cell = t_indices[i] * n_s + s_indices[i];
                if vals[i].is_finite() || grid[cell].is_nan() {
                    grid[cell] = vals[i];
                }
            }
            (name.to_string(), grid)
        })
        .collect();

    if let (Some(vcodes), Some(uvars), Some(vvals)) = (long_var_codes, unique_vars, long_values) {
        if vcodes.len() != n || vvals.len() != n {
            return Err(CoreError::InvalidArgument(
                "long_var_codes and long_values must match times_ns length".into(),
            ));
        }
        let n_v = uvars.len();
        let mut grids: Vec<Vec<f64>> = (0..n_v).map(|_| vec![f64::NAN; n_t * n_s]).collect();
        for i in 0..n {
            let vi = vcodes[i] as usize;
            if vi >= n_v {
                return Err(CoreError::InvalidArgument(format!(
                    "var_code {vi} >= unique_vars length {n_v}"
                )));
            }
            let cell = t_indices[i] * n_s + s_indices[i];
            let val = vvals[i];
            if val.is_finite() || grids[vi][cell].is_nan() {
                grids[vi][cell] = val;
            }
        }
        for (vname, grid) in uvars.iter().zip(grids) {
            vars.insert(vname.clone(), grid);
        }
    }

    Ok(OrthogonalTimeSeries {
        times_ns: unique_times,
        site_ids: sorted_sites,
        latitude: lat_out,
        longitude: lon_out,
        elevation: elev_out,
        vars,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn scatter_orthogonal_timeseries(
    times_ns: &[i64],
    site_ids: &[String],
    latitudes: Option<&[f64]>,
    longitudes: Option<&[f64]>,
    elevations: Option<&[f64]>,
    wide_vars: &[(String, Vec<f64>)],
    long_var_names: Option<&[String]>,
    long_values: Option<&[f64]>,
) -> CoreResult<OrthogonalTimeSeries> {
    let n = times_ns.len();
    if site_ids.len() != n {
        return Err(CoreError::InvalidArgument(format!(
            "times_ns length ({n}) != site_ids length ({})",
            site_ids.len()
        )));
    }

    let mut unique_sites: Vec<String> = site_ids.to_vec();
    unique_sites.sort_unstable();
    unique_sites.dedup();
    let site_lookup: HashMap<&str, u32> = unique_sites
        .iter()
        .enumerate()
        .map(|(i, s)| (s.as_str(), i as u32))
        .collect();
    let site_codes: Vec<u32> = site_ids.iter().map(|s| site_lookup[s.as_str()]).collect();

    let wide_refs: Vec<(&str, &[f64])> = wide_vars
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_slice()))
        .collect();

    if let (Some(vnames), Some(vvals)) = (long_var_names, long_values) {
        if vnames.len() != n {
            return Err(CoreError::InvalidArgument(
                "long_var_names must match times_ns length".into(),
            ));
        }
        let mut uvars: Vec<String> = vnames.to_vec();
        uvars.sort_unstable();
        uvars.dedup();
        let v_lookup: HashMap<&str, u32> = uvars
            .iter()
            .enumerate()
            .map(|(i, s)| (s.as_str(), i as u32))
            .collect();
        let vcodes: Vec<u32> = vnames.iter().map(|s| v_lookup[s.as_str()]).collect();
        scatter_orthogonal_indexed(
            times_ns,
            &site_codes,
            unique_sites,
            latitudes,
            longitudes,
            elevations,
            &wide_refs,
            Some(&vcodes),
            Some(&uvars),
            Some(vvals),
        )
    } else {
        scatter_orthogonal_indexed(
            times_ns,
            &site_codes,
            unique_sites,
            latitudes,
            longitudes,
            elevations,
            &wide_refs,
            None,
            None,
            None,
        )
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_ragged_dsg(
    instance_ids_per_row: &[String],
    times_ns: &[i64],
    latitudes: Option<&[f64]>,
    longitudes: Option<&[f64]>,
    elevations: Option<&[f64]>,
    vars: &[(&str, &[f64])],
    contiguous: bool,
    coords_on_instance: bool,
) -> CoreResult<RaggedDsg> {
    let n = times_ns.len();
    if instance_ids_per_row.len() != n {
        return Err(CoreError::InvalidArgument(
            "instance_ids_per_row and times_ns must have identical length".into(),
        ));
    }

    let mut unique_instances: Vec<String> = instance_ids_per_row.to_vec();
    unique_instances.sort_unstable();
    unique_instances.dedup();
    let n_inst = unique_instances.len();

    let inst_lookup: HashMap<&str, usize> = unique_instances
        .iter()
        .enumerate()
        .map(|(i, s)| (s.as_str(), i))
        .collect();
    let inst_indices: Vec<usize> = instance_ids_per_row
        .iter()
        .map(|s| inst_lookup[s.as_str()])
        .collect();

    if !contiguous {
        let inst_idx: Vec<i32> = inst_indices.iter().map(|&i| i as i32).collect();
        let var_map: HashMap<String, Vec<f64>> = vars
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_vec()))
            .collect();
        let (lat_out, lon_out, elev_out) = if coords_on_instance {
            (
                reduce_by_site(latitudes, &inst_indices, n_inst),
                reduce_by_site(longitudes, &inst_indices, n_inst),
                reduce_by_site(elevations, &inst_indices, n_inst),
            )
        } else {
            (
                latitudes.map(|s| s.to_vec()),
                longitudes.map(|s| s.to_vec()),
                elevations.map(|s| s.to_vec()),
            )
        };
        return Ok(RaggedDsg {
            instance_ids: unique_instances,
            row_size: None,
            instance_index: Some(inst_idx),
            times_ns: times_ns.to_vec(),
            coords_on_instance,
            latitude: lat_out,
            longitude: lon_out,
            elevation: elev_out,
            vars: var_map,
        });
    }

    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by_key(|&i| (inst_indices[i], times_ns[i]));

    let mut row_size = vec![0_i32; n_inst];
    let mut out_times = Vec::with_capacity(n);
    for &idx in &order {
        row_size[inst_indices[idx]] += 1;
        out_times.push(times_ns[idx]);
    }

    let permute = |src: Option<&[f64]>| -> Option<Vec<f64>> {
        let s = src?;
        if s.len() != n {
            return None;
        }
        Some(order.iter().map(|&idx| s[idx]).collect())
    };

    let (lat_out, lon_out, elev_out) = if coords_on_instance {
        (
            reduce_by_site(latitudes, &inst_indices, n_inst),
            reduce_by_site(longitudes, &inst_indices, n_inst),
            reduce_by_site(elevations, &inst_indices, n_inst),
        )
    } else {
        (permute(latitudes), permute(longitudes), permute(elevations))
    };

    let out_vars: HashMap<String, Vec<f64>> = vars
        .par_iter()
        .map(|&(name, v)| {
            let permuted: Vec<f64> = order.iter().map(|&idx| v[idx]).collect();
            (name.to_string(), permuted)
        })
        .collect();

    Ok(RaggedDsg {
        instance_ids: unique_instances,
        row_size: Some(row_size),
        instance_index: None,
        times_ns: out_times,
        coords_on_instance,
        latitude: lat_out,
        longitude: lon_out,
        elevation: elev_out,
        vars: out_vars,
    })
}

/// Coalesce long-format observations `(site_code, time_ns, var_code, value)` onto unique
/// `(site_code, time_ns)` slots and emit a CF-1.12 Ragged `timeSeries` (`coords_on_instance = true`).
#[allow(clippy::too_many_arguments)]
pub fn build_ragged_from_long_indexed(
    times_ns: &[i64],
    site_codes: &[u32],
    unique_sites: &[String],
    latitudes: Option<&[f64]>,
    longitudes: Option<&[f64]>,
    elevations: Option<&[f64]>,
    var_codes: &[u32],
    unique_vars: &[String],
    values: &[f64],
    contiguous: bool,
) -> CoreResult<RaggedDsg> {
    let n = times_ns.len();
    if site_codes.len() != n || var_codes.len() != n || values.len() != n {
        return Err(CoreError::InvalidArgument(
            "times_ns, site_codes, var_codes, and values must share identical length".into(),
        ));
    }
    let n_s = unique_sites.len();
    let n_v = unique_vars.len();

    let mut key_map: indexmap::IndexMap<(u32, i64), usize> = indexmap::IndexMap::new();
    let mut c_sites: Vec<String> = Vec::new();
    let mut c_times: Vec<i64> = Vec::new();
    let mut c_lats: Vec<f64> = Vec::new();
    let mut c_lons: Vec<f64> = Vec::new();
    let mut c_elevs: Vec<f64> = Vec::new();
    let has_lat = latitudes.is_some_and(|s| s.len() == n);
    let has_lon = longitudes.is_some_and(|s| s.len() == n);
    let has_elev = elevations.is_some_and(|s| s.len() == n);

    let mut row_slots = Vec::with_capacity(n);
    for i in 0..n {
        let sc = site_codes[i];
        if (sc as usize) >= n_s {
            return Err(CoreError::InvalidArgument(format!(
                "site_code {sc} >= unique_sites length {n_s}"
            )));
        }
        let vc = var_codes[i] as usize;
        if vc >= n_v {
            return Err(CoreError::InvalidArgument(format!(
                "var_code {vc} >= unique_vars length {n_v}"
            )));
        }
        let key = (sc, times_ns[i]);
        let slot = if let Some(&idx) = key_map.get(&key) {
            idx
        } else {
            let idx = c_times.len();
            key_map.insert(key, idx);
            c_sites.push(unique_sites[sc as usize].clone());
            c_times.push(times_ns[i]);
            if has_lat {
                c_lats.push(latitudes.unwrap()[i]);
            }
            if has_lon {
                c_lons.push(longitudes.unwrap()[i]);
            }
            if has_elev {
                c_elevs.push(elevations.unwrap()[i]);
            }
            idx
        };
        row_slots.push(slot);
    }

    let n_unique = c_times.len();
    let mut grids: Vec<Vec<f64>> = (0..n_v).map(|_| vec![f64::NAN; n_unique]).collect();
    for i in 0..n {
        let slot = row_slots[i];
        let vc = var_codes[i] as usize;
        let val = values[i];
        if val.is_finite() || grids[vc][slot].is_nan() {
            grids[vc][slot] = val;
        }
    }

    let refs: Vec<(&str, &[f64])> = unique_vars
        .iter()
        .zip(grids.iter())
        .map(|(vname, col)| (vname.as_str(), col.as_slice()))
        .collect();

    build_ragged_dsg(
        &c_sites,
        &c_times,
        if has_lat {
            Some(c_lats.as_slice())
        } else {
            None
        },
        if has_lon {
            Some(c_lons.as_slice())
        } else {
            None
        },
        if has_elev {
            Some(c_elevs.as_slice())
        } else {
            None
        },
        &refs,
        contiguous,
        true,
    )
}

/// String-keyed convenience wrapper around `build_ragged_from_long_indexed`.
#[allow(clippy::too_many_arguments)]
pub fn build_ragged_from_long(
    times_ns: &[i64],
    site_ids: &[String],
    latitudes: Option<&[f64]>,
    longitudes: Option<&[f64]>,
    elevations: Option<&[f64]>,
    var_names: &[String],
    values: &[f64],
    contiguous: bool,
) -> CoreResult<RaggedDsg> {
    let mut unique_sites: Vec<String> = site_ids.to_vec();
    unique_sites.sort_unstable();
    unique_sites.dedup();
    let s_map: HashMap<&str, u32> = unique_sites
        .iter()
        .enumerate()
        .map(|(i, s)| (s.as_str(), i as u32))
        .collect();
    let site_codes: Vec<u32> = site_ids.iter().map(|s| s_map[s.as_str()]).collect();

    let mut unique_vars: Vec<String> = var_names.to_vec();
    unique_vars.sort_unstable();
    unique_vars.dedup();
    let v_map: HashMap<&str, u32> = unique_vars
        .iter()
        .enumerate()
        .map(|(i, v)| (v.as_str(), i as u32))
        .collect();
    let var_codes: Vec<u32> = var_names.iter().map(|v| v_map[v.as_str()]).collect();

    build_ragged_from_long_indexed(
        times_ns,
        &site_codes,
        &unique_sites,
        latitudes,
        longitudes,
        elevations,
        &var_codes,
        &unique_vars,
        values,
        contiguous,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_orthogonal_and_ragged_coords_on_instance() {
        let times = vec![100, 100, 200, 200];
        let sites = vec!["B".into(), "A".into(), "A".into(), "B".into()];
        let lats = vec![39.0, 38.0, 38.0, 39.0];
        let lons = vec![-77.0, -76.0, -76.0, -77.0];
        let vnames = vec![
            "OZONE".into(),
            "OZONE".into(),
            "PM2.5".into(),
            "OZONE".into(),
        ];
        let vals = vec![42.0, 35.0, 12.5, 45.0];

        let res = scatter_orthogonal_timeseries(
            &times,
            &sites,
            Some(&lats),
            Some(&lons),
            None,
            &[],
            Some(&vnames),
            Some(&vals),
        )
        .unwrap();
        assert_eq!(res.site_ids, vec!["A", "B"]);
        assert_eq!(res.latitude.unwrap(), vec![38.0, 39.0]);

        let rag = build_ragged_dsg(
            &sites,
            &times,
            Some(&lats),
            Some(&lons),
            None,
            &[("obs", &vals)],
            true,
            true,
        )
        .unwrap();
        assert!(rag.coords_on_instance);
        assert_eq!(rag.latitude.unwrap(), vec![38.0, 39.0]);
    }
}
