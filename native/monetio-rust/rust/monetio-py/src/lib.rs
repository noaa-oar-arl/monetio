mod input;

use std::borrow::Cow;
use std::collections::HashMap;

use monetio_core::ascii::{
    aeronet, epa_openaq, ghcnh, hytraj, igra2, ish, nasa_ames, networks, pams, pandora, skynet,
    surfrad,
};
use monetio_core::binary::{cdump, pardump};
use monetio_core::dsg::{
    build_ragged_dsg, build_ragged_from_long_indexed, scatter_orthogonal_indexed,
    scatter_orthogonal_timeseries, OrthogonalTimeSeries, RaggedDsg,
};
use monetio_core::error::{CoreError, SkippedInput};
use monetio_core::numeric::tspack;
use numpy::ndarray::{Array2, Array4};
use numpy::{
    Element, IntoPyArray, PyArray2, PyReadonlyArray1, PyReadonlyArray2, PyUntypedArrayMethods,
};
use pyo3::exceptions::{PyFileNotFoundError, PyIOError, PyPermissionError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

pyo3::create_exception!(monetio_rust._core, MalformedInputError, PyValueError);

fn to_py_err(err: CoreError) -> PyErr {
    match err {
        CoreError::MalformedInput { path, message } => {
            MalformedInputError::new_err(format!("{path}: {message}"))
        }
        CoreError::Io { path, source } => {
            if let Some(error) = source.get_ref().and_then(|err| err.downcast_ref::<PyErr>()) {
                return Python::attach(|py| error.clone_ref(py));
            }
            let message = format!("{path}: {source}");
            match source.kind() {
                std::io::ErrorKind::NotFound => PyFileNotFoundError::new_err(message),
                std::io::ErrorKind::PermissionDenied => PyPermissionError::new_err(message),
                _ => PyIOError::new_err(message),
            }
        }
        CoreError::InvalidArgument(msg) => PyValueError::new_err(msg),
    }
}

#[inline]
fn check_element_aligned_strides<T>(strides: &[isize]) -> PyResult<()> {
    let item_sz = std::mem::size_of::<T>() as isize;
    if item_sz > 0 && !strides.iter().all(|&s| s % item_sz == 0) {
        return Err(PyValueError::new_err(
            "NumPy array byte stride is not a multiple of element size; pass np.ascontiguousarray(...)",
        ));
    }
    Ok(())
}

#[inline]
fn borrow_1d<'a, T: Element + Copy>(arr: &'a PyReadonlyArray1<'a, T>) -> PyResult<Cow<'a, [T]>> {
    if !arr.is_aligned() {
        return Err(PyValueError::new_err("NumPy input must be aligned"));
    }
    if arr.is_c_contiguous() {
        if let Ok(slice) = arr.as_slice() {
            return Ok(Cow::Borrowed(slice));
        }
    }
    check_element_aligned_strides::<T>(arr.strides())?;
    Ok(Cow::Owned(arr.as_array().iter().copied().collect()))
}

#[inline]
fn borrow_2d<'a, T: Element + Copy>(arr: &'a PyReadonlyArray2<'a, T>) -> PyResult<Cow<'a, [T]>> {
    if !arr.is_aligned() {
        return Err(PyValueError::new_err("NumPy input must be aligned"));
    }
    if arr.is_c_contiguous() {
        if let Ok(slice) = arr.as_slice() {
            return Ok(Cow::Borrowed(slice));
        }
    }
    check_element_aligned_strides::<T>(arr.strides())?;
    Ok(Cow::Owned(arr.as_array().iter().copied().collect()))
}

fn attach_skipped<'py>(
    py: Python<'py>,
    dict: &Bound<'py, PyDict>,
    skipped: Vec<SkippedInput>,
) -> PyResult<()> {
    if !skipped.is_empty() {
        let list = PyList::empty(py);
        for s in skipped {
            list.append((s.path, s.reason))?;
        }
        dict.set_item("skipped", list)?;
    }
    Ok(())
}

fn orthogonal_to_pydict<'py>(
    py: Python<'py>,
    res: OrthogonalTimeSeries,
) -> PyResult<Bound<'py, PyDict>> {
    let n_t = res.times_ns.len();
    let n_s = res.site_ids.len();
    let dict = PyDict::new(py);
    dict.set_item("times_ns", res.times_ns.into_pyarray(py))?;
    dict.set_item("site_ids", res.site_ids)?;
    if let Some(lat) = res.latitude {
        dict.set_item("latitude", lat.into_pyarray(py))?;
    }
    if let Some(lon) = res.longitude {
        dict.set_item("longitude", lon.into_pyarray(py))?;
    }
    if let Some(elev) = res.elevation {
        dict.set_item("elevation", elev.into_pyarray(py))?;
    }
    let vars_dict = PyDict::new(py);
    for (name, flat) in res.vars {
        let arr2 = Array2::from_shape_vec((n_t, n_s), flat)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        vars_dict.set_item(name, arr2.into_pyarray(py))?;
    }
    dict.set_item("vars", vars_dict)?;
    Ok(dict)
}

fn ragged_to_pydict<'py>(py: Python<'py>, res: RaggedDsg) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("instance_ids", res.instance_ids)?;
    dict.set_item("coords_on_instance", res.coords_on_instance)?;
    if let Some(rs) = res.row_size {
        dict.set_item("row_size", rs.into_pyarray(py))?;
    }
    if let Some(idx) = res.instance_index {
        dict.set_item("instance_index", idx.into_pyarray(py))?;
    }
    dict.set_item("times_ns", res.times_ns.into_pyarray(py))?;
    if let Some(lat) = res.latitude {
        dict.set_item("latitude", lat.into_pyarray(py))?;
    }
    if let Some(lon) = res.longitude {
        dict.set_item("longitude", lon.into_pyarray(py))?;
    }
    if let Some(elev) = res.elevation {
        dict.set_item("elevation", elev.into_pyarray(py))?;
    }
    let vars_dict = PyDict::new(py);
    for (name, vals) in res.vars {
        vars_dict.set_item(name, vals.into_pyarray(py))?;
    }
    dict.set_item("vars", vars_dict)?;
    Ok(dict)
}

/// Factorized scatter borrows NumPy inputs while holding the GIL.
#[pyfunction]
#[pyo3(signature = (times_ns, site_codes, unique_sites, latitudes=None, longitudes=None, elevations=None, wide_vars=None, long_var_codes=None, unique_vars=None, long_values=None))]
#[allow(clippy::too_many_arguments)]
fn build_cf_timeseries_indexed<'py>(
    py: Python<'py>,
    times_ns: PyReadonlyArray1<'py, i64>,
    site_codes: PyReadonlyArray1<'py, u32>,
    unique_sites: Vec<String>,
    latitudes: Option<PyReadonlyArray1<'py, f64>>,
    longitudes: Option<PyReadonlyArray1<'py, f64>>,
    elevations: Option<PyReadonlyArray1<'py, f64>>,
    wide_vars: Option<HashMap<String, PyReadonlyArray1<'py, f64>>>,
    long_var_codes: Option<PyReadonlyArray1<'py, u32>>,
    unique_vars: Option<Vec<String>>,
    long_values: Option<PyReadonlyArray1<'py, f64>>,
) -> PyResult<Bound<'py, PyDict>> {
    let t_slice = borrow_1d(&times_ns)?;
    let sc_slice = borrow_1d(&site_codes)?;
    let lat_slice = latitudes.as_ref().map(borrow_1d).transpose()?;
    let lon_slice = longitudes.as_ref().map(borrow_1d).transpose()?;
    let elev_slice = elevations.as_ref().map(borrow_1d).transpose()?;

    let wide_map = wide_vars.unwrap_or_default();
    let wide_borrowed: Vec<(String, Cow<'_, [f64]>)> = wide_map
        .iter()
        .map(|(k, a)| Ok((k.clone(), borrow_1d(a)?)))
        .collect::<PyResult<_>>()?;
    let lvc_slice = long_var_codes.as_ref().map(borrow_1d).transpose()?;
    let lv_slice = long_values.as_ref().map(borrow_1d).transpose()?;

    let wide_refs: Vec<(&str, &[f64])> = wide_borrowed
        .iter()
        .map(|(k, c)| (k.as_str(), c.as_ref()))
        .collect();
    let res = scatter_orthogonal_indexed(
        &t_slice,
        &sc_slice,
        unique_sites,
        lat_slice.as_deref(),
        lon_slice.as_deref(),
        elev_slice.as_deref(),
        &wide_refs,
        lvc_slice.as_deref(),
        unique_vars.as_deref(),
        lv_slice.as_deref(),
    )
    .map_err(to_py_err)?;

    orthogonal_to_pydict(py, res)
}

#[pyfunction]
#[pyo3(signature = (times_ns, site_ids, latitudes=None, longitudes=None, elevations=None, wide_vars=None, long_var_names=None, long_values=None))]
#[allow(clippy::too_many_arguments)]
fn build_cf_timeseries_orthogonal<'py>(
    py: Python<'py>,
    times_ns: PyReadonlyArray1<'py, i64>,
    site_ids: Vec<String>,
    latitudes: Option<PyReadonlyArray1<'py, f64>>,
    longitudes: Option<PyReadonlyArray1<'py, f64>>,
    elevations: Option<PyReadonlyArray1<'py, f64>>,
    wide_vars: Option<HashMap<String, PyReadonlyArray1<'py, f64>>>,
    long_var_names: Option<Vec<String>>,
    long_values: Option<PyReadonlyArray1<'py, f64>>,
) -> PyResult<Bound<'py, PyDict>> {
    let t_slice = borrow_1d(&times_ns)?;
    let lat_slice = latitudes.as_ref().map(borrow_1d).transpose()?;
    let lon_slice = longitudes.as_ref().map(borrow_1d).transpose()?;
    let elev_slice = elevations.as_ref().map(borrow_1d).transpose()?;
    let wide_vec: Vec<(String, Vec<f64>)> = wide_vars
        .unwrap_or_default()
        .into_iter()
        .map(|(k, a)| Ok((k, borrow_1d(&a)?.into_owned())))
        .collect::<PyResult<_>>()?;
    let lv_slice = long_values.as_ref().map(borrow_1d).transpose()?;

    let res = scatter_orthogonal_timeseries(
        &t_slice,
        &site_ids,
        lat_slice.as_deref(),
        lon_slice.as_deref(),
        elev_slice.as_deref(),
        &wide_vec,
        long_var_names.as_deref(),
        lv_slice.as_deref(),
    )
    .map_err(to_py_err)?;

    orthogonal_to_pydict(py, res)
}

#[pyfunction]
#[pyo3(signature = (instance_ids, times_ns, vars, latitudes=None, longitudes=None, elevations=None, contiguous=true, coords_on_instance=false))]
#[allow(clippy::too_many_arguments)]
fn build_cf_ragged<'py>(
    py: Python<'py>,
    instance_ids: Vec<String>,
    times_ns: PyReadonlyArray1<'py, i64>,
    vars: HashMap<String, PyReadonlyArray1<'py, f64>>,
    latitudes: Option<PyReadonlyArray1<'py, f64>>,
    longitudes: Option<PyReadonlyArray1<'py, f64>>,
    elevations: Option<PyReadonlyArray1<'py, f64>>,
    contiguous: bool,
    coords_on_instance: bool,
) -> PyResult<Bound<'py, PyDict>> {
    let t_slice = borrow_1d(&times_ns)?;
    let lat_slice = latitudes.as_ref().map(borrow_1d).transpose()?;
    let lon_slice = longitudes.as_ref().map(borrow_1d).transpose()?;
    let elev_slice = elevations.as_ref().map(borrow_1d).transpose()?;
    let var_borrowed: Vec<(String, Cow<'_, [f64]>)> = vars
        .iter()
        .map(|(k, a)| Ok((k.clone(), borrow_1d(a)?)))
        .collect::<PyResult<_>>()?;

    let var_refs: Vec<(&str, &[f64])> = var_borrowed
        .iter()
        .map(|(k, c)| (k.as_str(), c.as_ref()))
        .collect();
    let res = build_ragged_dsg(
        &instance_ids,
        &t_slice,
        lat_slice.as_deref(),
        lon_slice.as_deref(),
        elev_slice.as_deref(),
        &var_refs,
        contiguous,
        coords_on_instance,
    )
    .map_err(to_py_err)?;

    ragged_to_pydict(py, res)
}

#[pyfunction]
#[pyo3(signature = (times_ns, site_codes, unique_sites, var_codes, unique_vars, values, latitudes=None, longitudes=None, elevations=None, contiguous=true))]
#[allow(clippy::too_many_arguments)]
fn build_cf_ragged_indexed<'py>(
    py: Python<'py>,
    times_ns: PyReadonlyArray1<'py, i64>,
    site_codes: PyReadonlyArray1<'py, u32>,
    unique_sites: Vec<String>,
    var_codes: PyReadonlyArray1<'py, u32>,
    unique_vars: Vec<String>,
    values: PyReadonlyArray1<'py, f64>,
    latitudes: Option<PyReadonlyArray1<'py, f64>>,
    longitudes: Option<PyReadonlyArray1<'py, f64>>,
    elevations: Option<PyReadonlyArray1<'py, f64>>,
    contiguous: bool,
) -> PyResult<Bound<'py, PyDict>> {
    let t_slice = borrow_1d(&times_ns)?;
    let sc_slice = borrow_1d(&site_codes)?;
    let vc_slice = borrow_1d(&var_codes)?;
    let val_slice = borrow_1d(&values)?;
    let lat_slice = latitudes.as_ref().map(borrow_1d).transpose()?;
    let lon_slice = longitudes.as_ref().map(borrow_1d).transpose()?;
    let elev_slice = elevations.as_ref().map(borrow_1d).transpose()?;

    let res = build_ragged_from_long_indexed(
        &t_slice,
        &sc_slice,
        &unique_sites,
        lat_slice.as_deref(),
        lon_slice.as_deref(),
        elev_slice.as_deref(),
        &vc_slice,
        &unique_vars,
        &val_slice,
        contiguous,
    )
    .map_err(to_py_err)?;

    ragged_to_pydict(py, res)
}

#[pyfunction]
#[pyo3(signature = (path, drange_ns=None, century=None, sample_time_stamp="start", opener=None))]
fn scan_cdump_index<'py>(
    py: Python<'py>,
    path: String,
    drange_ns: Option<(i64, i64)>,
    century: Option<i32>,
    sample_time_stamp: &str,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let idx = py
        .detach(|| {
            cdump::scan_cdump_index(&path, drange_ns, century, sample_time_stamp, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;

    let dict = PyDict::new(py);
    dict.set_item("path", idx.path)?;
    dict.set_item("model_id", idx.model_id)?;
    dict.set_item("nlat", idx.nlat)?;
    dict.set_item("nlon", idx.nlon)?;
    dict.set_item("dlat", idx.dlat)?;
    dict.set_item("dlon", idx.dlon)?;
    dict.set_item("llcrnr_lat", idx.llcrnr_lat)?;
    dict.set_item("llcrnr_lon", idx.llcrnr_lon)?;
    dict.set_item("levels", idx.levels.into_pyarray(py))?;
    dict.set_item("species", idx.species)?;
    dict.set_item("times_ns", idx.times_ns.into_pyarray(py))?;

    let blocks_list = PyList::empty(py);
    for b in idx.blocks {
        blocks_list.append((b.time_idx, b.level_idx, b.species_idx, b.byte_offset, b.ne))?;
    }
    dict.set_item("blocks", blocks_list)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (path, block_tuples, shape, opener=None))]
fn read_cdump_chunk<'py>(
    py: Python<'py>,
    path: String,
    block_tuples: Vec<(usize, usize, u64, u32)>,
    shape: (usize, usize, usize, usize),
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, numpy::PyArray4<f32>>> {
    let flat = py
        .detach(|| {
            cdump::read_cdump_chunk(&path, &block_tuples, shape, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let arr4 =
        Array4::from_shape_vec(shape, flat).map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok(arr4.into_pyarray(py))
}

#[pyfunction]
#[pyo3(signature = (path, drange_ns=None, century=None, sample_time_stamp="start", opener=None))]
fn read_cdump_eager<'py>(
    py: Python<'py>,
    path: String,
    drange_ns: Option<(i64, i64)>,
    century: Option<i32>,
    sample_time_stamp: &str,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let eager = py
        .detach(|| {
            cdump::read_cdump_eager(&path, drange_ns, century, sample_time_stamp, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;

    let nt = eager.index.times_ns.len();
    let nz = eager.index.levels.len();
    let ny = eager.index.nlat;
    let nx = eager.index.nlon;

    let dict = PyDict::new(py);
    dict.set_item("model_id", eager.index.model_id)?;
    dict.set_item("nlat", ny)?;
    dict.set_item("nlon", nx)?;
    dict.set_item("dlat", eager.index.dlat)?;
    dict.set_item("dlon", eager.index.dlon)?;
    dict.set_item("llcrnr_lat", eager.index.llcrnr_lat)?;
    dict.set_item("llcrnr_lon", eager.index.llcrnr_lon)?;
    dict.set_item("levels", eager.index.levels.into_pyarray(py))?;
    dict.set_item("times_ns", eager.index.times_ns.into_pyarray(py))?;

    let vars_dict = PyDict::new(py);
    for (sp, flat) in eager.arrays {
        let arr4 = Array4::from_shape_vec((nt, nz, ny, nx), flat)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        vars_dict.set_item(sp, arr4.into_pyarray(py))?;
    }
    dict.set_item("vars", vars_dict)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (path, drange_ns=None, century=2000, sorti_filter=None, opener=None))]
fn scan_pardump_index<'py>(
    py: Python<'py>,
    path: String,
    drange_ns: Option<(i64, i64)>,
    century: i32,
    sorti_filter: Option<Vec<i32>>,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let idx = py
        .detach(|| {
            pardump::scan_pardump_index(
                &path,
                drange_ns,
                century,
                sorti_filter.as_deref(),
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;

    let dict = PyDict::new(py);
    dict.set_item("path", idx.path)?;
    dict.set_item("trajectory_ids", idx.trajectory_ids)?;
    let recs = PyList::empty(py);
    for r in idx.records {
        recs.append((r.time_ns, r.byte_offset, r.parnum, r.active_count))?;
    }
    dict.set_item("records", recs)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (path, records, sorti_filter=None, trajectory_ids=None, opener=None))]
fn read_pardump_records<'py>(
    py: Python<'py>,
    path: String,
    records: Vec<(i64, u64, u32)>,
    sorti_filter: Option<Vec<i32>>,
    trajectory_ids: Option<Vec<i32>>,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let batch = py
        .detach(|| {
            pardump::read_pardump_records(
                &path,
                &records,
                sorti_filter.as_deref(),
                trajectory_ids.as_deref(),
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;

    let dict = PyDict::new(py);
    dict.set_item("times_ns", batch.times_ns.into_pyarray(py))?;
    dict.set_item("sorti", batch.sorti.into_pyarray(py))?;
    dict.set_item("trajectory_index", batch.trajectory_index.into_pyarray(py))?;
    dict.set_item("latitude", batch.latitude.into_pyarray(py))?;
    dict.set_item("longitude", batch.longitude.into_pyarray(py))?;
    dict.set_item("height", batch.height.into_pyarray(py))?;
    dict.set_item("pmass", batch.pmass.into_pyarray(py))?;
    dict.set_item("age", batch.age.into_pyarray(py))?;
    dict.set_item("dist", batch.dist.into_pyarray(py))?;
    dict.set_item("poll", batch.poll.into_pyarray(py))?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (path, opener=None))]
fn read_igra2_station_list<'py>(
    py: Python<'py>,
    path: String,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let tbl = py
        .detach(|| {
            igra2::read_igra2_station_list(&path, &|path| input::open(path, opener.as_ref()))
        })
        .map_err(to_py_err)?;
    let dict = PyDict::new(py);
    dict.set_item("site_ids", tbl.site_ids)?;
    dict.set_item("latitude", tbl.latitude.into_pyarray(py))?;
    dict.set_item("longitude", tbl.longitude.into_pyarray(py))?;
    dict.set_item("elevation", tbl.elevation.into_pyarray(py))?;
    dict.set_item("state", tbl.state)?;
    dict.set_item("name", tbl.name)?;
    dict.set_item("fstyear", tbl.fstyear.into_pyarray(py))?;
    dict.set_item("lstyear", tbl.lstyear.into_pyarray(py))?;
    dict.set_item("nobs", tbl.nobs.into_pyarray(py))?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, derived=false, drange_ns=None, siteids=None, tolerate_input=false, opener=None))]
fn read_igra2<'py>(
    py: Python<'py>,
    files: Vec<String>,
    derived: bool,
    drange_ns: Option<(i64, i64)>,
    siteids: Option<Vec<String>>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let ds = py
        .detach(|| {
            igra2::read_igra2_files(
                &files,
                derived,
                drange_ns,
                siteids.as_deref(),
                tolerate_input,
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;

    let dict = PyDict::new(py);
    dict.set_item("site_ids", ds.site_ids)?;
    dict.set_item("site_lat", ds.site_lat.into_pyarray(py))?;
    dict.set_item("site_lon", ds.site_lon.into_pyarray(py))?;
    dict.set_item("profile_ids", ds.profile_ids)?;
    dict.set_item("reltimes", ds.reltimes)?;
    dict.set_item("launch_times_ns", ds.launch_times_ns.into_pyarray(py))?;
    dict.set_item("station_index", ds.station_index.into_pyarray(py))?;
    dict.set_item("row_size", ds.row_size.into_pyarray(py))?;
    if let Some(pw) = ds.pw {
        dict.set_item("pw", pw.into_pyarray(py))?;
    }
    if let Some(cape) = ds.cape {
        dict.set_item("cape", cape.into_pyarray(py))?;
    }
    if let Some(cin) = ds.cin {
        dict.set_item("cin", cin.into_pyarray(py))?;
    }
    let vars_dict = PyDict::new(py);
    for (k, v) in ds.vars {
        vars_dict.set_item(k, v.into_pyarray(py))?;
    }
    dict.set_item("vars", vars_dict)?;
    attach_skipped(py, &dict, ds.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_ish<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            ish::read_ish_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_ish_lite<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            ish::read_ish_lite_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, allowed_qa_flags=None, drop_qa_rows=false, tolerate_input=false, opener=None))]
fn read_pandora_txt<'py>(
    py: Python<'py>,
    files: Vec<String>,
    allowed_qa_flags: Option<Vec<i32>>,
    drop_qa_rows: bool,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            pandora::read_pandora_txt_files(
                &files,
                allowed_qa_flags.as_deref(),
                drop_qa_rows,
                tolerate_input,
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, parsed.dsg)?;
    dict.set_item("units", parsed.units)?;
    dict.set_item("long_names", parsed.long_names)?;
    attach_skipped(py, &dict, parsed.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, renumber=false, tolerate_input=false, opener=None))]
fn read_hytraj<'py>(
    py: Python<'py>,
    files: Vec<String>,
    renumber: bool,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            hytraj::read_hytraj_files(&files, renumber, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = ragged_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_surfrad<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            surfrad::read_surfrad_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_solrad<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            surfrad::read_solrad_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_pams_json<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            pams::read_pams_json_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, parsed.dsg)?;
    dict.set_item("unit_mapping", parsed.unit_mapping)?;
    attach_skipped(py, &dict, parsed.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_openaq_json<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            pams::read_openaq_json_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, parsed.dsg)?;
    dict.set_item("unit_mapping", parsed.unit_mapping)?;
    attach_skipped(py, &dict, parsed.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, comma_delimited=false, tolerate_input=false, opener=None))]
fn read_nasa_ames<'py>(
    py: Python<'py>,
    files: Vec<String>,
    comma_delimited: bool,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            nasa_ames::read_nasa_ames_1001_files(&files, comma_delimited, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = ragged_to_pydict(py, parsed.dsg)?;
    dict.set_item("global_attrs", parsed.global_attrs)?;
    attach_skipped(py, &dict, parsed.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_skynet<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            skynet::read_skynet_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

fn epa_parsed_to_pydict<'py>(
    py: Python<'py>,
    parsed: epa_openaq::EpaParsed,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = match parsed.dsg {
        epa_openaq::EpaDsg::Orthogonal(o) => {
            let d = orthogonal_to_pydict(py, o)?;
            d.set_item("representation", "orthogonal")?;
            d
        }
        epa_openaq::EpaDsg::Ragged(r) => {
            let d = ragged_to_pydict(py, r)?;
            d.set_item("representation", "ragged")?;
            d
        }
    };
    dict.set_item("unit_mapping", parsed.unit_mapping)?;
    attach_skipped(py, &dict, parsed.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, orthogonal=true, station_coords=None, bad_utcoffset="drop", drange_ns=None, tolerate_input=false, opener=None))]
fn read_airnow<'py>(
    py: Python<'py>,
    files: Vec<String>,
    orthogonal: bool,
    station_coords: Option<HashMap<String, (f64, f64)>>,
    bad_utcoffset: &str,
    drange_ns: Option<(i64, i64)>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (dsg, unit_mapping, skipped) = py
        .detach(|| {
            skynet::read_airnow_files(
                &files,
                orthogonal,
                station_coords.as_ref(),
                bad_utcoffset,
                drange_ns,
                tolerate_input,
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;
    epa_parsed_to_pydict(
        py,
        epa_openaq::EpaParsed {
            dsg,
            unit_mapping,
            skipped,
        },
    )
}

#[pyfunction]
#[pyo3(signature = (files, orthogonal=true, drange_ns=None, siteids=None, tolerate_input=false, opener=None))]
fn read_aqs<'py>(
    py: Python<'py>,
    files: Vec<String>,
    orthogonal: bool,
    drange_ns: Option<(i64, i64)>,
    siteids: Option<Vec<String>>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            epa_openaq::read_aqs_files(
                &files,
                orthogonal,
                drange_ns,
                siteids.as_deref(),
                tolerate_input,
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;
    epa_parsed_to_pydict(py, parsed)
}

#[pyfunction]
#[pyo3(signature = (files, orthogonal=true, drange_ns=None, tolerate_input=false, opener=None))]
fn read_cems<'py>(
    py: Python<'py>,
    files: Vec<String>,
    orthogonal: bool,
    drange_ns: Option<(i64, i64)>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            epa_openaq::read_cems_files(&files, orthogonal, drange_ns, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    epa_parsed_to_pydict(py, parsed)
}

#[pyfunction]
#[pyo3(signature = (files, orthogonal=false, harmonize_units=true, drange_ns=None, tolerate_input=false, opener=None))]
fn read_openaq_aws_csv<'py>(
    py: Python<'py>,
    files: Vec<String>,
    orthogonal: bool,
    harmonize_units: bool,
    drange_ns: Option<(i64, i64)>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            epa_openaq::read_openaq_aws_csv_files(
                &files,
                orthogonal,
                harmonize_units,
                drange_ns,
                tolerate_input,
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;
    epa_parsed_to_pydict(py, parsed)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_crn<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            networks::read_crn_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_ameriflux<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            networks::read_ameriflux_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_ndbc<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            networks::read_ndbc_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, orthogonal=true, tolerate_input=false, opener=None))]
fn read_improve<'py>(
    py: Python<'py>,
    files: Vec<String>,
    orthogonal: bool,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            networks::read_improve_files(&files, orthogonal, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    epa_parsed_to_pydict(py, parsed)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_nadp<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let (res, skipped) = py
        .detach(|| {
            networks::read_nadp_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = orthogonal_to_pydict(py, res)?;
    attach_skipped(py, &dict, skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, tolerate_input=false, opener=None))]
fn read_gml_ozonesonde<'py>(
    py: Python<'py>,
    files: Vec<String>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let ds = py
        .detach(|| {
            networks::read_gml_ozonesonde_files(&files, tolerate_input, &|path| {
                input::open(path, opener.as_ref())
            })
        })
        .map_err(to_py_err)?;
    let dict = PyDict::new(py);
    dict.set_item("site_ids", ds.site_ids)?;
    dict.set_item("site_lat", ds.site_lat.into_pyarray(py))?;
    dict.set_item("site_lon", ds.site_lon.into_pyarray(py))?;
    dict.set_item("profile_ids", ds.profile_ids)?;
    dict.set_item("reltimes", ds.reltimes)?;
    dict.set_item("launch_times_ns", ds.launch_times_ns.into_pyarray(py))?;
    dict.set_item("station_index", ds.station_index.into_pyarray(py))?;
    dict.set_item("row_size", ds.row_size.into_pyarray(py))?;
    let vars_dict = PyDict::new(py);
    for (k, v) in ds.vars {
        vars_dict.set_item(k, v.into_pyarray(py))?;
    }
    dict.set_item("vars", vars_dict)?;
    attach_skipped(py, &dict, ds.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, orthogonal=false, interp_wvs=None, tension=0.0, detect_dust=false, drange_ns=None, bbox=None, siteids=None, tolerate_input=false, opener=None))]
#[allow(clippy::too_many_arguments)]
fn read_aeronet<'py>(
    py: Python<'py>,
    files: Vec<String>,
    orthogonal: bool,
    interp_wvs: Option<Vec<f64>>,
    tension: f64,
    detect_dust: bool,
    drange_ns: Option<(i64, i64)>,
    bbox: Option<(f64, f64, f64, f64)>,
    siteids: Option<Vec<String>>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            aeronet::read_aeronet_files(
                &files,
                orthogonal,
                interp_wvs.as_deref(),
                tension,
                detect_dust,
                drange_ns,
                bbox,
                siteids.as_deref(),
                tolerate_input,
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;

    let dict = match parsed.dsg {
        aeronet::AeronetDsg::Orthogonal(o) => {
            let d = orthogonal_to_pydict(py, o)?;
            d.set_item("representation", "orthogonal")?;
            d
        }
        aeronet::AeronetDsg::Ragged(r) => {
            let d = ragged_to_pydict(py, r)?;
            d.set_item("representation", "ragged")?;
            d
        }
    };
    dict.set_item("info", parsed.info)?;
    attach_skipped(py, &dict, parsed.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (path, siteids=None, bbox=None, countries=None, states=None, opener=None))]
fn read_ghcnh_station_list<'py>(
    py: Python<'py>,
    path: String,
    siteids: Option<Vec<String>>,
    bbox: Option<(f64, f64, f64, f64)>,
    countries: Option<Vec<String>>,
    states: Option<Vec<String>>,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let tbl = py
        .detach(|| {
            ghcnh::read_ghcnh_station_list(
                &path,
                siteids.as_deref(),
                bbox,
                countries.as_deref(),
                states.as_deref(),
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;
    let dict = PyDict::new(py);
    dict.set_item("site_ids", tbl.site_ids)?;
    dict.set_item("latitude", tbl.latitude.into_pyarray(py))?;
    dict.set_item("longitude", tbl.longitude.into_pyarray(py))?;
    dict.set_item("elevation", tbl.elevation.into_pyarray(py))?;
    dict.set_item("state", tbl.state)?;
    dict.set_item("country", tbl.country)?;
    dict.set_item("station_name", tbl.station_name)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (files, variables=None, quality_filter=true, orthogonal=true, drange_ns=None, bbox=None, siteids=None, tolerate_input=false, opener=None))]
#[allow(clippy::too_many_arguments)]
fn read_ghcnh_psv<'py>(
    py: Python<'py>,
    files: Vec<String>,
    variables: Option<Vec<String>>,
    quality_filter: bool,
    orthogonal: bool,
    drange_ns: Option<(i64, i64)>,
    bbox: Option<(f64, f64, f64, f64)>,
    siteids: Option<Vec<String>>,
    tolerate_input: bool,
    opener: Option<Py<PyAny>>,
) -> PyResult<Bound<'py, PyDict>> {
    let parsed = py
        .detach(|| {
            ghcnh::read_ghcnh_psv_files(
                &files,
                variables.as_deref(),
                quality_filter,
                orthogonal,
                drange_ns,
                bbox,
                siteids.as_deref(),
                tolerate_input,
                &|path| input::open(path, opener.as_ref()),
            )
        })
        .map_err(to_py_err)?;

    let dict = match parsed.dsg {
        ghcnh::GhcnhDsg::Orthogonal(o) => {
            let d = orthogonal_to_pydict(py, o)?;
            d.set_item("representation", "orthogonal")?;
            d
        }
        ghcnh::GhcnhDsg::Ragged(r) => {
            let d = ragged_to_pydict(py, r)?;
            d.set_item("representation", "ragged")?;
            d
        }
    };
    attach_skipped(py, &dict, parsed.skipped)?;
    Ok(dict)
}

#[pyfunction]
#[pyo3(signature = (source_wvs, values_2d, target_wvs, tension=0.0))]
fn tspack_interp_2d<'py>(
    py: Python<'py>,
    source_wvs: PyReadonlyArray1<'py, f64>,
    values_2d: PyReadonlyArray2<'py, f64>,
    target_wvs: PyReadonlyArray1<'py, f64>,
    tension: f64,
) -> PyResult<Bound<'py, PyArray2<f64>>> {
    let shape = values_2d.shape();
    let (n_points, n_wvs) = (shape[0], shape[1]);
    let wvs = borrow_1d(&source_wvs)?;
    let vals = borrow_2d(&values_2d)?;
    let tgt = borrow_1d(&target_wvs)?;
    let n_new = tgt.len();

    let flat = tspack::tspack_interp_2d(&wvs, &vals, n_points, n_wvs, &tgt, tension);

    let arr2 = Array2::from_shape_vec((n_points, n_new), flat)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok(arr2.into_pyarray(py))
}

#[pymodule(gil_used = true)]
fn _core(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("MalformedInputError", py.get_type::<MalformedInputError>())?;
    m.add_function(wrap_pyfunction!(build_cf_timeseries_indexed, m)?)?;
    m.add_function(wrap_pyfunction!(build_cf_timeseries_orthogonal, m)?)?;
    m.add_function(wrap_pyfunction!(build_cf_ragged, m)?)?;
    m.add_function(wrap_pyfunction!(build_cf_ragged_indexed, m)?)?;
    m.add_function(wrap_pyfunction!(scan_cdump_index, m)?)?;
    m.add_function(wrap_pyfunction!(read_cdump_chunk, m)?)?;
    m.add_function(wrap_pyfunction!(read_cdump_eager, m)?)?;
    m.add_function(wrap_pyfunction!(scan_pardump_index, m)?)?;
    m.add_function(wrap_pyfunction!(read_pardump_records, m)?)?;
    m.add_function(wrap_pyfunction!(read_igra2, m)?)?;
    m.add_function(wrap_pyfunction!(read_igra2_station_list, m)?)?;
    m.add_function(wrap_pyfunction!(read_ghcnh_psv, m)?)?;
    m.add_function(wrap_pyfunction!(read_ghcnh_station_list, m)?)?;
    m.add_function(wrap_pyfunction!(read_ish, m)?)?;
    m.add_function(wrap_pyfunction!(read_ish_lite, m)?)?;
    m.add_function(wrap_pyfunction!(read_pandora_txt, m)?)?;
    m.add_function(wrap_pyfunction!(read_hytraj, m)?)?;
    m.add_function(wrap_pyfunction!(read_surfrad, m)?)?;
    m.add_function(wrap_pyfunction!(read_solrad, m)?)?;
    m.add_function(wrap_pyfunction!(read_pams_json, m)?)?;
    m.add_function(wrap_pyfunction!(read_openaq_json, m)?)?;
    m.add_function(wrap_pyfunction!(read_nasa_ames, m)?)?;
    m.add_function(wrap_pyfunction!(read_skynet, m)?)?;
    m.add_function(wrap_pyfunction!(read_airnow, m)?)?;
    m.add_function(wrap_pyfunction!(read_aqs, m)?)?;
    m.add_function(wrap_pyfunction!(read_cems, m)?)?;
    m.add_function(wrap_pyfunction!(read_openaq_aws_csv, m)?)?;
    m.add_function(wrap_pyfunction!(read_crn, m)?)?;
    m.add_function(wrap_pyfunction!(read_ameriflux, m)?)?;
    m.add_function(wrap_pyfunction!(read_ndbc, m)?)?;
    m.add_function(wrap_pyfunction!(read_improve, m)?)?;
    m.add_function(wrap_pyfunction!(read_nadp, m)?)?;
    m.add_function(wrap_pyfunction!(read_gml_ozonesonde, m)?)?;
    m.add_function(wrap_pyfunction!(read_aeronet, m)?)?;
    m.add_function(wrap_pyfunction!(tspack_interp_2d, m)?)?;
    Ok(())
}
