"""Multi-file eager & byte-offset lazy/Dask binary readers for HYSPLIT cdump and PARDUMP."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import xarray as xr

from .cf_dsg import dataset_to_dataframe, ragged_payload_to_dataset, update_history


def _as_list(files: str | list[str]) -> list[str]:
    return [files] if isinstance(files, str) else list(files)


def _cdump_latlon(nlat: int, nlon: int, dlat: float, dlon: float, ll_lat: float, ll_lon: float):
    lat_1d = ll_lat + np.arange(nlat, dtype=np.float64) * dlat
    lon_1d = ll_lon + np.arange(nlon, dtype=np.float64) * dlon
    lon_1d = np.where(lon_1d >= 180.001, lon_1d - 360.0, lon_1d)
    lon_2d, lat_2d = np.meshgrid(lon_1d, lat_1d)
    return lat_2d, lon_2d


def fix_cdump_grid_continuity(ds: xr.Dataset) -> xr.Dataset:
    if "x" in ds.sizes and ds.sizes["x"] > 1 and not bool((ds.x.diff("x") == 1).all()):
        x_new = np.arange(int(ds.x.min()), int(ds.x.max()) + 1)
        ds = ds.reindex(x=x_new, fill_value=0.0)
    if "y" in ds.sizes and ds.sizes["y"] > 1 and not bool((ds.y.diff("y") == 1).all()):
        y_new = np.arange(int(ds.y.min()), int(ds.y.max()) + 1)
        ds = ds.reindex(y=y_new, fill_value=0.0)
    return ds


def _load_cdump_block(
    path: str,
    block_tuples: list[tuple[int, int, int, int]],
    shape: tuple[int, int, int, int],
    opener,
) -> np.ndarray:
    from . import _core

    return _core.read_cdump_chunk(path, block_tuples, shape, opener=opener)


def _open_single_cdump(
    path: str,
    *,
    drange_ns: tuple[int, int] | None,
    century: int | None,
    sample_time_stamp: str,
    use_lazy: bool,
    chunks: dict[str, int] | None,
    check_grid: bool,
    opener,
) -> xr.Dataset:
    from . import _core

    if not use_lazy:
        raw = _core.read_cdump_eager(
            path,
            drange_ns=drange_ns,
            century=century,
            sample_time_stamp=sample_time_stamp,
            opener=opener,
        )
        lat_2d, lon_2d = _cdump_latlon(
            raw["nlat"], raw["nlon"], raw["dlat"], raw["dlon"], raw["llcrnr_lat"], raw["llcrnr_lon"]
        )
        coords = {
            "time": ("time", raw["times_ns"].astype("datetime64[ns]")),
            "z": ("z", raw["levels"]),
            "y": ("y", np.arange(1, raw["nlat"] + 1)),
            "x": ("x", np.arange(1, raw["nlon"] + 1)),
            "latitude": (
                ("y", "x"),
                lat_2d,
                {"standard_name": "latitude", "units": "degrees_north"},
            ),
            "longitude": (
                ("y", "x"),
                lon_2d,
                {"standard_name": "longitude", "units": "degrees_east"},
            ),
        }
        data_vars = {sp: (("time", "z", "y", "x"), arr) for sp, arr in raw["vars"].items()}
        ds = xr.Dataset(
            data_vars=data_vars,
            coords=coords,
            attrs={
                "Conventions": "CF-1.12",
                "Meteorological Model ID": raw["model_id"],
                "Number Lat Points": raw["nlat"],
                "Number Lon Points": raw["nlon"],
                "Latitude Spacing": raw["dlat"],
                "Longitude Spacing": raw["dlon"],
                "llcrnr latitude": raw["llcrnr_lat"],
                "llcrnr longitude": raw["llcrnr_lon"],
            },
        )
        if check_grid:
            ds = fix_cdump_grid_continuity(ds)
        return update_history(ds, "Read HYSPLIT cdump eagerly via Rust core.")

    import dask
    import dask.array as da

    idx = _core.scan_cdump_index(
        path,
        drange_ns=drange_ns,
        century=century,
        sample_time_stamp=sample_time_stamp,
        opener=opener,
    )
    nt = len(idx["times_ns"])
    nz = len(idx["levels"])
    ny = idx["nlat"]
    nx = idx["nlon"]
    t_chunk = (chunks or {}).get("time", 1)

    lat_2d, lon_2d = _cdump_latlon(
        ny, nx, idx["dlat"], idx["dlon"], idx["llcrnr_lat"], idx["llcrnr_lon"]
    )
    coords = {
        "time": ("time", idx["times_ns"].astype("datetime64[ns]")),
        "z": ("z", idx["levels"]),
        "y": ("y", np.arange(1, ny + 1)),
        "x": ("x", np.arange(1, nx + 1)),
        "latitude": (("y", "x"), lat_2d, {"standard_name": "latitude", "units": "degrees_north"}),
        "longitude": (("y", "x"), lon_2d, {"standard_name": "longitude", "units": "degrees_east"}),
    }

    data_vars: dict[str, Any] = {}
    blocks_by_chunk: dict[tuple[int, int], list[tuple[int, int, int, int]]] = {}
    for time_idx, level_idx, species_idx, offset, count in idx["blocks"]:
        chunk_idx, local_time_idx = divmod(time_idx, t_chunk)
        blocks_by_chunk.setdefault((species_idx, chunk_idx), []).append(
            (local_time_idx, level_idx, offset, count)
        )
    for sp_i, sp_name in enumerate(idx["species"]):
        dask_chunks = []
        for chunk_idx, t0 in enumerate(range(0, nt, t_chunk)):
            t1 = min(nt, t0 + t_chunk)
            local_tuples = blocks_by_chunk.get((sp_i, chunk_idx), [])
            c_shape = (t1 - t0, nz, ny, nx)
            delayed_arr = dask.delayed(_load_cdump_block, pure=True)(
                path, local_tuples, c_shape, opener
            )
            dask_chunks.append(da.from_delayed(delayed_arr, shape=c_shape, dtype=np.float32))
        arr = (
            da.concatenate(dask_chunks, axis=0)
            if dask_chunks
            else da.empty((0, nz, ny, nx), dtype=np.float32)
        )
        data_vars[sp_name] = (("time", "z", "y", "x"), arr)

    ds = xr.Dataset(
        data_vars=data_vars,
        coords=coords,
        attrs={
            "Conventions": "CF-1.12",
            "Meteorological Model ID": idx["model_id"],
            "Number Lat Points": ny,
            "Number Lon Points": nx,
            "Latitude Spacing": idx["dlat"],
            "Longitude Spacing": idx["dlon"],
            "llcrnr latitude": idx["llcrnr_lat"],
            "llcrnr longitude": idx["llcrnr_lon"],
        },
    )
    if check_grid:
        ds = fix_cdump_grid_continuity(ds)
    return update_history(ds, "Opened HYSPLIT cdump lazily via Rust byte-offset index.")


def open_hysplit_cdump(
    files: str | list[str],
    *,
    drange_ns: tuple[int, int] | None = None,
    century: int | None = None,
    sample_time_stamp: str = "start",
    check_grid: bool = True,
    lazy: bool = False,
    defer: bool = False,
    chunks: dict[str, int] | None = None,
    _opener=None,
) -> xr.Dataset:
    """Open single or multiple HYSPLIT `cdump` binary files into a 4D `(time, z, y, x)` Dataset."""
    from . import _core

    paths = _as_list(files)
    if not paths:
        raise ValueError("files must not be empty")
    if chunks is not None:
        if not isinstance(chunks, dict) or chunks.keys() - {"time"}:
            raise ValueError("cdump chunks supports only the 'time' dimension")
        time_chunk = chunks.get("time", 1)
        if type(time_chunk) is not int or time_chunk < 1:
            raise ValueError("cdump time chunk must be a positive integer")
    use_lazy = lazy or defer or (chunks is not None)
    dsets = [
        _open_single_cdump(
            p,
            drange_ns=drange_ns,
            century=century,
            sample_time_stamp=sample_time_stamp,
            use_lazy=use_lazy,
            chunks=chunks,
            check_grid=check_grid,
            opener=_opener,
        )
        for p in paths
    ]
    dsets = [ds for ds in dsets if ds.sizes["time"]]
    if not dsets:
        raise _core.MalformedInputError(f"{', '.join(paths)}: no matching concentration time steps")
    if len(dsets) == 1:
        return dsets[0]
    combined = xr.concat(
        dsets, dim="time", data_vars="minimal", coords="minimal", compat="equals", join="exact"
    )
    return update_history(combined, f"Combined {len(dsets)} HYSPLIT cdump files along time.")


def _load_pardump_batch(
    path: str,
    rec_tuple: tuple[int, int, int],
    sorti_filter: list[int] | None,
    traj_ids: list[int],
    expected_count: int,
    opener,
) -> dict[str, np.ndarray]:
    from . import _core

    batch = _core.read_pardump_records(path, [rec_tuple], sorti_filter, traj_ids, opener=opener)
    if len(batch["times_ns"]) != expected_count:
        raise _core.MalformedInputError(f"{path}: particle count changed after indexing")
    return batch


def _extract_pardump_field(batch: dict[str, np.ndarray], key: str) -> np.ndarray:
    return batch[key]


def open_pardump(
    files: str | list[str],
    *,
    drange_ns: tuple[int, int] | None = None,
    century: int = 2000,
    sorti: list[int] | None = None,
    lazy: bool = False,
    defer: bool = False,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Open single or multiple PARDUMP binary files into a pure CF-1.12 `trajectory` Dataset."""
    from . import _core

    paths = _as_list(files)
    if not paths:
        raise ValueError("files must not be empty")
    if (lazy or defer) and not as_xarray:
        raise ValueError("lazy PARDUMP output requires as_xarray=True")

    indexes = [
        _core.scan_pardump_index(
            p, drange_ns=drange_ns, century=century, sorti_filter=sorti, opener=_opener
        )
        for p in paths
    ]
    global_traj_ids = sorted({tid for idx in indexes for tid in idx["trajectory_ids"]})
    if not global_traj_ids:
        raise _core.MalformedInputError(f"{', '.join(paths)}: no matching active particles")

    if not (lazy or defer):
        batches = [
            _core.read_pardump_records(
                idx["path"],
                [(r[0], r[1], r[2]) for r in idx["records"]],
                sorti,
                global_traj_ids,
                opener=_opener,
            )
            for idx in indexes
            if idx["records"]
        ]
        cat = (
            batches[0]
            if len(batches) == 1
            else {k: np.concatenate([b[k] for b in batches]) for k in batches[0]}
        )
        traj_strs = [str(s) for s in cat["sorti"]]
        ragged = _core.build_cf_ragged(
            instance_ids=traj_strs,
            times_ns=cat["times_ns"],
            vars={
                "pmass": cat["pmass"].astype(np.float64),
                "age": cat["age"].astype(np.float64),
                "dist": cat["dist"].astype(np.float64),
                "poll": cat["poll"].astype(np.float64),
            },
            latitudes=cat["latitude"].astype(np.float64),
            longitudes=cat["longitude"].astype(np.float64),
            elevations=cat["height"].astype(np.float64),
            contiguous=True,
            coords_on_instance=False,
        )
        ds = ragged_payload_to_dataset(
            ragged,
            feature_type="trajectory",
            history_msg="Read PARDUMP binary trajectories eagerly via Rust core.",
        )
        return ds if as_xarray else dataset_to_dataframe(ds)

    import dask
    import dask.array as da

    col_dtypes = {
        "times_ns": np.int64,
        "trajectory_index": np.int32,
        "latitude": np.float32,
        "longitude": np.float32,
        "height": np.float32,
        "pmass": np.float32,
        "age": np.int32,
        "dist": np.int32,
        "poll": np.int32,
    }
    col_chunks: dict[str, list[Any]] = {c: [] for c in col_dtypes}
    for idx in indexes:
        for rec_time, rec_off, rec_parnum, active_count in idx["records"]:
            delayed_batch = dask.delayed(_load_pardump_batch, pure=True)(
                idx["path"],
                (rec_time, rec_off, rec_parnum),
                sorti,
                global_traj_ids,
                active_count,
                _opener,
            )
            for col, dt in col_dtypes.items():
                field_task = dask.delayed(_extract_pardump_field, pure=True)(delayed_batch, col)
                col_chunks[col].append(da.from_delayed(field_task, shape=(active_count,), dtype=dt))

    cols_dask = {
        col: (
            da.concatenate(col_chunks[col], axis=0) if col_chunks[col] else da.empty((0,), dtype=dt)
        )
        for col, dt in col_dtypes.items()
    }

    ds = xr.Dataset(
        data_vars={
            "trajectory_index": (
                ("obs",),
                cols_dask["trajectory_index"],
                {"instance_dimension": "trajectory"},
            ),
            "pmass": (("obs",), cols_dask["pmass"], {"coordinates": "time latitude longitude z"}),
            "age": (("obs",), cols_dask["age"], {"coordinates": "time latitude longitude z"}),
            "dist": (("obs",), cols_dask["dist"], {"coordinates": "time latitude longitude z"}),
            "poll": (("obs",), cols_dask["poll"], {"coordinates": "time latitude longitude z"}),
        },
        coords={
            "trajectory_id": (
                "trajectory",
                np.asarray([str(t) for t in global_traj_ids], dtype=object),
                {"cf_role": "trajectory_id"},
            ),
            "time": (("obs",), cols_dask["times_ns"].astype("datetime64[ns]")),
            "latitude": (
                ("obs",),
                cols_dask["latitude"],
                {"standard_name": "latitude", "units": "degrees_north"},
            ),
            "longitude": (
                ("obs",),
                cols_dask["longitude"],
                {"standard_name": "longitude", "units": "degrees_east"},
            ),
            "z": (
                ("obs",),
                cols_dask["height"],
                {"standard_name": "altitude", "units": "m", "positive": "up"},
            ),
        },
        attrs={"Conventions": "CF-1.12", "featureType": "trajectory"},
    )
    ds = update_history(ds, "Opened PARDUMP binary trajectories lazily via Rust byte-offset index.")
    return ds if as_xarray else dataset_to_dataframe(ds)
