"""Pure CF-1.12 Discrete Sampling Geometry (DSG) builders, tabular export, and validator."""

from __future__ import annotations

import datetime as _dt
from typing import Any, Literal

import numpy as np
import pandas as pd
import xarray as xr

FeatureType = Literal["timeSeries", "trajectory", "profile", "timeSeriesProfile", "point"]
Representation = Literal["orthogonal", "ragged"]

_STRUCTURAL_INDEX_VARS = frozenset(
    {"row_size", "station_index", "site_index", "trajectory_index", "profile_index"}
)


def update_history(ds: xr.Dataset, message: str) -> xr.Dataset:
    stamp = _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    entry = f"{stamp}: {message}"
    prev = ds.attrs.get("history")
    ds.attrs["history"] = f"{prev}\n{entry}" if prev else entry
    return ds


def record_skipped_inputs(ds: xr.Dataset, skipped: list[tuple[str, str]] | None) -> xr.Dataset:
    if not skipped:
        return ds
    summary = "; ".join(f"{p} ({r})" for p, r in skipped)
    return update_history(ds, f"Tolerated {len(skipped)} skipped input(s): {summary}")


def _ragged_vars_to_dataframe(
    sizes: dict[str, int],
    variables: dict[str, tuple[tuple[str, ...], np.ndarray]],
    coord_names: list[str],
) -> pd.DataFrame:
    """Reconstruct an `obs`-length DataFrame from ragged DSG arrays without an outer Cartesian product."""
    n_obs = int(sizes["obs"])
    inst_for_obs: dict[str, np.ndarray] = {}

    if "profile" in sizes:
        if "profile_index" in variables:
            p_idx = np.asarray(variables["profile_index"][1], dtype=np.int64)
        elif "row_size" in variables and variables["row_size"][0] == ("profile",):
            rs = np.asarray(variables["row_size"][1], dtype=np.int64)
            p_idx = np.repeat(np.arange(sizes["profile"], dtype=np.int64), rs)
        else:
            p_idx = None
        if p_idx is not None and len(p_idx) == n_obs:
            inst_for_obs["profile"] = p_idx
            if "station_index" in variables and "site" in sizes:
                st_idx = np.asarray(variables["station_index"][1], dtype=np.int64)
                inst_for_obs["site"] = st_idx[p_idx]

    for idim in ("site", "trajectory", "profile"):
        if idim in sizes and idim not in inst_for_obs:
            idx_var = f"{idim}_index"
            if idx_var in variables and variables[idx_var][0] == ("obs",):
                arr = np.asarray(variables[idx_var][1], dtype=np.int64)
                if len(arr) == n_obs:
                    inst_for_obs[idim] = arr
            elif "row_size" in variables and variables["row_size"][0] == (idim,):
                rs = np.asarray(variables["row_size"][1], dtype=np.int64)
                arr = np.repeat(np.arange(sizes[idim], dtype=np.int64), rs)
                if len(arr) == n_obs:
                    inst_for_obs[idim] = arr

    ordered_names = [
        *coord_names,
        *(k for k in variables if k not in coord_names),
    ]
    cols: dict[str, Any] = {}
    for name in ordered_names:
        if name in _STRUCTURAL_INDEX_VARS or name not in variables:
            continue
        dims, arr = variables[name]
        if dims == ("obs",):
            cols[name] = np.asarray(arr)
        elif len(dims) == 1 and dims[0] in inst_for_obs:
            cols[name] = np.asarray(arr)[inst_for_obs[dims[0]]]

    return pd.DataFrame(cols)


def dataset_to_dataframe(ds: xr.Dataset) -> pd.DataFrame:
    """Convert a CF-1.12 DSG Dataset cleanly to a tidy pandas DataFrame (`as_xarray=False`)."""
    if any(hasattr(v.data, "dask") for v in ds.variables.values()):
        ds = ds.compute()
    if "obs" in ds.sizes and len(ds.sizes) > 1:
        var_map = {
            name: (tuple(var.dims), np.asarray(var.values)) for name, var in ds.variables.items()
        }
        df = _ragged_vars_to_dataframe(dict(ds.sizes), var_map, list(ds.coords))
    else:
        df = ds.to_dataframe().reset_index()

    for col in df.columns:
        if pd.api.types.is_string_dtype(df[col].dtype):
            df[col] = df[col].astype(object)
    df.attrs = dict(ds.attrs)
    return df


def orthogonal_payload_to_dataset(
    payload: dict[str, Any],
    *,
    units: dict[str, str] | None = None,
    long_names: dict[str, str] | None = None,
    history_msg: str | None = None,
) -> xr.Dataset:
    coords: dict[str, Any] = {
        "time": ("time", payload["times_ns"].astype("datetime64[ns]")),
        "siteid": (
            "site",
            np.asarray(payload["site_ids"], dtype=object),
            {"cf_role": "timeseries_id", "long_name": "station identifier"},
        ),
    }
    if "latitude" in payload:
        coords["latitude"] = (
            "site",
            payload["latitude"],
            {"standard_name": "latitude", "units": "degrees_north"},
        )
    if "longitude" in payload:
        coords["longitude"] = (
            "site",
            payload["longitude"],
            {"standard_name": "longitude", "units": "degrees_east"},
        )
    if "elevation" in payload:
        coords["elevation"] = (
            "site",
            payload["elevation"],
            {
                "standard_name": "height_above_mean_sea_level",
                "units": "m",
                "positive": "up",
            },
        )

    data_vars = {}
    for name, arr in payload["vars"].items():
        v_attrs: dict[str, Any] = {}
        if units and name in units:
            v_attrs["units"] = units[name]
        if long_names and name in long_names:
            v_attrs["long_name"] = long_names[name]
        data_vars[name] = (("time", "site"), arr, v_attrs)

    ds = xr.Dataset(
        data_vars=data_vars,
        coords=coords,
        attrs={"Conventions": "CF-1.12", "featureType": "timeSeries"},
    )
    ds = record_skipped_inputs(ds, payload.get("skipped"))
    if history_msg:
        ds = update_history(ds, history_msg)
    return ds


def ragged_payload_to_dataset(
    payload: dict[str, Any],
    *,
    feature_type: FeatureType = "trajectory",
    units: dict[str, str] | None = None,
    global_attrs: dict[str, Any] | None = None,
    history_msg: str | None = None,
) -> xr.Dataset:
    inst_dim = {
        "timeSeries": "site",
        "trajectory": "trajectory",
        "profile": "profile",
        "timeSeriesProfile": "profile",
    }.get(feature_type, "site")
    id_name = "siteid" if inst_dim == "site" else f"{inst_dim}_id"
    role = {
        "timeSeries": "timeseries_id",
        "trajectory": "trajectory_id",
        "profile": "profile_id",
        "timeSeriesProfile": "profile_id",
    }.get(feature_type, "timeseries_id")

    coords_on_inst = bool(payload.get("coords_on_instance", feature_type == "timeSeries"))
    loc_dim = inst_dim if coords_on_inst else "obs"

    coords: dict[str, Any] = {
        id_name: (inst_dim, np.asarray(payload["instance_ids"], dtype=object), {"cf_role": role}),
        "time": ("obs", payload["times_ns"].astype("datetime64[ns]")),
    }
    if "latitude" in payload:
        coords["latitude"] = (
            loc_dim,
            payload["latitude"],
            {"standard_name": "latitude", "units": "degrees_north"},
        )
    if "longitude" in payload:
        coords["longitude"] = (
            loc_dim,
            payload["longitude"],
            {"standard_name": "longitude", "units": "degrees_east"},
        )
    if "elevation" in payload:
        z_name = "elevation" if coords_on_inst else "z"
        std_name = "height_above_mean_sea_level" if coords_on_inst else "altitude"
        coords[z_name] = (
            loc_dim,
            payload["elevation"],
            {"standard_name": std_name, "units": "m", "positive": "up"},
        )

    data_vars: dict[str, Any] = {}
    if "row_size" in payload:
        data_vars["row_size"] = (
            (inst_dim,),
            payload["row_size"],
            {"sample_dimension": "obs", "long_name": f"number of observations per {inst_dim}"},
        )
    if "instance_index" in payload:
        data_vars[f"{inst_dim}_index"] = (
            ("obs",),
            payload["instance_index"],
            {"instance_dimension": inst_dim},
        )

    coord_str = " ".join(
        c for c in ("time", "latitude", "longitude", "elevation", "z") if c in coords
    )
    for name, arr in payload["vars"].items():
        v_attrs: dict[str, Any] = {"coordinates": coord_str}
        if units and name in units:
            v_attrs["units"] = units[name]
        data_vars[name] = (("obs",), arr, v_attrs)

    attrs: dict[str, Any] = {"Conventions": "CF-1.12", "featureType": feature_type}
    if global_attrs:
        attrs.update(global_attrs)

    ds = xr.Dataset(data_vars=data_vars, coords=coords, attrs=attrs)
    ds = record_skipped_inputs(ds, payload.get("skipped"))
    if history_msg:
        ds = update_history(ds, history_msg)
    return ds


def dataframe_or_dataset_to_cf_dsg(
    obj: pd.DataFrame | xr.Dataset,
    *,
    feature_type: FeatureType = "timeSeries",
    representation: Representation = "orthogonal",
    pivot: bool = True,
) -> xr.Dataset:
    """Convert a pandas DataFrame or 1D xarray Dataset via zero-copy factorized Rust FFI."""
    from . import _core

    extracted_units: dict[str, str] = {}

    if isinstance(obj, xr.Dataset):
        times_ns = np.ascontiguousarray(pd.to_datetime(obj["time"].values).as_unit("ns").asi8)
        raw_sites = np.broadcast_to(obj["siteid"].values, times_ns.shape)
        site_codes_i, unique_sites_arr = pd.factorize(pd.Index(raw_sites), sort=True)
        site_codes = np.ascontiguousarray(site_codes_i, dtype=np.uint32)
        unique_sites = [str(s) for s in unique_sites_arr]

        lat = (
            np.ascontiguousarray(obj["latitude"].values, dtype=np.float64)
            if "latitude" in obj
            else None
        )
        lon = (
            np.ascontiguousarray(obj["longitude"].values, dtype=np.float64)
            if "longitude" in obj
            else None
        )
        elev = (
            np.ascontiguousarray(obj["elevation"].values, dtype=np.float64)
            if "elevation" in obj
            else None
        )
        skip = {"time", "siteid", "latitude", "longitude", "elevation"}
        wide_vars = {}
        for k in obj.data_vars:
            if k not in skip and np.issubdtype(obj[k].dtype, np.number):
                wide_vars[k] = np.ascontiguousarray(obj[k].values, dtype=np.float64)
                if "units" in obj[k].attrs:
                    extracted_units[k] = str(obj[k].attrs["units"])
        long_var_codes = None
        unique_vars = None
        long_values = None
        site_ids_list = None
    else:
        df = obj
        if df["time"].isna().any() or df["siteid"].isna().any():
            df = df.dropna(subset=["time", "siteid"])
        if pivot and "variable" in df.columns and df["variable"].isna().any():
            df = df.dropna(subset=["variable"])
        times_ns = np.ascontiguousarray(
            pd.DatetimeIndex(pd.to_datetime(df["time"])).as_unit("ns").asi8
        )
        site_codes_i, unique_sites_arr = pd.factorize(df["siteid"], sort=True)
        site_codes = np.ascontiguousarray(site_codes_i, dtype=np.uint32)
        unique_sites = [str(s) for s in unique_sites_arr]
        site_ids_list = (
            df["siteid"].astype(str).tolist()
            if representation != "orthogonal" or feature_type != "timeSeries"
            else None
        )

        lat = (
            np.ascontiguousarray(df["latitude"].to_numpy(), dtype=np.float64)
            if "latitude" in df.columns
            else None
        )
        lon = (
            np.ascontiguousarray(df["longitude"].to_numpy(), dtype=np.float64)
            if "longitude" in df.columns
            else None
        )
        elev = (
            np.ascontiguousarray(df["elevation"].to_numpy(), dtype=np.float64)
            if "elevation" in df.columns
            else None
        )

        if pivot and "variable" in df.columns and "obs" in df.columns:
            wide_vars = {}
            var_codes_i, unique_vars_arr = pd.factorize(df["variable"], sort=True)
            long_var_codes = np.ascontiguousarray(var_codes_i, dtype=np.uint32)
            unique_vars = [str(v) for v in unique_vars_arr]
            long_values = np.ascontiguousarray(df["obs"].to_numpy(), dtype=np.float64)
            if "units" in df.columns:
                u_pairs = df[["variable", "units"]].dropna().drop_duplicates(subset=["variable"])
                extracted_units = {
                    str(r.variable): str(r.units) for r in u_pairs.itertuples(index=False)
                }
        else:
            skip = {"time", "siteid", "latitude", "longitude", "elevation", "units"}
            wide_vars = {
                c: np.ascontiguousarray(df[c].to_numpy(), dtype=np.float64)
                for c in df.columns
                if c not in skip and pd.api.types.is_numeric_dtype(df[c])
            }
            long_var_codes = None
            unique_vars = None
            long_values = None

    if feature_type == "timeSeries" and representation == "orthogonal":
        payload = _core.build_cf_timeseries_indexed(
            times_ns=times_ns,
            site_codes=site_codes,
            unique_sites=unique_sites,
            latitudes=lat,
            longitudes=lon,
            elevations=elev,
            wide_vars=wide_vars or None,
            long_var_codes=long_var_codes,
            unique_vars=unique_vars,
            long_values=long_values,
        )
        return orthogonal_payload_to_dataset(
            payload,
            units=extracted_units or None,
            history_msg="Converted to CF-1.12 orthogonal timeSeries via factorized Rust core.",
        )

    if (
        long_var_codes is not None
        and unique_vars is not None
        and long_values is not None
        and feature_type == "timeSeries"
    ):
        payload = _core.build_cf_ragged_indexed(
            times_ns=times_ns,
            site_codes=site_codes,
            unique_sites=unique_sites,
            var_codes=long_var_codes,
            unique_vars=unique_vars,
            values=long_values,
            latitudes=lat,
            longitudes=lon,
            elevations=elev,
            contiguous=True,
        )
        return ragged_payload_to_dataset(
            payload,
            feature_type=feature_type,
            units=extracted_units or None,
            history_msg="Converted long table to coalesced CF-1.12 ragged timeSeries via factorized Rust core.",
        )

    if site_ids_list is None:
        site_ids_list = [unique_sites[i] for i in site_codes]
    if long_values is not None:
        wide_vars = {"obs": long_values}
    coords_on_inst = feature_type == "timeSeries"
    payload = _core.build_cf_ragged(
        instance_ids=site_ids_list,
        times_ns=times_ns,
        vars=wide_vars,
        latitudes=lat,
        longitudes=lon,
        elevations=elev,
        contiguous=True,
        coords_on_instance=coords_on_inst,
    )
    return ragged_payload_to_dataset(
        payload,
        feature_type=feature_type,
        units=extracted_units or None,
        history_msg=f"Converted to CF-1.12 ragged {feature_type} via Rust core.",
    )


def validate_cf_dsg(ds: xr.Dataset, expected_feature_type: FeatureType) -> None:
    """Assert strict CF-1.12 DSG conformance, structural pointer targets, and zero UGRID remnants."""
    assert ds.attrs.get("Conventions") == "CF-1.12", (
        f"Bad Conventions: {ds.attrs.get('Conventions')}"
    )
    assert ds.attrs.get("featureType") == expected_feature_type, (
        f"Expected featureType={expected_feature_type!r}, got {ds.attrs.get('featureType')!r}"
    )
    assert "node" not in ds.sizes, "Legacy UGRID 'node' dimension must not exist"
    assert "mesh" not in ds.variables, "Legacy UGRID 'mesh' topology variable must not exist"

    roles = {v.attrs.get("cf_role") for v in ds.variables.values()}
    expected_role = {
        "timeSeries": "timeseries_id",
        "trajectory": "trajectory_id",
        "profile": "profile_id",
        "timeSeriesProfile": "profile_id",
    }.get(expected_feature_type)
    if expected_role:
        assert expected_role in roles, f"Missing required cf_role={expected_role!r}; found {roles}"

    if "latitude" in ds.variables:
        assert ds["latitude"].attrs.get("units") == "degrees_north"
        if expected_feature_type == "timeSeries":
            assert ds["latitude"].dims == ("site",), (
                f"CF-1.12 timeSeries latitude must live on ('site',), got {ds['latitude'].dims}"
            )
    if "longitude" in ds.variables:
        assert ds["longitude"].attrs.get("units") == "degrees_east"
        if expected_feature_type == "timeSeries":
            assert ds["longitude"].dims == ("site",), (
                f"CF-1.12 timeSeries longitude must live on ('site',), got {ds['longitude'].dims}"
            )

    for v in ds.variables.values():
        if "sample_dimension" in v.attrs:
            sdim = v.attrs["sample_dimension"]
            assert sdim in ds.sizes, (
                f"sample_dimension={sdim!r} missing from dataset dims {dict(ds.sizes)}"
            )
        if "instance_dimension" in v.attrs:
            idim = v.attrs["instance_dimension"]
            assert idim in ds.sizes, (
                f"instance_dimension={idim!r} missing from dataset dims {dict(ds.sizes)}"
            )
