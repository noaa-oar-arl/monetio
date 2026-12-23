"""High-level Python reader wrappers backed by ``monetio_rust._core``."""

from __future__ import annotations

from contextlib import nullcontext
from typing import Literal
from urllib.parse import urlsplit

import numpy as np
import pandas as pd
import xarray as xr

from .cf_dsg import (
    dataset_to_dataframe,
    orthogonal_payload_to_dataset,
    ragged_payload_to_dataset,
    record_skipped_inputs,
    update_history,
)


def _as_list(files: str | list[str]) -> list[str]:
    return [files] if isinstance(files, str) else list(files)


def _filename(path: str) -> str:
    return urlsplit(path).path if "://" in path else path


def _parse_tolerate(tolerate: str | bool | None) -> bool:
    if tolerate is None or tolerate is False:
        return False
    if tolerate is True or tolerate == "input":
        return True
    raise ValueError(f"Unsupported tolerate option {tolerate!r}; expected None or 'input'")


def _finalize_return(ds: xr.Dataset, as_xarray: bool) -> xr.Dataset | pd.DataFrame:
    return ds if as_xarray else dataset_to_dataframe(ds)


def read_igra2_station_list(path: str, *, _opener=None) -> pd.DataFrame:
    """Parse NCEI `igra2-station-list.txt` fixed-width metadata table via Rust core."""
    from . import _core

    tbl = _core.read_igra2_station_list(path, opener=_opener)
    return pd.DataFrame(
        {
            "siteid": pd.Series(tbl["site_ids"], dtype=object),
            "latitude": tbl["latitude"],
            "longitude": tbl["longitude"],
            "elevation": tbl["elevation"],
            "state": pd.Series(tbl["state"], dtype=object),
            "name": pd.Series(tbl["name"], dtype=object),
            "fstyear": tbl["fstyear"],
            "lstyear": tbl["lstyear"],
            "nobs": tbl["nobs"],
        }
    )


def build_igra2_urls(sites: str | list[str], *, derived: bool = False) -> list[str]:
    """Construct NCEI IGRA2 period-of-record `.txt.zip` URLs for station ID(s)."""
    site_list = [sites] if isinstance(sites, str) else list(sites)
    if not site_list:
        raise ValueError("Must specify at least one station ID in 'sites'")
    if derived:
        base = "https://www.ncei.noaa.gov/pub/data/igra/derived/derived-por"
        suffix = "-drvd.txt.zip"
    else:
        base = "https://www.ncei.noaa.gov/pub/data/igra/data/data-por"
        suffix = "-data.txt.zip"
    return [f"{base}/{s}{suffix}" for s in site_list]


def open_igra2(
    files: str | list[str],
    *,
    derived: bool = False,
    dates=None,
    site: str | list[str] | None = None,
    station_list_file: str | None = None,
    stations_df: pd.DataFrame | None = None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read IGRA2 raw or derived files (`.txt`, `.gz`, `.zip`) into CF-1.12 `timeSeriesProfile`.

    Supports O(1) header-level `dates` and `site` predicate pushdown during the Rust byte scan,
    and enriches `site` coordinates (`latitude`, `longitude`, `elevation`, `state`, `name`) from
    `station_list_file` or `stations_df`—which is especially important for `derived=True` archives
    whose `#` sounding headers omit latitude/longitude.
    """
    from . import _core

    drange_ns = None
    if dates is not None:
        d_idx = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates)))
        t0 = int(d_idx.min().normalize().value)
        t1 = int(
            (d_idx.max().normalize() + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)).value
        )
        drange_ns = (t0, t1)

    site_filter = ([site] if isinstance(site, str) else list(site)) if site is not None else None

    raw = _core.read_igra2(
        _as_list(files),
        derived=derived,
        drange_ns=drange_ns,
        siteids=site_filter,
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )

    site_ids = list(raw["site_ids"])
    site_lat = np.array(raw["site_lat"], dtype=np.float64, copy=True)
    site_lon = np.array(raw["site_lon"], dtype=np.float64, copy=True)
    extra_site_coords: dict[str, tuple[str, np.ndarray, dict[str, str]]] = {}

    if station_list_file is not None and stations_df is None:
        stations_df = read_igra2_station_list(station_list_file, _opener=_opener)

    if stations_df is not None and not stations_df.empty:
        meta = stations_df.drop_duplicates(subset=["siteid"]).set_index("siteid")
        elev_arr = np.full(len(site_ids), np.nan, dtype=np.float64)
        state_arr = np.empty(len(site_ids), dtype=object)
        name_arr = np.empty(len(site_ids), dtype=object)
        for i, sid in enumerate(site_ids):
            state_arr[i] = ""
            name_arr[i] = ""
            if sid in meta.index:
                row = meta.loc[sid]
                if np.isnan(site_lat[i]) and "latitude" in row and pd.notna(row["latitude"]):
                    site_lat[i] = float(row["latitude"])
                if np.isnan(site_lon[i]) and "longitude" in row and pd.notna(row["longitude"]):
                    site_lon[i] = float(row["longitude"])
                if "elevation" in row and pd.notna(row["elevation"]):
                    elev_arr[i] = float(row["elevation"])
                if "state" in row and pd.notna(row["state"]):
                    state_arr[i] = str(row["state"])
                if "name" in row and pd.notna(row["name"]):
                    name_arr[i] = str(row["name"])
        extra_site_coords["elevation"] = (
            "site",
            elev_arr,
            {"standard_name": "height_above_mean_sea_level", "units": "m", "positive": "up"},
        )
        extra_site_coords["state"] = ("site", state_arr, {})
        extra_site_coords["station_name"] = ("site", name_arr, {})

    units = {
        "press": "Pa",
        "temp": "degC",
        "rh": "%",
        "dpdp": "degC",
        "gph": "m",
        "calcgph": "m",
        "uwnd": "m/s",
        "vwnd": "m/s",
        "wdir": "deg",
        "wspd": "m/s",
        "etime": "s",
    }
    coords = {
        "siteid": ("site", np.asarray(site_ids, dtype=object), {"cf_role": "timeseries_id"}),
        "latitude": ("site", site_lat, {"standard_name": "latitude", "units": "degrees_north"}),
        "longitude": ("site", site_lon, {"standard_name": "longitude", "units": "degrees_east"}),
        **extra_site_coords,
        "profile_id": (
            "profile",
            np.asarray(raw["profile_ids"], dtype=object),
            {"cf_role": "profile_id"},
        ),
        "reltime": ("profile", np.asarray(raw["reltimes"], dtype=object)),
        "launch_time": ("profile", raw["launch_times_ns"].astype("datetime64[ns]")),
    }
    data_vars = {
        "station_index": (("profile",), raw["station_index"], {"instance_dimension": "site"}),
        "row_size": (("profile",), raw["row_size"], {"sample_dimension": "obs"}),
    }
    if derived:
        for k, u in (("pw", "mm"), ("cape", "J/kg"), ("cin", "J/kg")):
            if k in raw:
                data_vars[k] = (("profile",), raw[k], {"units": u})
    for name, arr in raw["vars"].items():
        attrs = {"coordinates": "launch_time latitude longitude"}
        if name in units:
            attrs["units"] = units[name]
        data_vars[name] = (("obs",), arr, attrs)

    ds = xr.Dataset(
        data_vars=data_vars,
        coords=coords,
        attrs={"Conventions": "CF-1.12", "featureType": "timeSeriesProfile"},
    )
    ds = record_skipped_inputs(ds, raw.get("skipped"))
    ds = update_history(ds, f"Read IGRA2 {'derived ' if derived else ''}soundings via Rust core.")
    return _finalize_return(ds, as_xarray)


def open_ish(
    files: str | list[str],
    *,
    dates=None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_ish(
        _as_list(files), tolerate_input=_parse_tolerate(tolerate), opener=_opener
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units={"wdir": "deg", "ws": "m/s", "t": "degC", "dpt": "degC", "p": "hPa"},
        history_msg="Read NOAA ISH fixed-width files via Rust core.",
    )
    return _finalize_return(_filter_ish_dates(ds, dates, lite=False), as_xarray)


def open_ish_lite(
    files: str | list[str],
    *,
    dates=None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_ish_lite(
        _as_list(files), tolerate_input=_parse_tolerate(tolerate), opener=_opener
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units={"t2m": "degC", "dew_pt_temp": "degC", "press": "hPa", "wdir": "deg", "ws": "m/s"},
        history_msg="Read NOAA ISH-Lite files via Rust core.",
    )
    return _finalize_return(_filter_ish_dates(ds, dates, lite=True), as_xarray)


def _filter_ish_dates(ds, dates, *, lite):
    if dates is None:
        return ds
    index = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates, utc=True))).tz_localize(None)
    upper = index.max()
    if lite:
        if len(index) == 1:
            upper += pd.Timedelta(days=1)
        return ds.isel(time=(ds.time >= index.min()) & (ds.time < upper))
    return ds.sel(time=slice(index.min(), upper))


def open_pandora_txt(
    files: str | list[str],
    *,
    allowed_qa_flags: list[int] | None = None,
    qa_mask_mode: Literal["mask", "drop"] = "mask",
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    if qa_mask_mode not in ("mask", "drop"):
        raise ValueError("qa_mask_mode must be 'mask' or 'drop'")
    payload = _core.read_pandora_txt(
        _as_list(files),
        allowed_qa_flags=allowed_qa_flags,
        drop_qa_rows=(qa_mask_mode == "drop"),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units=payload.get("units"),
        long_names=payload.get("long_names"),
        history_msg="Read Pandora Blick L2 tabular files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_hytraj(
    files: str | list[str],
    *,
    renumber: bool = False,
    taglist: list[str] | None = None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    file_list = _as_list(files)
    payload = _core.read_hytraj(
        file_list,
        renumber=(renumber or taglist is not None),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = ragged_payload_to_dataset(
        payload,
        feature_type="trajectory",
        history_msg="Read HYSPLIT tdump trajectories via Rust core.",
    )
    if taglist is not None:
        pids = []
        for tid in ds["trajectory_id"].values:
            prefix = str(tid).split("_", 1)[0]
            idx = int(prefix) if prefix.isdigit() else 0
            pids.append(str(taglist[idx]) if idx < len(taglist) else "")
        ds = ds.assign_coords(pid=("trajectory", np.asarray(pids, dtype=object)))
    return _finalize_return(ds, as_xarray)


def open_surfrad(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_surfrad(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units={
            "ghi": "W m-2",
            "dni": "W m-2",
            "dhi": "W m-2",
            "air_temperature": "degC",
            "relative_humidity": "%",
            "wind_speed": "m/s",
            "surface_pressure": "hPa",
        },
        history_msg="Read NOAA SURFRAD files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_solrad(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_solrad(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units={"ghi": "W m-2", "dni": "W m-2", "dhi": "W m-2", "solar_zenith": "deg"},
        history_msg="Read NOAA SOLRAD files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_pams(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_pams_json(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units=payload.get("unit_mapping"),
        history_msg="Read EPA PAMS JSON files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_openaq_json(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_openaq_json(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units=payload.get("unit_mapping"),
        history_msg="Read OpenAQ JSON files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_actris(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_nasa_ames(
        _as_list(files),
        comma_delimited=False,
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = ragged_payload_to_dataset(
        payload,
        feature_type="timeSeries",
        global_attrs=payload.get("global_attrs"),
        history_msg="Read ACTRIS/EBAS NASA-Ames 1001 files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_icartt(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_nasa_ames(
        _as_list(files),
        comma_delimited=True,
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = ragged_payload_to_dataset(
        payload,
        feature_type="trajectory",
        global_attrs=payload.get("global_attrs"),
        history_msg="Read ICARTT 1001 trajectory files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_skynet(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    from . import _core

    payload = _core.read_skynet(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        history_msg="Read SKYNET sun photometer files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def _dates_to_inclusive_ns(dates) -> tuple[int, int] | None:
    if dates is None:
        return None
    d_idx = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates)))
    t0 = int(d_idx.min().value)
    max_d = d_idx.max()
    if max_d == max_d.floor("D") and bool((d_idx == d_idx.floor("D")).all()):
        max_d = max_d + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)
    return (t0, int(max_d.value))


def _epa_payload_to_ds(payload: dict, history_msg: str) -> xr.Dataset:
    if payload.get("representation", "orthogonal") == "orthogonal":
        return orthogonal_payload_to_dataset(
            payload, units=payload.get("unit_mapping"), history_msg=history_msg
        )
    return ragged_payload_to_dataset(
        payload,
        feature_type="timeSeries",
        units=payload.get("unit_mapping"),
        history_msg=history_msg,
    )


def build_airnow_urls(dates, *, daily: bool = False) -> list[str]:
    """Construct EPA AirNow HTTPS URLs (`files.airnowtech.org`) for hourly or daily `.dat` files."""
    d_idx = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates)))
    d_idx = d_idx.floor("D").unique() if daily else d_idx.floor("h").unique()
    base = "https://files.airnowtech.org/airnow/"
    return [
        f"{base}{dt:%Y/%Y%m%d}/{'daily_data.dat' if daily else dt.strftime('HourlyData_%Y%m%d%H.dat')}"
        for dt in d_idx
    ]


def open_airnow(
    files: str | list[str],
    *,
    wide_fmt: bool = True,
    stations_df: pd.DataFrame | None = None,
    bad_utcoffset: Literal["drop", "null", "leave"] = "drop",
    dates=None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read EPA AirNow pipe-delimited hourly/daily `.dat` files into CF-1.12 `timeSeries`."""
    from . import _core

    coord_map = None
    if stations_df is not None and not stations_df.empty:
        dedup = stations_df.dropna(subset=["latitude", "longitude"]).drop_duplicates(
            subset=["siteid"]
        )
        coord_map = {
            str(r.siteid).zfill(9): (float(r.latitude), float(r.longitude))
            for r in dedup.itertuples(index=False)
        }

    payload = _core.read_airnow(
        _as_list(files),
        orthogonal=bool(wide_fmt),
        station_coords=coord_map,
        bad_utcoffset=bad_utcoffset,
        drange_ns=_dates_to_inclusive_ns(dates),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = _epa_payload_to_ds(payload, "Read EPA AirNow pipe-delimited files via Rust core.")
    return _finalize_return(ds, as_xarray)


def build_aqs_urls(param: str | list[str], dates, *, daily: bool = False) -> list[str]:
    """Construct EPA AQS pre-generated `.zip` archive URLs (`aqs.epa.gov/aqsweb/airdata/`)."""
    params = [param] if isinstance(param, str) else list(param)
    years = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates))).year.unique()
    prefix = "daily_" if daily else "hourly_"
    mapping = {
        "OZONE": "44201_",
        "O3": "44201_",
        "PM2.5": "88101_",
        "PM2.5_FRM": "88502_",
        "PM10": "81102_",
        "SO2": "42401_",
        "NO2": "42602_",
        "CO": "42101_",
        "NONOXNOY": "NONOxNOy_",
        "VOC": "VOCS_",
        "SPEC": "SPEC_",
        "PM10SPEC": "PM10SPEC_",
        "WIND": "WIND_",
        "TEMP": "TEMP_",
        "RHDP": "RH_DP_",
        "WS": "WIND_",
        "WDIR": "WIND_",
    }
    urls = []
    for p in params:
        code = mapping.get(p.upper(), f"{p.upper()}_")
        for y in years:
            urls.append(f"https://aqs.epa.gov/aqsweb/airdata/{prefix}{code}{y}.zip")
    return urls


def open_aqs(
    files: str | list[str],
    *,
    wide_fmt: bool = True,
    dates=None,
    siteid: str | list[str] | None = None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read EPA AQS hourly or daily CSV / `.zip` files directly into CF-1.12 `timeSeries`."""
    from . import _core

    site_list = (
        ([siteid] if isinstance(siteid, str) else list(siteid)) if siteid is not None else None
    )
    payload = _core.read_aqs(
        _as_list(files),
        orthogonal=bool(wide_fmt),
        drange_ns=_dates_to_inclusive_ns(dates),
        siteids=site_list,
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = _epa_payload_to_ds(payload, "Read EPA AQS CSV/ZIP files via Rust core.")
    return _finalize_return(ds, as_xarray)


def open_cems(
    files: str | list[str],
    *,
    wide_fmt: bool = True,
    dates=None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read EPA CEMS hourly emissions CSV / `.zip` files directly into CF-1.12 `timeSeries`."""
    from . import _core

    payload = _core.read_cems(
        _as_list(files),
        orthogonal=bool(wide_fmt),
        drange_ns=_dates_to_inclusive_ns(dates),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = _epa_payload_to_ds(payload, "Read EPA CEMS emissions CSV/ZIP files via Rust core.")
    return _finalize_return(ds, as_xarray)


def build_openaq_aws_urls(dates, sites: str | int | list, *, protocol: str = "s3") -> list[str]:
    """Build OpenAQ AWS Open Data `records/csv.gz/locationid=...` object URLs."""
    d_idx = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates))).floor("D").unique()
    site_list = [sites] if isinstance(sites, str | int) else list(sites)
    pref = (
        "s3://openaq-data-archive"
        if protocol == "s3"
        else f"{protocol}://openaq-data-archive.s3.amazonaws.com"
    )
    return [
        f"{pref}/records/csv.gz/locationid={s}/year={d:%Y}/month={d:%m}/location-{s}-{d:%Y%m%d}.csv.gz"
        for s in site_list
        for d in d_idx
    ]


def open_openaq_aws(
    files: str | list[str],
    *,
    wide_fmt: bool = False,
    harmonize_units: bool = True,
    dates=None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read OpenAQ AWS Open Data `.csv` / `.csv.gz` (or OpenAQ v2/v3 CSV) files into CF-1.12 `timeSeries`."""
    from . import _core

    payload = _core.read_openaq_aws_csv(
        _as_list(files),
        orthogonal=bool(wide_fmt),
        harmonize_units=bool(harmonize_units),
        drange_ns=_dates_to_inclusive_ns(dates),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = _epa_payload_to_ds(payload, "Read OpenAQ AWS archive CSV/GZ files via Rust core.")
    return _finalize_return(ds, as_xarray)


def open_openaq(
    files: str | list[str],
    *,
    wide_fmt: bool = True,
    harmonize_units: bool = True,
    dates=None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Unified OpenAQ reader dispatching automatically between REST `.json` and AWS `.csv`/`.csv.gz`."""
    flist = _as_list(files)
    json_extensions = (".json", ".json.gz", ".ndjson", ".ndjson.gz", ".jsonl", ".jsonl.gz")
    if flist and all(
        _filename(f).lower().endswith(json_extensions)
        or ("://" in f and "/measurements" in _filename(f))
        for f in flist
    ):
        return open_openaq_json(flist, tolerate=tolerate, as_xarray=as_xarray, _opener=_opener)
    return open_openaq_aws(
        flist,
        wide_fmt=wide_fmt,
        harmonize_units=harmonize_units,
        dates=dates,
        tolerate=tolerate,
        as_xarray=as_xarray,
        _opener=_opener,
    )


def open_crn(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read NOAA USCRN (`hourly02`, `daily01`, `subhourly01`) whitespace files into CF-1.12 `timeSeries`."""
    from . import _core

    payload = _core.read_crn(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units={
            "t_calc": "degC",
            "t_hr_avg": "degC",
            "p_calc": "mm",
            "solarad": "W m-2",
            "rh_hr_avg": "%",
        },
        history_msg="Read NOAA USCRN files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_ameriflux(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read AmeriFlux / FLUXNET BASE CSV files into CF-1.12 `timeSeries`."""
    from . import _core

    payload = _core.read_ameriflux(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        history_msg="Read AmeriFlux BASE CSV files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_ndbc(
    files: str | list[str],
    *,
    stations_df: pd.DataFrame | None = None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read NOAA NDBC stdmet buoy `.txt` / `.txt.gz` files into CF-1.12 `timeSeries`."""
    from . import _core

    payload = _core.read_ndbc(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        units={
            "wind_direction": "deg",
            "wind_speed": "m/s",
            "wind_gust": "m/s",
            "wave_height": "m",
            "air_pressure": "hPa",
            "air_temperature": "degC",
            "sea_surface_temperature": "degC",
            "dew_point_temperature": "degC",
        },
        history_msg="Read NOAA NDBC buoy files via Rust core.",
    )
    if stations_df is not None and not stations_df.empty:
        meta = stations_df.drop_duplicates(subset=["siteid"]).set_index("siteid")
        sids = list(ds["siteid"].values)
        lats = np.array(
            [float(meta.loc[s, "latitude"]) if s in meta.index else np.nan for s in sids]
        )
        lons = np.array(
            [float(meta.loc[s, "longitude"]) if s in meta.index else np.nan for s in sids]
        )
        ds = ds.assign_coords(
            latitude=("site", lats, {"standard_name": "latitude", "units": "degrees_north"}),
            longitude=("site", lons, {"standard_name": "longitude", "units": "degrees_east"}),
        )
    return _finalize_return(ds, as_xarray)


def open_improve(
    files: str | list[str],
    *,
    wide_fmt: bool = True,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read IMPROVE Aerosol CIRA/FED ASCII/CSV files (long or wide) into CF-1.12 `timeSeries`."""
    from . import _core

    payload = _core.read_improve(
        _as_list(files),
        orthogonal=bool(wide_fmt),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = _epa_payload_to_ds(payload, "Read IMPROVE Aerosol ASCII/CSV files via Rust core.")
    return _finalize_return(ds, as_xarray)


def open_nadp(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read NADP (NTN/MDN/AMoN) CSV deposition files into CF-1.12 `timeSeries`."""
    from . import _core

    payload = _core.read_nadp(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    ds = orthogonal_payload_to_dataset(
        payload,
        history_msg="Read NADP deposition CSV files via Rust core.",
    )
    return _finalize_return(ds, as_xarray)


def open_gml_ozonesonde(
    files: str | list[str],
    *,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Read NOAA GML / SHADOZ `l100` & `.dat` ozonesonde profiles into CF-1.12 `timeSeriesProfile`."""
    from . import _core

    raw = _core.read_gml_ozonesonde(
        _as_list(files),
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )
    units = {
        "press": "hPa",
        "altitude": "km",
        "theta": "K",
        "temp": "degC",
        "ftempv": "degC",
        "rh": "%",
        "o3_mpa": "mPa",
        "o3_mixing_ratio": "ppmv",
        "o3_int": "atm-cm",
        "ptemp": "degC",
        "o3_nd": "10^11 cm-3",
        "o3_res": "DU",
        "o3_uncert": "%",
    }
    coords = {
        "siteid": ("site", np.asarray(raw["site_ids"], dtype=object), {"cf_role": "timeseries_id"}),
        "latitude": (
            "site",
            raw["site_lat"],
            {"standard_name": "latitude", "units": "degrees_north"},
        ),
        "longitude": (
            "site",
            raw["site_lon"],
            {"standard_name": "longitude", "units": "degrees_east"},
        ),
        "profile_id": (
            "profile",
            np.asarray(raw["profile_ids"], dtype=object),
            {"cf_role": "profile_id"},
        ),
        "launch_time": ("profile", raw["launch_times_ns"].astype("datetime64[ns]")),
    }
    data_vars = {
        "station_index": (("profile",), raw["station_index"], {"instance_dimension": "site"}),
        "row_size": (("profile",), raw["row_size"], {"sample_dimension": "obs"}),
    }
    for name, arr in raw["vars"].items():
        attrs = {"coordinates": "launch_time latitude longitude"}
        if name in units:
            attrs["units"] = units[name]
        data_vars[name] = (("obs",), arr, attrs)

    ds = xr.Dataset(
        data_vars=data_vars,
        coords=coords,
        attrs={"Conventions": "CF-1.12", "featureType": "timeSeriesProfile"},
    )
    ds = record_skipped_inputs(ds, raw.get("skipped"))
    ds = update_history(ds, "Read NOAA GML ozonesonde vertical profiles via Rust core.")
    return _finalize_return(ds, as_xarray)


# Local input formats exposed by this companion package.
SUPPORTED_NATIVE_READERS: dict[str, tuple[str, str]] = {
    "airnow": ("timeSeries", "open_airnow"),
    "aqs": ("timeSeries", "open_aqs"),
    "cems": ("timeSeries", "open_cems"),
    "openaq": ("timeSeries", "open_openaq"),
    "openaq_v2": ("timeSeries", "open_openaq"),
    "openaq_aws": ("timeSeries", "open_openaq_aws"),
    "pams": ("timeSeries", "open_pams"),
    "aeronet": ("timeSeries", "open_aeronet"),
    "skynet": ("timeSeries", "open_skynet"),
    "ghcnh": ("timeSeries", "open_ghcnh"),
    "ish": ("timeSeries", "open_ish"),
    "ish_lite": ("timeSeries", "open_ish_lite"),
    "surfrad": ("timeSeries", "open_surfrad"),
    "solrad": ("timeSeries", "open_solrad"),
    "crn": ("timeSeries", "open_crn"),
    "ndbc": ("timeSeries", "open_ndbc"),
    "ameriflux": ("timeSeries", "open_ameriflux"),
    "improve": ("timeSeries", "open_improve"),
    "nadp": ("timeSeries", "open_nadp"),
    "actris": ("timeSeries", "open_actris"),
    "pandora_txt": ("timeSeries", "open_pandora_txt"),
    "igra2": ("timeSeriesProfile", "open_igra2"),
    "gml_ozonesonde": ("timeSeriesProfile", "open_gml_ozonesonde"),
    "hytraj": ("trajectory", "open_hytraj"),
    "icartt": ("trajectory", "open_icartt"),
    "pardump": ("trajectory", "open_pardump"),
    "hysplit": ("gridded_4d", "open_hysplit_cdump"),
}


def interp_aeronet_aod(
    source_wvs: np.ndarray | list[float],
    aod_2d: np.ndarray,
    target_wvs: np.ndarray | list[float],
    *,
    tension: float = 0.0,
) -> np.ndarray:
    """Interpolate AERONET AOD spectra across wavelengths without external pytspack."""
    from . import _core

    return _core.tspack_interp_2d(
        np.ascontiguousarray(source_wvs, dtype=np.float64),
        np.ascontiguousarray(aod_2d, dtype=np.float64),
        np.ascontiguousarray(target_wvs, dtype=np.float64),
        tension=tension,
    )


def add_angstrom_exponent(
    ds: xr.Dataset,
    wv1: float = 440.0,
    wv2: float = 870.0,
    aod1_name: str | None = None,
    aod2_name: str | None = None,
    output_name: str | None = None,
) -> xr.Dataset:
    """Calculate Angstrom Exponent AE = -log(AOD1 / AOD2) / log(WV1 / WV2) lazily."""
    aod1_name = aod1_name or f"aod_{int(wv1)}nm"
    aod2_name = aod2_name or f"aod_{int(wv2)}nm"
    output_name = output_name or f"{int(wv1)}-{int(wv2)}_angstrom_exponent"
    if aod1_name not in ds.variables or aod2_name not in ds.variables:
        return ds

    def _ae(a1, a2):
        a1 = np.where(a1 > 0, a1, np.nan)
        a2 = np.where(a2 > 0, a2, np.nan)
        return -np.log(a1 / a2) / np.log(wv1 / wv2)

    ds[output_name] = xr.apply_ufunc(
        _ae, ds[aod1_name], ds[aod2_name], dask="parallelized", output_dtypes=[float]
    )
    ds[output_name].attrs.update(
        {
            "units": "1",
            "long_name": f"Angstrom Exponent ({wv1}-{wv2}nm)",
            "description": f"Calculated from {aod1_name} and {aod2_name}.",
        }
    )
    return update_history(ds, f"Calculated Angstrom Exponent {output_name}.")


def add_aod_at_wavelength(
    ds: xr.Dataset,
    target_wv: float = 550.0,
    base_wv: float = 500.0,
    ae_name: str = "440-870_angstrom_exponent",
    base_aod_name: str | None = None,
    output_name: str | None = None,
) -> xr.Dataset:
    """Estimate AOD at target_wv using Angstrom power law AOD_base * (target_wv / base_wv)^(-AE)."""
    base_aod_name = base_aod_name or f"aod_{int(base_wv)}nm"
    output_name = output_name or f"aod_{int(target_wv)}nm"
    if base_aod_name not in ds.variables or ae_name not in ds.variables:
        return ds

    ds[output_name] = xr.apply_ufunc(
        lambda a_base, ae: a_base * (target_wv / base_wv) ** (-ae),
        ds[base_aod_name],
        ds[ae_name],
        dask="parallelized",
        output_dtypes=[float],
    )
    ds[output_name].attrs.update(
        {
            "units": "1",
            "long_name": f"Aerosol Optical Depth at {target_wv}nm",
            "description": f"Estimated from {base_aod_name} and {ae_name} using Angstrom power law.",
        }
    )
    return update_history(ds, f"Estimated AOD at {target_wv}nm ({output_name}).")


def build_aeronet_urls(
    dates,
    *,
    product: str = "AOD15",
    inv_type: str | None = None,
    daily: bool = False,
    lunar: bool = False,
    siteid: str | None = None,
    latlonbox: list[float] | tuple[float, float, float, float] | None = None,
    n_chunks: int | None = None,
) -> list[str]:
    """Construct NASA GSFC AERONET Version 3 Web Service URLs (`print_web_data_v3` / `inv_v3`)."""
    d_idx = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates)))
    if d_idx.empty:
        return []
    max_d = d_idx.max()
    if max_d == max_d.floor("D") and bool((d_idx == d_idx.floor("D")).all()):
        end_bound = max_d.floor("D") + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
        s = d_idx.to_series()
        s.iloc[d_idx.argmax()] = end_bound
        d_idx = pd.DatetimeIndex(s)

    valid_noninv = ("AOD10", "AOD15", "AOD20", "SDA10", "SDA15", "SDA20", "TOT10", "TOT15", "TOT20")
    valid_inv_prod = ("SIZ", "RIN", "CAD", "VOL", "TAB", "AOD", "SSA", "ASY", "FRC", "LID", "FLX")
    valid_inv_type = ("ALM15", "ALM20", "HYB15", "HYB20")

    prod_u = product.upper()
    if inv_type is None:
        if prod_u not in valid_noninv:
            raise ValueError(f"invalid product {prod_u!r}")
        base_url = "https://aeronet.gsfc.nasa.gov/cgi-bin/print_web_data_v3?"
        inv_part = ""
        prod_part = f"&{prod_u}=1"
    elif inv_type in valid_inv_type:
        if prod_u not in valid_inv_prod:
            raise ValueError(f"invalid product {prod_u!r}")
        base_url = "https://aeronet.gsfc.nasa.gov/cgi-bin/print_web_data_inv_v3?"
        inv_part = f"&{inv_type}=1"
        prod_part = f"&product={prod_u}"
    else:
        raise ValueError(f"invalid inv_type: {inv_type!r}")

    avg_part = f"&AVG={20 if daily else 10}"
    lunar_part = f"&lunar_merge={1 if lunar else 0}"
    if siteid is not None:
        loc_part = f"&site={siteid}"
    elif latlonbox is not None:
        lat1, lon1, lat2, lon2 = (float(x) for x in latlonbox)
        loc_part = f"&lat1={lat1}&lat2={lat2}&lon1={lon1}&lon2={lon2}"
    else:
        loc_part = ""

    def _one(d1, d2) -> str:
        q = (
            f"year={d1:%Y}&month={d1:%m}&day={d1:%d}&hour={d1:%H}"
            f"&year2={d2:%Y}&month2={d2:%m}&day2={d2:%d}&hour2={d2:%H}"
        )
        return f"{base_url}{q}{prod_part}{avg_part}{lunar_part}{inv_part}{loc_part}&if_no_html=1"

    min_d, max_d = d_idx.min(), d_idx.max()
    if n_chunks is None or n_chunks <= 1 or (max_d - min_d).total_seconds() == 0:
        return [_one(min_d, max_d)]

    ts = np.linspace(min_d.timestamp(), max_d.timestamp(), max(1, int(n_chunks)) + 1)
    bounds = sorted({pd.to_datetime(t, unit="s") for t in ts})
    return [_one(bounds[i], bounds[i + 1]) for i in range(len(bounds) - 1)]


def open_aeronet(
    files: str | list[str],
    *,
    representation: Literal["ragged", "orthogonal"] = "ragged",
    expand2d: bool | None = None,
    interp_to_aod_values: list[float] | np.ndarray | None = None,
    tension: float = 0.0,
    detect_dust: bool = False,
    add_diagnostics: bool = False,
    freq: str | None = None,
    dates=None,
    latlonbox: tuple[float, float, float, float] | list[float] | None = None,
    siteid: str | list[str] | None = None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Open AERONET V3 Direct-Sun or Inversion files natively via Rust into CF-1.12 `timeSeries`.

    Defaults to `representation="ragged"` (`("site", "obs")` contiguous ragged array) because
    sun-photometers sample at irregular solar/lunar timestamps across sites, avoiding 99% `NaN`
    padding. Pass `representation="orthogonal"` (or `expand2d=True` / `freq="1h"`) for a dense
    2D `("time", "site")` matrix.
    """
    from . import _core

    use_orth = (
        expand2d if expand2d is not None else (representation == "orthogonal" or freq is not None)
    )

    drange_ns = None
    if dates is not None:
        d_idx = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates)))
        t0 = int(d_idx.min().value)
        max_d = d_idx.max()
        if max_d == max_d.floor("D") and bool((d_idx == d_idx.floor("D")).all()):
            max_d = max_d + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1)
        t1 = int(max_d.value)
        drange_ns = (t0, t1)

    bbox = tuple(float(x) for x in latlonbox) if latlonbox is not None else None
    site_list = (
        ([siteid] if isinstance(siteid, str) else list(siteid)) if siteid is not None else None
    )
    interp_list = (
        [float(x) for x in interp_to_aod_values] if interp_to_aod_values is not None else None
    )

    payload = _core.read_aeronet(
        _as_list(files),
        orthogonal=bool(use_orth),
        interp_wvs=interp_list,
        tension=tension,
        detect_dust=detect_dust,
        drange_ns=drange_ns,
        bbox=bbox,
        siteids=site_list,
        tolerate_input=_parse_tolerate(tolerate),
        opener=_opener,
    )

    if payload["representation"] == "orthogonal":
        ds = orthogonal_payload_to_dataset(
            payload,
            history_msg="Read AERONET V3 data into CF-1.12 orthogonal timeSeries via Rust core.",
        )
    else:
        ds = ragged_payload_to_dataset(
            payload,
            feature_type="timeSeries",
            history_msg="Read AERONET V3 data into CF-1.12 ragged timeSeries via Rust core.",
        )

    if payload.get("info"):
        ds.attrs["info"] = payload["info"]

    if detect_dust and "dust" in ds.data_vars:
        ds["dust"] = ds["dust"] > 0.5

    if freq is not None and "time" in ds.sizes:
        # Preserve 1D ('site',) station coordinates across time resampling
        site_coords = {c: ds.coords[c] for c in ds.coords if ds.coords[c].dims == ("site",)}
        ds = ds.sortby("time").resample(time=freq).mean()
        ds = ds.assign_coords(site_coords)
        ds.attrs["Conventions"] = "CF-1.12"
        ds.attrs["featureType"] = "timeSeries"
        ds = update_history(ds, f"Resampled AERONET timeSeries to {freq}.")

    if interp_list is not None:
        ds = update_history(
            ds, f"Interpolated AOD to new wavelengths via Rust TSPACK: {interp_list}"
        )

    if add_diagnostics:
        if "aod_500nm" in ds.variables and "440-870_angstrom_exponent" in ds.variables:
            ds = add_aod_at_wavelength(ds, target_wv=550.0, base_wv=500.0)
        elif all(v in ds.variables for v in ("aod_500nm", "aod_440nm", "aod_870nm")):
            ds = add_angstrom_exponent(ds, wv1=440.0, wv2=870.0)
            ds = add_aod_at_wavelength(ds, target_wv=550.0, base_wv=500.0)

    return _finalize_return(ds, as_xarray)


GHCNH_BUCKET = "noaa-ghcnh-pds"
GHCNH_DEFAULT_VARIABLES = (
    "temperature",
    "dew_point_temperature",
    "sea_level_pressure",
    "station_level_pressure",
    "wind_speed",
    "wind_direction",
    "relative_humidity",
)
GHCNH_VARIABLE_UNITS = {
    "temperature": "degC",
    "dew_point_temperature": "degC",
    "sea_level_pressure": "hPa",
    "station_level_pressure": "hPa",
    "wind_speed": "m/s",
    "wind_direction": "degrees",
    "relative_humidity": "%",
    "precipitation": "mm",
}


def _read_station_id_file(path: str, opener=None) -> list[str]:
    import pathlib

    if opener and "://" in path:
        with opener(path) as stream:
            text = stream.read().decode("utf-8")
    else:
        text = pathlib.Path(path).read_text(encoding="utf-8")
    ids = []
    for line in text.splitlines():
        tok = line.split("#", 1)[0].strip()
        if tok:
            ids.append(tok)
    if not ids:
        raise ValueError(f"Station file {path!r} contains no station IDs.")
    return ids


def read_ghcnh_station_list(
    path: str,
    *,
    siteid: str | list[str] | None = None,
    stations_file: str | None = None,
    box: list[float] | tuple[float, float, float, float] | None = None,
    country: str | list[str] | None = None,
    state: str | list[str] | None = None,
    _opener=None,
) -> pd.DataFrame:
    """Read and optionally subset NOAA `ghcnh-station-list.csv` in Rust."""
    from . import _core

    merged_ids: list[str] = []
    if siteid is not None:
        merged_ids.extend([siteid] if isinstance(siteid, str) else list(siteid))
    if stations_file is not None:
        merged_ids.extend(_read_station_id_file(stations_file, _opener))
    site_arg = list(dict.fromkeys(merged_ids)) if merged_ids else None

    bbox_arg = tuple(float(x) for x in box) if box is not None else None
    country_arg = (
        ([country] if isinstance(country, str) else list(country)) if country is not None else None
    )
    state_arg = ([state] if isinstance(state, str) else list(state)) if state is not None else None

    tbl = _core.read_ghcnh_station_list(
        path,
        siteids=site_arg,
        bbox=bbox_arg,
        countries=country_arg,
        states=state_arg,
        opener=_opener,
    )
    return pd.DataFrame(
        {
            "siteid": pd.Series(tbl["site_ids"], dtype=object),
            "latitude": tbl["latitude"],
            "longitude": tbl["longitude"],
            "elevation": tbl["elevation"],
            "state": pd.Series(tbl["state"], dtype=object),
            "country": pd.Series(tbl["country"], dtype=object),
            "station_name": pd.Series(tbl["station_name"], dtype=object),
        }
    )


def build_ghcnh_urls(
    dates,
    sites: pd.DataFrame | list[str] | str,
    *,
    layout: Literal["parquet", "psv"] = "parquet",
) -> list[str]:
    """Build AWS Open Data `s3://noaa-ghcnh-pds` station-year URLs for `parquet` or `psv` layout."""
    if layout not in ("parquet", "psv"):
        raise ValueError(f"layout must be 'parquet' or 'psv', got {layout!r}")
    if isinstance(dates, slice):
        d_idx = pd.date_range(pd.Timestamp(dates.start), pd.Timestamp(dates.stop), freq="D")
    elif isinstance(dates, str | pd.Timestamp) or not hasattr(dates, "__iter__"):
        d_idx = pd.DatetimeIndex([pd.Timestamp(dates)])
    else:
        d_idx = pd.DatetimeIndex(pd.to_datetime(list(dates)))

    if isinstance(sites, pd.DataFrame):
        ids = sites["siteid"].astype(str).tolist()
    elif isinstance(sites, str):
        ids = [sites]
    else:
        ids = [str(s) for s in sites]

    years = sorted({int(y) for y in d_idx.year})
    ext = "parquet" if layout == "parquet" else "psv"
    return [
        f"s3://{GHCNH_BUCKET}/hourly/access/by-year/{year}/{layout}/GHCNh_{sid}_{year}.{ext}"
        for sid in ids
        for year in years
    ]


def _normalize_ghcnh_drange_ns(dates) -> tuple[int, int] | None:
    if dates is None:
        return None
    if isinstance(dates, slice):
        d_idx = pd.date_range(pd.Timestamp(dates.start), pd.Timestamp(dates.stop), freq="D")
    elif isinstance(dates, str | pd.Timestamp) or not hasattr(dates, "__iter__"):
        d_idx = pd.DatetimeIndex([pd.Timestamp(dates)])
    else:
        d_idx = pd.DatetimeIndex(pd.to_datetime(list(dates)))
    start = d_idx.min().normalize()
    end = d_idx.max().normalize() + pd.Timedelta(days=1)
    return (int(start.value), int(end.value))


def open_ghcnh(
    files: str | list[str],
    *,
    variables: list[str] | tuple[str, ...] | None = None,
    quality_filter: bool = True,
    wide_fmt: bool = True,
    representation: Literal["orthogonal", "ragged"] | None = None,
    dates=None,
    siteid: str | list[str] | None = None,
    stations_file: str | None = None,
    box: list[float] | tuple[float, float, float, float] | None = None,
    tolerate: str | bool | None = None,
    as_xarray: bool = True,
    _opener=None,
) -> xr.Dataset | pd.DataFrame:
    """Open NOAA GHCNh `.psv`/`.psv.gz`/`.psv.zip` or `.parquet` files into CF-1.12 `timeSeries`.

    - **PSV files (`.psv`, `.psv.gz`, `.psv.zip`):** Stream-parsed directly in Rust (`read_ghcnh_psv`)
      with zero Pandas overhead, pushing down `variables`, `{var}_Quality_Code` NaN-masking,
      half-open `[min(dates), max(dates) + 1 day)` trimming, `siteid`/`stations_file`, and `box`.
    - **Parquet files (`.parquet`):** Column-projected read (`STATION`, `DATE`, `LATITUDE`,
      `LONGITUDE`, `ELEVATION`, `variables`, and `{var}_Quality_Code`), quality-masked, and scattered
      directly into CF-1.12 `timeSeries` via zero-copy factorized Rust FFI (`dataframe_or_dataset_to_cf_dsg`).
    """
    from . import _core
    from .cf_dsg import dataframe_or_dataset_to_cf_dsg

    file_list = _as_list(files)
    if not file_list:
        raise ValueError("GHCNh files list must not be empty")

    var_list = list(variables) if variables is not None else list(GHCNH_DEFAULT_VARIABLES)
    use_orth = (representation == "orthogonal") if representation is not None else bool(wide_fmt)
    drange_ns = _normalize_ghcnh_drange_ns(dates)
    bbox = tuple(float(x) for x in box) if box is not None else None

    merged_ids: list[str] = []
    if siteid is not None:
        merged_ids.extend([siteid] if isinstance(siteid, str) else list(siteid))
    if stations_file is not None:
        merged_ids.extend(_read_station_id_file(stations_file, _opener))
    site_filter = list(dict.fromkeys(merged_ids)) if merged_ids else None
    tol = _parse_tolerate(tolerate)

    parquet = [_filename(path).lower().endswith(".parquet") for path in file_list]
    if any(parquet) and not all(parquet):
        raise ValueError("Load GHCNh Parquet and PSV files in separate calls")

    if not all(parquet):
        payload = _core.read_ghcnh_psv(
            file_list,
            variables=var_list,
            quality_filter=bool(quality_filter),
            orthogonal=use_orth,
            drange_ns=drange_ns,
            bbox=bbox,
            siteids=site_filter,
            tolerate_input=tol,
            opener=_opener,
        )
        if payload["representation"] == "orthogonal":
            ds = orthogonal_payload_to_dataset(
                payload,
                units=GHCNH_VARIABLE_UNITS,
                history_msg=f"Read GHCNh PSV station observations ({len(file_list)} input(s)) via Rust core.",
            )
        else:
            ds = ragged_payload_to_dataset(
                payload,
                feature_type="timeSeries",
                units=GHCNH_VARIABLE_UNITS,
                history_msg=f"Read GHCNh PSV station observations ({len(file_list)} input(s)) via Rust core.",
            )
        ds.attrs["ghcnh_quality_filter"] = bool(quality_filter)
        return _finalize_return(ds, as_xarray)

    # Parquet branch: column-projected read -> quality mask -> Rust factorized CF-1.12 DSG scatter
    meta_cols = ["STATION", "DATE", "LATITUDE", "LONGITUDE", "ELEVATION"]
    qc_cols = [f"{v}_Quality_Code" for v in var_list]
    wanted = meta_cols + var_list + qc_cols

    frames = []
    skipped: list[tuple[str, str]] = []
    first_err: Exception | None = None

    for path in file_list:
        try:
            import pyarrow.parquet as pq

            opened = _opener(path) if _opener and "://" in path else nullcontext(path)
            with opened as source:
                parquet_file = pq.ParquetFile(source)
                schema_names = set(parquet_file.schema_arrow.names)
                df_part = parquet_file.read(
                    columns=[c for c in wanted if c in schema_names]
                ).to_pandas()

            if df_part.empty:
                raise _core.MalformedInputError(f"{path}: empty GHCNh Parquet file")
            frames.append(df_part)
        except Exception as exc:
            if not tol:
                raise
            if first_err is None:
                first_err = exc
            skipped.append((str(path), str(exc)))

    if not frames:
        raise first_err or _core.MalformedInputError(
            f"{file_list[0]}: no valid GHCNh Parquet inputs"
        )

    df = pd.concat(frames, ignore_index=True)
    df = df.rename(
        columns={
            "STATION": "siteid",
            "DATE": "time",
            "LATITUDE": "latitude",
            "LONGITUDE": "longitude",
            "ELEVATION": "elevation",
        }
    )
    df["time"] = pd.to_datetime(df["time"])
    for c in ("latitude", "longitude", "elevation"):
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")

    if site_filter is not None:
        df = df[df["siteid"].astype(str).isin(site_filter)]
    if bbox is not None:
        latmin, lonmin, latmax, lonmax = bbox
        df = df[
            (df["latitude"] >= latmin)
            & (df["latitude"] <= latmax)
            & (df["longitude"] >= lonmin)
            & (df["longitude"] <= lonmax)
        ]
    if drange_ns is not None:
        t0_ts = pd.Timestamp(drange_ns[0], unit="ns")
        t1_ts = pd.Timestamp(drange_ns[1], unit="ns")
        df = df[(df["time"] >= t0_ts) & (df["time"] < t1_ts)]

    if quality_filter:
        for v in var_list:
            qc = f"{v}_Quality_Code"
            if v in df.columns and qc in df.columns:
                flagged = df[qc].notna() & (df[qc].astype(str).str.strip() != "")
                df.loc[flagged, v] = np.nan

    df = df.drop(columns=[c for c in qc_cols if c in df.columns])
    for v in var_list:
        if v in df.columns:
            df[v] = pd.to_numeric(df[v], errors="coerce")

    if df.empty:
        raise _core.MalformedInputError(
            f"{file_list[0]}: GHCNh Parquet inputs contained no matching records"
        )

    rep: Literal["orthogonal", "ragged"] = "orthogonal" if use_orth else "ragged"
    ds = dataframe_or_dataset_to_cf_dsg(
        df, feature_type="timeSeries", representation=rep, pivot=False
    )
    for var, unit in GHCNH_VARIABLE_UNITS.items():
        if var in ds.data_vars:
            ds[var].attrs.setdefault("units", unit)
    ds.attrs["ghcnh_quality_filter"] = bool(quality_filter)
    ds = record_skipped_inputs(ds, skipped or None)
    ds = update_history(
        ds, f"Read GHCNh Parquet station observations ({len(frames)} file(s)) via Rust CF-DSG core."
    )
    return _finalize_return(ds, as_xarray)
