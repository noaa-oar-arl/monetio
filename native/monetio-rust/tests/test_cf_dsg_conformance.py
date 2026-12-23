import subprocess
import sys

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from monetio_rust.cf_dsg import dataframe_or_dataset_to_cf_dsg, validate_cf_dsg


def test_timestamp_units_and_unaligned_ffi_input():
    from monetio_rust import _core

    times = np.array(["2024-01-01", "2024-01-02"], dtype="datetime64[us]")
    frame = pd.DataFrame({"time": times, "siteid": ["A", "A"], "value": [1.0, 2.0]})
    actual = dataframe_or_dataset_to_cf_dsg(frame)
    np.testing.assert_array_equal(actual.time.values, times.astype("datetime64[ns]"))
    misaligned = np.ndarray(2, dtype=np.int64, buffer=bytearray(17), offset=1)
    with pytest.raises(ValueError, match="aligned"):
        _core.build_cf_timeseries_indexed(misaligned, np.zeros(2, dtype=np.uint32), ["A"])


def test_lazy_import_does_not_load_core():
    code = (
        "import sys, monetio_rust; "
        "assert 'monetio_rust._core' not in sys.modules; "
        "assert 'xarray' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_long_dataframe_to_orthogonal_and_ragged_cf_timeseries_preserves_units():
    df = pd.DataFrame(
        {
            "time": pd.to_datetime(
                ["2024-06-01 00:00", "2024-06-01 00:00", "2024-06-01 01:00", "2024-06-01 01:00"]
            ),
            "siteid": ["S02", "S01", "S01", "S02"],
            "latitude": [39.0, 38.5, 38.5, 39.0],
            "longitude": [-77.0, -76.5, -76.5, -77.0],
            "variable": ["OZONE", "OZONE", "PM2.5", "OZONE"],
            "obs": [44.0, 38.0, 11.2, 46.5],
            "units": ["ppb", "ppb", "ug/m3", "ppb"],
        }
    )
    ds = dataframe_or_dataset_to_cf_dsg(df, feature_type="timeSeries", representation="orthogonal")
    validate_cf_dsg(ds, "timeSeries")

    assert dict(ds.sizes) == {"time": 2, "site": 2}
    assert list(ds["siteid"].values) == ["S01", "S02"]
    assert ds["OZONE"].attrs["units"] == "ppb"
    assert ds["PM2.5"].attrs["units"] == "ug/m3"
    assert np.isclose(ds["OZONE"].isel(site=0).sel(time="2024-06-01 00:00").item(), 38.0)
    assert np.isnan(ds["OZONE"].isel(site=0).sel(time="2024-06-01 01:00").item())
    assert np.isclose(ds["PM2.5"].isel(site=0).sel(time="2024-06-01 01:00").item(), 11.2)
    assert np.allclose(ds["latitude"].values, [38.5, 39.0])

    # Ragged timeSeries MUST keep latitude/longitude on ('site',) per CF-1.12 §9.3.1
    wide_df = pd.DataFrame(
        {
            "time": pd.to_datetime(["2024-06-01 00:05", "2024-06-01 00:17", "2024-06-01 00:42"]),
            "siteid": ["S02", "S01", "S02"],
            "latitude": [39.0, 38.5, 39.0],
            "longitude": [-77.0, -76.5, -77.0],
            "aod_500nm": [0.12, 0.25, 0.14],
        }
    )
    ds_rag = dataframe_or_dataset_to_cf_dsg(
        wide_df, feature_type="timeSeries", representation="ragged"
    )
    validate_cf_dsg(ds_rag, "timeSeries")
    assert ds_rag["latitude"].dims == ("site",)
    assert list(ds_rag["row_size"].values) == [1, 2]


def test_netcdf_dataset_fast_path_no_dataframe_roundtrip():
    src = xr.Dataset(
        data_vars={"xco2": (("obs",), np.array([420.1, 421.3]), {"units": "ppm"})},
        coords={
            "time": ("obs", pd.to_datetime(["2024-01-01 12:00", "2024-01-01 13:00"])),
            "siteid": ("obs", np.array(["parkfalls01", "parkfalls01"], dtype=object)),
            "latitude": ("obs", np.array([45.945, 45.945])),
            "longitude": ("obs", np.array([-90.273, -90.273])),
        },
    )
    ds = dataframe_or_dataset_to_cf_dsg(src, feature_type="timeSeries", representation="orthogonal")
    validate_cf_dsg(ds, "timeSeries")
    assert ds["xco2"].shape == (2, 1)
    assert ds["xco2"].attrs["units"] == "ppm"
    assert np.allclose(ds["xco2"].values[:, 0], [420.1, 421.3])


def test_long_dataframe_to_coalesced_ragged_cf_timeseries_and_dataframe_roundtrip():
    df = pd.DataFrame(
        {
            "time": pd.to_datetime(["2024-06-01 00:00", "2024-06-01 00:00", "2024-06-01 01:00"]),
            "siteid": ["S01", "S01", "S02"],
            "latitude": [38.5, 38.5, 39.0],
            "longitude": [-76.5, -76.5, -77.0],
            "variable": ["OZONE", "PM2.5", "OZONE"],
            "obs": [38.0, 11.2, 46.5],
            "units": ["ppb", "ug/m3", "ppb"],
        }
    )
    ds_rag = dataframe_or_dataset_to_cf_dsg(
        df, feature_type="timeSeries", representation="ragged", pivot=True
    )
    validate_cf_dsg(ds_rag, "timeSeries")
    # S01 at 00:00 has BOTH OZONE and PM2.5 -> coalesced onto 1 obs slot; total obs == 2!
    assert dict(ds_rag.sizes) == {"site": 2, "obs": 2}
    assert np.isclose(ds_rag["OZONE"].values[0], 38.0)
    assert np.isclose(ds_rag["PM2.5"].values[0], 11.2)
    assert ds_rag["OZONE"].attrs["units"] == "ppb"
