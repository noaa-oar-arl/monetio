"""Harmonization must not discard per-sample forecast valid times."""

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from monetio.readers.ncep_pds import NCEPPDSReader


def _forecast_dataset():
    """Layout produced by per-file promotion + nested concat along time."""
    times = pd.date_range("2025-08-01", periods=2, freq="3h")
    coords = {
        "time": times,
        "valid_time": (("time",), times.values, {"standard_name": "time"}),
        "forecast_reference_time": (
            ("time",),
            np.array(["2025-08-01", "2025-08-01"], dtype="datetime64[ns]"),
            {"standard_name": "forecast_reference_time"},
        ),
        "lead_time": (
            ("time",),
            np.array([0, 3], dtype="timedelta64[h]"),
            {"standard_name": "forecast_period"},
        ),
    }
    return xr.Dataset({"value": (("time",), [1.0, 2.0])}, coords=coords)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Known bug: harmonize() drops valid_time unconditionally when a time "
        "coordinate exists, even when valid_time is dimensional (per-sample "
        "forecast valid times). Fixing it requires distinguishing redundant "
        "scalar aliases from per-sample valid times; until then the strict "
        "xfail documents the gap and will flag the fix as XPASS."
    ),
)
def test_harmonize_keeps_dimensional_valid_time():
    """A per-sample valid_time survives even when a scalar time alias exists."""
    ds = _forecast_dataset()
    ds = ds.assign_coords(validDate=np.datetime64("2025-08-01"))
    ds["validDate"].attrs["standard_name"] = "time"

    result = NCEPPDSReader().harmonize(ds)

    assert "valid_time" in result.coords
    assert result["valid_time"].dims == ("time",)
    np.testing.assert_array_equal(
        result["valid_time"].values, pd.date_range("2025-08-01", periods=2, freq="3h").values
    )


def test_harmonize_drops_scalar_valid_time_alias():
    """A redundant scalar valid_time is still dropped when time exists."""
    ds = xr.Dataset(
        {"value": ("time", [1.0, 2.0])},
        coords={"time": pd.date_range("2025-08-01", periods=2, freq="3h")},
    )
    ds = ds.assign_coords(valid_time=np.datetime64("2025-08-01"))

    result = NCEPPDSReader().harmonize(ds)

    assert "valid_time" not in result.variables
    assert "time" in result.coords
