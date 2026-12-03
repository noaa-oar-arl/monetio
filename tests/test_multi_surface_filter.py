"""Multi-level GRIB filters must load through the native grib2io path.

grib2io's xarray backend keeps ``typeOfFirstFixedSurface`` as a scalar
coordinate, so asking for "2 m temperature and 10 m wind and surface pressure"
in one filter used to fail with ``filter to a single
typeOfFirstFixedSurface``. Remote sources (which prep downloads rather than
references virtually) always take that path, so the request has to be split per
level and merged.
"""

import pytest
import xarray as xr

from monetio.readers.drivers import _drop_surface_descriptor_coords, _multi_surface_filter_values


def test_multi_surface_filter_values_detects_several_levels():
    """A filter naming more than one level is reported for splitting."""
    assert _multi_surface_filter_values({"typeOfFirstFixedSurface": [103, 105, 1]}) == [103, 105, 1]
    assert _multi_surface_filter_values({"typeOfFirstFixedSurface": (103, 1)}) == [103, 1]


def test_multi_surface_filter_values_ignores_single_and_absent():
    """A single level, or no filter at all, needs no splitting."""
    assert _multi_surface_filter_values({"typeOfFirstFixedSurface": 103}) == []
    assert _multi_surface_filter_values({"typeOfFirstFixedSurface": [103]}) == []
    assert _multi_surface_filter_values({"shortName": ["TMP"]}) == []
    assert _multi_surface_filter_values(None) == []


def test_multi_surface_filter_values_deduplicates():
    """Repeated levels collapse so each level is loaded once."""
    assert _multi_surface_filter_values({"typeOfFirstFixedSurface": [1, 1, 103]}) == [1, 103]


def test_surface_descriptor_coords_are_dropped_before_merge():
    """Per-level scalar descriptors must not block the merge.

    The vertical location of each variable stays unambiguous from its own
    coordinate, so dropping the descriptors is safer than ``compat="override"``,
    which would attribute one level's value to the other.
    """
    part = xr.Dataset(
        {"TMP": (("y",), [280.0, 281.0])},
        coords={
            "y": [0, 1],
            "typeOfFirstFixedSurface": 103,
            "valueOfFirstFixedSurface": 2.0,
        },
    )
    cleaned = _drop_surface_descriptor_coords(part)
    assert "TMP" in cleaned
    assert "typeOfFirstFixedSurface" not in cleaned.coords
    assert "valueOfFirstFixedSurface" not in cleaned.coords


def test_per_level_parts_merge_into_one_dataset():
    """Splitting then merging yields one dataset with every variable.

    Mirrors what the loader does: each level contributes distinct variables, so
    the merge is lossless rather than a rename.
    """
    upper = _drop_surface_descriptor_coords(
        xr.Dataset({"TMP": (("y",), [280.0])}, coords={"y": [0], "typeOfFirstFixedSurface": 103})
    )
    surface = _drop_surface_descriptor_coords(
        xr.Dataset({"PRES": (("y",), [101000.0])}, coords={"y": [0], "typeOfFirstFixedSurface": 1})
    )
    merged = xr.merge([upper, surface], compat="no_conflicts", combine_attrs="override")
    assert set(merged.data_vars) == {"TMP", "PRES"}
    assert float(merged["TMP"].max()) == pytest.approx(280.0)
    assert float(merged["PRES"].min()) == pytest.approx(101000.0)


def test_conflicting_same_name_variables_raise_a_named_error():
    """A variable present at two levels is an error, not a silent overwrite."""
    first = xr.Dataset({"TMP": (("y",), [1.0])}, coords={"y": [0]})
    second = xr.Dataset({"TMP": (("y",), [2.0])}, coords={"y": [0]})
    with pytest.raises(ValueError, match="conflicting"):
        xr.merge([first, second], compat="no_conflicts")


# End-to-end evidence for this fix lives outside the unit suite: a real GEFS
# control-member load (s3, native path, filter `[103, 105, 1]`) previously raised
# "filter to a single typeOfFirstFixedSurface" and now returns
# temperature/dew_point_temperature/pressure/u_wind/v_wind/relative_humidity.
# Reproducing that in CI would require network access to noaa-gefs-pds.
