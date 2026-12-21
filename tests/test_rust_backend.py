"""Integration tests for the optional companion wheel."""

from inspect import signature
from pathlib import Path

import numpy as np
import pytest
import xarray as xr

import monetio
from monetio.readers.errors import (
    DependencyMissingError,
    MalformedInputError,
    OptionUnsupportedError,
)

DATA = Path(__file__).parent / "data"


def test_missing_companion_reports_install_command(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "monetio_rust", None)
    with pytest.raises(DependencyMissingError, match="pip install ./native/monetio-rust"):
        monetio.load("aeronet", files="local.txt", backend="rust")


@pytest.fixture
def native():
    return pytest.importorskip("monetio_rust._core")


def test_native_inventory_resolves_to_manifest_entries(native):
    from monetio_rust import binary_lazy, readers

    assert len(readers.SUPPORTED_NATIVE_READERS) == 27
    for source, (_, name) in readers.SUPPORTED_NATIVE_READERS.items():
        monetio.source_info("pandora" if source == "pandora_txt" else source)
        module = binary_lazy if source in {"hysplit", "pardump"} else readers
        assert "_opener" in signature(getattr(module, name)).parameters


def test_aeronet_sample_matches_python_observations(native):
    path = DATA / "aeronet-AOD15-example.txt"
    python = monetio.load("aeronet", files=str(path), as_xarray=False)
    rust = monetio.load(source="aeronet", files=path, backend="rust", as_xarray=False)
    for col in ("time", "siteid", "aod_500nm"):
        np.testing.assert_array_equal(rust[col], python[col])
    assert rust.attrs["Conventions"] == "CF-1.12"


def test_hysplit_eager_lazy_and_python_grid_values(native):
    path = DATA / "synthetic/hysplit/cdump_1.bin"
    python = monetio.load("hysplit", files=str(path), century=2000)
    rust = monetio.load("hysplit", files=path, backend="rust")
    lazy = monetio.load("hysplit", files=path, backend="rust", defer=True, chunks={"time": 1})
    assert lazy["O3"].chunks[0] == (1, 1)
    xr.testing.assert_equal(rust, lazy.compute())
    python = python.rename({name: name.strip() for name in python.data_vars})
    np.testing.assert_array_equal(rust["O3"], python["O3"])
    np.testing.assert_array_equal(rust["latitude"], python["latitude"])
    np.testing.assert_array_equal(rust["longitude"], python["longitude"])
    assert list(rust.z.values) == [100, 200]


def test_gml_ozonesonde_archive_matches_python(native):
    from monetio.readers.gml_ozonesonde import COL_INFO_L100, read_100m

    path = DATA / "samples/gml_ozonesonde/abl001_1967_04_27_16.l100"
    expected = read_100m(str(path))
    ds = monetio.load("gml_ozonesonde", files=path, backend="rust")

    assert dict(ds.sizes) == {"site": 1, "profile": 1, "obs": 271}
    assert ds.attrs["featureType"] == "timeSeriesProfile"
    np.testing.assert_array_equal(ds.row_size, [271])
    np.testing.assert_array_equal(ds.station_index, [0])
    np.testing.assert_array_equal(ds.launch_time, [np.datetime64("1967-04-27T16:33:00")])
    assert ds.siteid.item() == expected.siteid.iloc[0]
    assert ds.latitude.item() == expected.latitude.iloc[0]
    assert ds.longitude.item() == expected.longitude.iloc[0]
    names = {"o3_press": "o3_mpa", "o3": "o3_mixing_ratio"}
    for column in COL_INFO_L100:
        actual = ds[names.get(column.name, column.name)]
        np.testing.assert_allclose(actual, expected[column.name], rtol=0, atol=1e-12)
        if column.units:
            assert actual.attrs["units"] == column.units


def test_gml_ozonesonde_no_uncertainty_and_missing_time(native, tmp_path):
    from monetio.readers.gml_ozonesonde import read_100m

    original = DATA / "samples/gml_ozonesonde/abl001_1967_04_27_16.l100"
    lines = original.read_text().splitlines()
    heading = next(i for i, line in enumerate(lines) if line.startswith("Level"))
    lines[heading] = lines[heading].removesuffix("  O3 Uncert")
    lines[heading + 1] = lines[heading + 1].rsplit(maxsplit=1)[0]
    lines[heading + 2 :] = [
        line.rsplit(maxsplit=1)[0] for line in lines[heading + 2 :] if line.strip()
    ]
    lines = [line for line in lines if not line.startswith("Launch Date")]
    path = tmp_path / "no_uncertainty.l100"
    path.write_text("\n".join(lines) + "\n")

    expected = read_100m(str(path))
    ds = monetio.load("gml_ozonesonde", files=path, backend="rust")
    assert "o3_uncert" not in ds
    assert np.isnat(ds.launch_time.values[0])
    np.testing.assert_allclose(ds.o3_mpa, expected.o3_press)
    np.testing.assert_allclose(ds.o3_res, expected.o3_res)

    combined = monetio.load("gml_ozonesonde", files=[path, original], backend="rust")
    np.testing.assert_array_equal(combined.row_size, [271, 271])
    assert combined.o3_uncert.isel(obs=slice(271)).isnull().all().item()
    np.testing.assert_allclose(
        combined.o3_uncert.isel(obs=slice(271, None)),
        read_100m(str(original)).o3_uncert,
    )


@pytest.mark.parametrize(
    ("source", "relative_path"),
    [("hysplit", "hysplit/cdump_1.bin"), ("pardump", "pardump/PARDUMP.bin")],
)
def test_binary_rejects_truncation_after_complete_records(native, source, relative_path, tmp_path):
    path = tmp_path / "truncated.bin"
    path.write_bytes((DATA / "synthetic" / relative_path).read_bytes()[:-1])
    with pytest.raises(MalformedInputError, match="truncated.bin"):
        monetio.load(source, files=path, backend="rust")


def test_native_path_and_options_errors(native, tmp_path):
    with pytest.raises(FileNotFoundError, match="missing.txt"):
        monetio.load("aeronet", files=tmp_path / "missing.txt", backend="rust")
    with pytest.raises(OptionUnsupportedError, match="defer"):
        monetio.load("aeronet", files="local.txt", backend="rust", defer=True)
    with pytest.raises(OptionUnsupportedError, match="backend"):
        monetio.load("cmaq", files="local.nc", backend="rust")
