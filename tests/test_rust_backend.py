"""Integration tests for the optional companion wheel."""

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
        assert callable(getattr(module, name))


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
    with pytest.raises(OptionUnsupportedError, match="local file paths"):
        monetio.load("aeronet", files="https://example.com/data.txt", backend="rust")
    with pytest.raises(OptionUnsupportedError, match="defer"):
        monetio.load("aeronet", files="local.txt", backend="rust", defer=True)
    with pytest.raises(OptionUnsupportedError, match="backend"):
        monetio.load("cmaq", files="local.nc", backend="rust")
