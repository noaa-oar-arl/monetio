import pandas as pd
import xarray as xr

from monetio.readers.solrad import SOLRADReader, read_solrad


def test_read_solrad_logic(tmp_path):
    # Mock SOLRAD file content
    header = "Albuquerque_NM\n35.05 -106.62 1617 7\n"
    # WIDTHS = [4, 3, 2, 2, 2, 2, 6, 6] + 5 * [7, 1] + 4 * [9]
    # Each followed by 1 space in get_colspecs
    widths = [4, 3, 2, 2, 2, 2, 6, 6, 7, 1, 7, 1, 7, 1, 7, 1, 7, 1, 9, 9, 9, 9]
    values = [
        2024,
        1,
        1,
        1,
        0,
        0,
        0.0,
        150.0,
        10.0,
        0,
        0.0,
        0,
        0.0,
        0,
        0.0,
        0,
        0.0,
        0,
        0.0,
        0.0,
        0.0,
        0.0,
    ]
    data_line = "".join([f"{str(v):>{w}} " for v, w in zip(values, widths)]) + "\n"

    fn = tmp_path / "abq24001.dat"
    fn.write_text(header + data_line)

    df = read_solrad(str(fn))
    assert len(df) == 1
    assert df.siteid.iloc[0] == "Albuquerque_NM"
    assert df.latitude.iloc[0] == 35.05
    assert df.time.iloc[0] == pd.Timestamp("2024-01-01 00:00:00")
    assert float(df.ghi.iloc[0]) == 10.0


def test_solrad_eager_lazy_consistency(tmp_path):
    header = "Albuquerque_NM\n35.05 -106.62 1617 7\n"
    widths = [4, 3, 2, 2, 2, 2, 6, 6, 7, 1, 7, 1, 7, 1, 7, 1, 7, 1, 9, 9, 9, 9]
    values = [
        2024,
        1,
        1,
        1,
        0,
        0,
        0.0,
        150.0,
        20.0,
        0,
        0.0,
        0,
        0.0,
        0,
        0.0,
        0,
        0.0,
        0,
        0.0,
        0.0,
        0.0,
        0.0,
    ]
    data_line = "".join([f"{str(v):>{w}} " for v, w in zip(values, widths)]) + "\n"

    fn = tmp_path / "abq24001.dat"
    fn.write_text(header + data_line)

    reader = SOLRADReader()
    # 1. Eager
    ds_eager = reader.open_dataset(files=str(fn), as_xarray=True, lazy=False)
    table_eager = reader.open_dataset(files=str(fn), as_xarray=False, lazy=False)
    # 2. Lazy
    ds_lazy = reader.open_dataset(files=str(fn), as_xarray=True, lazy=True)
    table_lazy = reader.open_dataset(files=str(fn), as_xarray=False, lazy=True)

    assert isinstance(table_eager, pd.DataFrame)
    assert len(table_eager) == 1
    assert all(var.chunks is None for var in ds_eager.data_vars.values())
    assert all(var.chunks is not None for var in ds_lazy.data_vars.values() if var.dims)
    import dask.dataframe as dd

    assert isinstance(table_lazy, dd.DataFrame)
    pd.testing.assert_frame_equal(table_eager, table_lazy.compute())
    xr.testing.assert_allclose(ds_eager, ds_lazy.compute())
    assert float(ds_eager.ghi.values[0, 0]) == 20.0
    assert "Read SOLRAD dataset" in ds_eager.attrs["history"]


def test_read_solrad_real_archive_spacing(tmp_path):
    """Real GML .dat rows are whitespace-separated, not phantom-padded fwf.

    Regression: fixed-width colspecs with a +1 separator per column shifted
    every field, truncating year to 3 digits and yielding NaT timestamps
    (empty 2-D expansion). Verified against msn26121.dat layout.
    """
    header = "Madison\n43.0725 -89.41133  271 m version 1\n"
    # Actual archive spacing: right-aligned numbers, single-space separated.
    row = " 2026 121  5  1  0  0  0.000  80.55    60.9 0    -0.3 0     6.4 0     0.0 0     0.0 0   100.1 0   100.2 0   100.3 0   0.1   0.1   0.1   0.0   0.1   0.1   0.1\n"
    fn = tmp_path / "msn26121.dat"
    fn.write_text(header + row)
    df = read_solrad(str(fn))
    assert len(df) == 1
    assert df["year"].iloc[0] == 2026
    assert df["month"].iloc[0] == 5
    assert df["day"].iloc[0] == 1
    assert pd.notna(df["time"].iloc[0])
    assert str(df["time"].iloc[0]).startswith("2026-05-01")
    ds = SOLRADReader().open_dataset(files=str(fn), as_xarray=True)
    assert ds.sizes["time"] == 1
