import numpy as np
import pandas as pd
import pytest
from monetio_rust import _core
from monetio_rust.binary_lazy import open_hysplit_cdump, open_pardump
from monetio_rust.cf_dsg import validate_cf_dsg


def _write_synthetic_cdump(path, start_hr=0, bad_indx=2):
    rec1 = np.dtype(
        [
            ("pad1", ">i4"),
            ("model_id", "S4"),
            ("met_year", ">i4"),
            ("met_month", ">i4"),
            ("met_day", ">i4"),
            ("met_hr", ">i4"),
            ("met_fhr", ">i4"),
            ("start_loc", ">i4"),
            ("conc_pack", ">i4"),
            ("pad2", ">i4"),
        ]
    )
    rec2 = np.dtype(
        [
            ("pad1", ">i4"),
            ("r_year", ">i4"),
            ("r_month", ">i4"),
            ("r_day", ">i4"),
            ("r_hr", ">i4"),
            ("s_lat", ">f4"),
            ("s_lon", ">f4"),
            ("s_ht", ">f4"),
            ("r_min", ">i4"),
            ("pad2", ">i4"),
        ]
    )
    rec3 = np.dtype(
        [
            ("pad1", ">i4"),
            ("nlat", ">i4"),
            ("nlon", ">i4"),
            ("dlat", ">f4"),
            ("dlon", ">f4"),
            ("llcrnr_lat", ">f4"),
            ("llcrnr_lon", ">f4"),
            ("pad2", ">i4"),
        ]
    )
    rec4a = np.dtype([("pad1", ">i4"), ("nlev", ">i4")])
    rec4b = np.dtype([("levht", ">i4")])
    rec5a = np.dtype([("pad1", ">i4"), ("pad2", ">i4"), ("pollnum", ">i4")])
    rec5b = np.dtype([("pname", "S4")])
    rec5c = np.dtype([("pad2", ">i4")])
    rec6 = np.dtype(
        [
            ("pad1", ">i4"),
            ("oyear", ">i4"),
            ("omonth", ">i4"),
            ("oday", ">i4"),
            ("ohr", ">i4"),
            ("omin", ">i4"),
            ("oforecast", ">i4"),
            ("pad3", ">i4"),
        ]
    )
    rec8a = np.dtype([("pad1", ">i4"), ("poll", "S4"), ("lev", ">i4"), ("ne", ">i4")])
    rec8b = np.dtype([("indx", ">i2"), ("jndx", ">i2"), ("conc", ">f4")])
    rec8c = np.dtype([("pad2", ">i4")])

    with open(path, "wb") as f:
        np.array([(32, b"GFS ", 24, 6, 1, 0, 0, 1, 1, 32)], dtype=rec1).tofile(f)
        np.array([(32, 24, 6, 1, 0, 39.0, -77.0, 50.0, 0, 32)], dtype=rec2).tofile(f)
        np.array([(24, 4, 5, 0.5, 0.5, 38.0, -78.0, 24)], dtype=rec3).tofile(f)
        np.array([(12, 2)], dtype=rec4a).tofile(f)
        np.array([(100,), (500,)], dtype=rec4b).tofile(f)
        np.array([(12, 8, 1)], dtype=rec5a).tofile(f)
        np.array([(b"PM25",)], dtype=rec5b).tofile(f)
        np.array([(8,)], dtype=rec5c).tofile(f)

        for offset, val in ((0, 1.5), (1, 3.25)):
            hr = start_hr + offset
            np.array([(24, 24, 6, 1, hr, 0, 0, 24)], dtype=rec6).tofile(f)
            np.array([(24, 24, 6, 1, hr + 1, 0, 0, 24)], dtype=rec6).tofile(f)
            np.array([(12, b"PM25", 100, 1)], dtype=rec8a).tofile(f)
            np.array([(bad_indx, 3, val)], dtype=rec8b).tofile(f)
            np.array([(12,)], dtype=rec8c).tofile(f)
            np.array([(12, b"PM25", 500, 0)], dtype=rec8a).tofile(f)
            np.array([(12,)], dtype=rec8c).tofile(f)


def test_cdump_multifile_eager_lazy_and_grid_index_bounds(tmp_path):
    p1 = tmp_path / "cdump1.bin"
    p2 = tmp_path / "cdump2.bin"
    _write_synthetic_cdump(p1, start_hr=0)
    _write_synthetic_cdump(p2, start_hr=2)

    ds_eager = open_hysplit_cdump([str(p1), str(p2)], lazy=False)
    ds_lazy = open_hysplit_cdump([str(p1), str(p2)], defer=True, chunks={"time": 1})

    assert hasattr(ds_lazy["PM25"].data, "dask")
    assert ds_eager["PM25"].shape == (4, 2, 4, 5)
    np.testing.assert_allclose(ds_eager["PM25"].values, ds_lazy["PM25"].compute().values)

    # Corrupt 1-based grid index <= 0 MUST raise MalformedInputError
    p_bad = tmp_path / "bad_idx.bin"
    _write_synthetic_cdump(p_bad, bad_indx=0)
    with pytest.raises(_core.MalformedInputError, match="out of bounds"):
        open_hysplit_cdump(str(p_bad))


def test_cdump_corrupt_header_raises_malformed(tmp_path):
    p = tmp_path / "corrupt_cdump.bin"
    buf = bytearray(40)
    buf[4:8] = b"GFS "
    buf[28:32] = (500_000_000).to_bytes(4, "big")
    p.write_bytes(buf)

    with pytest.raises(_core.MalformedInputError, match="exceeds"):
        open_hysplit_cdump(str(p))


def test_cdump_multifile_range_can_exclude_first_file(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    _write_synthetic_cdump(first, start_hr=0)
    _write_synthetic_cdump(second, start_hr=2)
    bounds = (pd.Timestamp("2024-06-01T02:00").value, pd.Timestamp("2024-06-01T04:00").value)
    ds = open_hysplit_cdump([str(first), str(second)], drange_ns=bounds, defer=True)
    np.testing.assert_array_equal(
        ds.time.values,
        np.array(["2024-06-01T02:00", "2024-06-01T03:00"], dtype="datetime64[ns]"),
    )


def test_pardump_with_inactive_zero_lat_particles_and_lazy_cf_schema(tmp_path):
    p = tmp_path / "PARDUMP.bin"
    hdr_dt = np.dtype(
        [
            ("padding", ">i4"),
            ("parnum", ">i4"),
            ("pollnum", ">i4"),
            ("year", ">i4"),
            ("month", ">i4"),
            ("day", ">i4"),
            ("hour", ">i4"),
            ("minute", ">i4"),
        ]
    )
    pardt = np.dtype(
        [
            ("p1", ">i4"),
            ("p2", ">i4"),
            ("pmass", ">f4"),
            ("p3", ">i8"),
            ("lat", ">f4"),
            ("lon", ">f4"),
            ("ht", ">f4"),
            ("su", ">f4"),
            ("sv", ">f4"),
            ("sx", ">f4"),
            ("p4", ">i8"),
            ("age", ">i4"),
            ("dist", ">i4"),
            ("poll", ">i4"),
            ("mgrid", ">i4"),
            ("sorti", ">i4"),
        ]
    )
    with open(p, "wb") as f:
        for hr, lat_shift in ((0, 0.0), (1, 0.1)):
            # Header declares parnum=3, including one inactive lat=0.0 particle!
            np.array([(0, 3, 1, 24, 6, 1, hr, 0)], dtype=hdr_dt).tofile(f)
            np.array(
                [
                    (
                        0,
                        0,
                        10.0,
                        0,
                        39.0 + lat_shift,
                        -77.0,
                        100.0,
                        0,
                        0,
                        0,
                        0,
                        hr * 60,
                        0,
                        1,
                        1,
                        101,
                    ),
                    (0, 0, 99.0, 0, 0.0, 0.0, 0.0, 0, 0, 0, 0, hr * 60, 0, 1, 1, 999),
                    (
                        0,
                        0,
                        20.0,
                        0,
                        40.0 + lat_shift,
                        -76.0,
                        250.0,
                        0,
                        0,
                        0,
                        0,
                        hr * 60,
                        0,
                        1,
                        1,
                        202,
                    ),
                ],
                dtype=pardt,
            ).tofile(f)
            f.write((0).to_bytes(4, "big"))

    ds = open_pardump(str(p), lazy=False)
    validate_cf_dsg(ds, "trajectory")
    assert dict(ds.sizes) == {"trajectory": 2, "obs": 4}
    assert list(ds["trajectory_id"].values) == ["101", "202"]
    assert list(ds["row_size"].values) == [2, 2]

    # Lazy / deferred mode with inactive lat==0 particles AND sorti filter
    ds_lazy = open_pardump(str(p), defer=True, sorti=[202])
    validate_cf_dsg(ds_lazy, "trajectory")
    assert dict(ds_lazy.sizes) == {"trajectory": 1, "obs": 2}
    assert ds_lazy["trajectory_id"].dims == ("trajectory",)
    assert ds_lazy["trajectory_index"].attrs["instance_dimension"] == "trajectory"
    assert hasattr(ds_lazy["pmass"].data, "dask")
    np.testing.assert_allclose(ds_lazy["pmass"].compute().values, [20.0, 20.0])

    # as_xarray=False DataFrame export
    df = open_pardump(str(p), as_xarray=False)
    assert isinstance(df, pd.DataFrame)
    assert len(df) == 4
