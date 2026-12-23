import gzip
import zipfile

import numpy as np
import pandas as pd
from monetio_rust.cf_dsg import validate_cf_dsg
from monetio_rust.readers import (
    build_ghcnh_urls,
    build_igra2_urls,
    open_ghcnh,
    open_igra2,
    read_ghcnh_station_list,
    read_igra2_station_list,
)


def test_igra2_derived_station_list_enrichment_and_date_pushdown(tmp_path):
    st_line = (
        "USM00072403"
        + " "
        + f"{38.9800:8.4f}"
        + " "
        + f"{-77.4700:9.4f}"
        + " "
        + f"{88.0:6.1f}"
        + " "
        + "VA"
        + " "
        + "STERLING/WASHINGTON DULLES    "
        + " 1960 2026  45120\n"
    )
    st_file = tmp_path / "igra2-station-list.txt"
    st_file.write_text(st_line)

    st_df = read_igra2_station_list(str(st_file))
    assert len(st_df) == 1
    assert st_df["siteid"].iloc[0] == "USM00072403"
    assert np.isclose(st_df["elevation"].iloc[0], 88.0)

    def make_drvd_hdr(day_str, pw, cape, cin):
        base = f"#USM00072403 2024 06 {day_str} 12 1130    2 "
        base = base.ljust(37) + f"{pw:6d}"
        base = base.ljust(145) + f"{cape:6d}{cin:6d}"
        return base

    def make_drvd_lvl(press, rgph, cgph, tk10, u10, v10):
        s = f"{press:7d} {rgph:7d} {cgph:7d} {tk10:7d}"
        s = s.ljust(112) + f"{u10:7d}"
        s = s.ljust(128) + f"{v10:7d}"
        return s

    drvd_txt = (
        "\n".join(
            [
                make_drvd_hdr("01", 2850, 1250, -45),
                make_drvd_lvl(100000, 110, 112, 2981, 35, -20),
                make_drvd_lvl(85000, 1510, 1512, 2851, 80, 45),
                make_drvd_hdr("02", 3100, -99999, -99999),
                make_drvd_lvl(100000, 115, 115, 3001, 20, 10),
            ]
        )
        + "\n"
    )

    zpath = tmp_path / "USM00072403-drvd.txt.zip"
    with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("USM00072403-drvd.txt", drvd_txt)

    ds = open_igra2(
        str(zpath),
        derived=True,
        dates="2024-06-01",
        station_list_file=str(st_file),
    )
    validate_cf_dsg(ds, "timeSeriesProfile")
    assert dict(ds.sizes) == {"site": 1, "profile": 1, "obs": 2}
    assert np.isclose(ds["latitude"].values[0], 38.98)
    assert np.isclose(ds["longitude"].values[0], -77.47)
    assert np.isclose(ds["elevation"].values[0], 88.0)
    assert ds["state"].values[0] == "VA"
    assert np.isclose(ds["pw"].values[0], 28.5)
    assert np.isclose(ds["cape"].values[0], 1250.0)
    assert np.isclose(ds["cin"].values[0], -45.0)
    assert np.isclose(ds["temp"].values[0], 298.1 - 273.15, atol=1e-3)
    assert np.isclose(ds["uwnd"].values[0], 3.5)

    urls = build_igra2_urls("USM00072403", derived=True)
    assert urls == [
        "https://www.ncei.noaa.gov/pub/data/igra/derived/derived-por/USM00072403-drvd.txt.zip"
    ]


def test_ghcnh_psv_quality_masking_date_trim_station_selection_and_ragged(tmp_path):
    st_csv = (
        "GHCN_ID,LATITUDE,LONGITUDE,ELEVATION,STATE,ISO_CODE,NAME\n"
        'USW00013743,38.8472,-77.0345,4.0,VA,US,"WASHINGTON, REAGAN NATIONAL AP"\n'
        'USW00093721,39.1733,-76.6840,47.5,MD,US,"BALTIMORE WASHINGTON INTL AP"\n'
        'CAW00061583,43.6772,-79.6306,173.4,ON,CA,"TORONTO PEARSON INTL"\n'
    )
    st_path = tmp_path / "ghcnh-station-list.csv"
    st_path.write_text(st_csv)

    us_sites = read_ghcnh_station_list(
        str(st_path),
        country="US",
        box=[38.5, -77.5, 39.5, -76.0],
    )
    assert list(us_sites["siteid"]) == ["USW00013743", "USW00093721"]
    assert us_sites["station_name"].iloc[0] == "WASHINGTON, REAGAN NATIONAL AP"

    urls = build_ghcnh_urls("2024-06-01", us_sites, layout="psv")
    assert len(urls) == 2
    assert urls[0].endswith("/2024/psv/GHCNh_USW00013743_2024.psv")

    header = (
        "STATION|DATE|LATITUDE|LONGITUDE|ELEVATION|"
        "temperature|temperature_Quality_Code|"
        "wind_speed|wind_speed_Quality_Code|"
        "sea_level_pressure|sea_level_pressure_Quality_Code\n"
    )
    rows_dca = (
        "USW00013743|2024-06-01T12:00:00|38.8472|-77.0345|4.0|24.4||4.1||1015.2|\n"
        "USW00013743|2024-06-01T13:00:00|38.8472|-77.0345|4.0|99.9|7|5.2||1014.8|\n"
        "USW00013743|2024-06-02T00:00:00|38.8472|-77.0345|4.0|19.0||2.0||1016.0|\n"
    )
    rows_bwi = "USW00093721|2024-06-01T12:00:00|39.1733|-76.6840|47.5|23.1||3.8||1015.6|\n"

    f_dca = tmp_path / "GHCNh_USW00013743_2024.psv.gz"
    f_bwi = tmp_path / "GHCNh_USW00093721_2024.psv.gz"
    with gzip.open(f_dca, "wt") as gz:
        gz.write(header + rows_dca)
    with gzip.open(f_bwi, "wt") as gz:
        gz.write(header + rows_bwi)

    ds = open_ghcnh(
        [str(f_dca), str(f_bwi)],
        dates="2024-06-01",
        variables=["temperature", "wind_speed", "sea_level_pressure"],
        quality_filter=True,
        wide_fmt=True,
    )
    validate_cf_dsg(ds, "timeSeries")
    assert dict(ds.sizes) == {"time": 2, "site": 2}
    assert ds.attrs["ghcnh_quality_filter"] is True
    assert ds["temperature"].attrs["units"] == "degC"
    assert ds["sea_level_pressure"].attrs["units"] == "hPa"

    assert np.isclose(ds["temperature"].values[0, 0], 24.4)
    assert np.isnan(ds["temperature"].values[1, 0])
    assert np.isclose(ds["wind_speed"].values[1, 0], 5.2)

    ds_unfiltered = open_ghcnh([str(f_dca)], dates="2024-06-01", quality_filter=False)
    assert np.isclose(ds_unfiltered["temperature"].values[1, 0], 99.9)

    ds_rag = open_ghcnh([str(f_dca), str(f_bwi)], dates="2024-06-01", wide_fmt=False)
    validate_cf_dsg(ds_rag, "timeSeries")
    assert dict(ds_rag.sizes) == {"site": 2, "obs": 3}
    assert list(ds_rag["row_size"].values) == [2, 1]

    df = open_ghcnh([str(f_dca)], dates="2024-06-01", as_xarray=False)
    assert isinstance(df, pd.DataFrame)
    assert len(df) == 2
