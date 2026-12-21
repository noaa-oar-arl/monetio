import gzip
import json
import zipfile

import numpy as np
import pandas as pd
import pytest
from monetio_rust import _core
from monetio_rust.cf_dsg import validate_cf_dsg
from monetio_rust.readers import (
    open_actris,
    open_airnow,
    open_hytraj,
    open_icartt,
    open_igra2,
    open_ish,
    open_ish_lite,
    open_openaq_json,
    open_pams,
    open_pandora_txt,
    open_skynet,
    open_solrad,
    open_surfrad,
)


def test_igra2_with_non_ascii_bytes_and_missing_coord_sentinels(tmp_path):
    # Inject raw Latin-1 byte 0xFF inside header filler [36..55] to verify zero UTF-8 shift/panic
    hdr_prefix = b"#USM00072403 2024 06 01 12 1130    2"
    filler_with_latin1 = b" " * 10 + b"\xff\xb0" + b" " * 7  # 19 bytes -> lands at offset 55
    coords = b" 389800 -774700\n"
    lvl1 = b"10 -9999 100000   120   225   800    30   180    55\n"
    lvl2 = b"20 -9999  85000  1500   120   650 -9999   220   110\n"

    # Second station with missing coordinate sentinel -999999
    hdr2 = b"#USM00099999 2024 06 01 12 1200    1              -999999 -999999\n"
    lvl3 = b"10 -9999 100000   100   200   700    20    90    40\n"

    zpath = tmp_path / "igra2_latin1.txt.zip"
    with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "data.txt", hdr_prefix + filler_with_latin1 + coords + lvl1 + lvl2 + hdr2 + lvl3
        )

    ds = open_igra2(str(zpath))
    validate_cf_dsg(ds, "timeSeriesProfile")
    assert dict(ds.sizes) == {"site": 2, "profile": 2, "obs": 3}
    assert np.isclose(ds["latitude"].values[0], 38.98)
    assert np.isclose(ds["longitude"].values[0], -77.47)
    assert np.isnan(ds["latitude"].values[1])
    assert np.isnan(ds["longitude"].values[1])
    assert np.allclose(ds["lvltyp1"].values, [1.0, 2.0, 1.0])


def test_ish_latin1_bytes_negative_sentinels_and_tolerate_input(tmp_path):
    raw = bytearray(b" " * 105)

    def put(b_str, a, b):
        raw[a:b] = b_str.rjust(b - a)

    put(b"0000", 0, 4)
    put(b"72406093721", 4, 15)
    put(b"20240601", 15, 23)
    put(b"1200", 23, 27)
    put(b"-99999", 28, 34)  # negative missing lat sentinel
    put(b"-076680", 34, 41)
    raw[51:56] = b"AB\xffCD"  # non-ASCII byte in call_letters [51..56] before wdir [60..63]!
    put(b"-9999", 46, 51)  # negative missing elev sentinel
    put(b"180", 60, 63)
    put(b"0055", 65, 69)
    put(b"99999", 70, 75)
    put(b"016000", 78, 84)
    put(b"+0235", 87, 92)
    put(b"+0150", 93, 98)
    put(b"10132", 99, 104)

    good_ish = tmp_path / "724060-93721-2024.gz"
    with gzip.open(good_ish, "wb") as f:
        f.write(bytes(raw) + b"\n")

    bad_html = tmp_path / "error_404.gz"
    bad_html.write_text("<html>404 Not Found</html>")

    with pytest.raises(_core.MalformedInputError):
        open_ish([str(good_ish), str(bad_html)])

    ds_ish = open_ish([str(good_ish), str(bad_html)], tolerate="input")
    validate_cf_dsg(ds_ish, "timeSeries")
    assert "Tolerated 1 skipped input(s)" in ds_ish.attrs["history"]
    assert np.isnan(ds_ish["latitude"].values[0])
    assert np.isnan(ds_ish["elevation"].values[0])
    assert np.isclose(ds_ish["t"].values[0, 0], 23.5)

    lite_path = tmp_path / "724060-93721-2024-lite.gz"
    with gzip.open(lite_path, "wt") as f:
        f.write("2024 06 01 12   235   150 10132   180    55     2 -9999 -9999\n")
    ds_lite = open_ish_lite(str(lite_path))
    validate_cf_dsg(ds_lite, "timeSeries")
    assert np.isclose(ds_lite["t2m"].values[0, 0], 23.5)


def test_pandora_total_vs_independent_uncertainty_and_qa_masking(tmp_path):
    content = (
        "Short location name: BoulderCO\n"
        "Location latitude [deg]: 40.015\n"
        "Location longitude [deg]: -105.270\n"
        "Location altitude [m]: 1655\n"
        "---------------------------------------------------------------------------------------\n"
        "Column 1: UT date and time for measurement center, yyyymmddThhmmssZ (ISO 8601)\n"
        "Column 2: Solar zenith angle for measurement center [deg]\n"
        "Column 3: L2 data quality flag for nitrogen dioxide\n"
        "Column 4: Nitrogen dioxide total vertical column amount [moles per square meter]\n"
        "Column 5: Independent uncertainty of nitrogen dioxide total vertical column amount [moles per square meter]\n"
        "Column 6: Total uncertainty of nitrogen dioxide total vertical column amount [moles per square meter]\n"
        "---------------------------------------------------------------------------------------\n"
        "20240601T150000.0Z 32.5 0  0.000125 0.000001 0.000008\n"
        "20240601T150500.0Z 31.8 20 0.000999 0.000050 0.000500\n"
        "20240601T151000.0Z 31.1 10 0.000130 0.000002 0.000009\n"
    )
    p = tmp_path / "Pandora57s1_BoulderCO_L2_rnvs3p1-8.txt"
    p.write_text(content)

    # Default qa_mask_mode="mask": keeps all 3 timestamps, masks row 1 (flag=20) to NaN,
    # and selects Column 6 (Total uncertainty = 8e-6, 9e-6) over Column 5 (Independent = 1e-6)!
    ds_mask = open_pandora_txt(str(p), allowed_qa_flags=[0, 1, 10, 11])
    validate_cf_dsg(ds_mask, "timeSeries")
    assert dict(ds_mask.sizes) == {"time": 3, "site": 1}
    assert np.isnan(ds_mask["nitrogen_dioxide"].values[1, 0])
    assert np.isclose(ds_mask["nitrogen_dioxide_uncertainty"].values[0, 0], 0.000008)
    assert np.isclose(ds_mask["nitrogen_dioxide_uncertainty"].values[2, 0], 0.000009)

    ds_drop = open_pandora_txt(str(p), allowed_qa_flags=[0, 1, 10, 11], qa_mask_mode="drop")
    assert dict(ds_drop.sizes) == {"time": 2, "site": 1}


def test_pams_integer_fips_openaq_json_solrad_and_others(tmp_path):
    # Integer FIPS codes in PAMS JSON
    pams_path = tmp_path / "pams_int.json"
    pams_path.write_text(
        json.dumps(
            {
                "Data": [
                    {
                        "state_code": 24,
                        "county_code": 3,
                        "site_number": 1003,
                        "parameter": "Ethane",
                        "date_gmt": "2024-06-01",
                        "time_gmt": "12:00",
                        "latitude": 39.0,
                        "longitude": -76.6,
                        "sample_measurement": 4.2,
                        "units_of_measure": "Parts per billion Carbon",
                    }
                ]
            }
        )
    )
    ds_pams = open_pams(str(pams_path))
    validate_cf_dsg(ds_pams, "timeSeries")
    assert ds_pams["siteid"].values[0] == "240031003"
    assert ds_pams["Ethane"].attrs["units"] == "ppbC"

    # OpenAQ JSON
    oaq_path = tmp_path / "openaq.json"
    oaq_path.write_text(
        json.dumps(
            {
                "results": [
                    {
                        "locationId": 7073,
                        "parameter": "pm25",
                        "value": 14.5,
                        "unit": "ug/m3",
                        "date": {"utc": "2024-06-01T12:00:00Z"},
                        "coordinates": {"latitude": 38.9, "longitude": -77.0},
                    }
                ]
            }
        )
    )
    ds_oaq = open_openaq_json(str(oaq_path))
    validate_cf_dsg(ds_oaq, "timeSeries")
    assert np.isclose(ds_oaq["pm25"].values[0, 0], 14.5)

    # SOLRAD Madison 31-col DPIR file
    msn_cols = (
        ["2024", "153", "6", "1", "12", "0", "12.0", "30.0"] + ["100.0", "0"] * 8 + ["1.0"] * 7
    )
    msn_path = tmp_path / "msn24153.dat"
    msn_path.write_text("Madison\n43.07 -89.41 271\n" + " ".join(msn_cols) + "\n")
    ds_sol = open_solrad(str(msn_path))
    validate_cf_dsg(ds_sol, "timeSeries")
    assert "dpir" in ds_sol.data_vars

    # SURFRAD + as_xarray=False
    s_cols = ["2024", "153", "6", "1", "12", "0", "12.0", "35.2", "650.5", "0"] + ["0.0"] * 38
    sp = tmp_path / "bon24153.dat"
    sp.write_text("Bondville\n40.0519 -88.3731 213\n" + " ".join(s_cols) + "\n")
    df_surf = open_surfrad(str(sp), as_xarray=False)
    assert isinstance(df_surf, pd.DataFrame)
    assert np.isclose(df_surf["ghi"].iloc[0], 650.5)

    # HYTRAJ with taglist
    tdump = (
        "1 1\nGFS 24 06 01 00 00\n1 FORWARD OMEGA\n24 06 01 00 39.0 -77.0 500.0\n"
        "1 PRESSURE\n1 1 24 6 1 0 0 0 0.0 39.0 -77.0 500.0 950.0\n"
    )
    tp = tmp_path / "tdump.txt"
    tp.write_text(tdump)
    ds_ht = open_hytraj(str(tp), taglist=["runA"])
    validate_cf_dsg(ds_ht, "trajectory")
    assert ds_ht["pid"].values[0] == "runA"

    # ACTRIS NASA-Ames 1001 & ICARTT 1001
    ames = (
        "16 1001\nDoe, Jane\nNILU\nSubmitter\nEBAS\n1 1\n"
        "2024 01 01 2024 01 02\n0.041667\nstart_time\n1\n1.0\n9999.99\nozone_ug_m3\n"
        "Station code: NO0042G\nStation latitude: 78.9067\nStation longitude: 11.8883\n"
        "0.5 62.4\n1.0 9999.99\n"
    )
    ap = tmp_path / "NO0042G.nas"
    ap.write_text(ames)
    ds_act = open_actris(str(ap))
    validate_cf_dsg(ds_act, "timeSeries")
    assert np.isclose(ds_act["ozone_ug_m3"].values[0], 62.4)
    assert np.isnan(ds_act["ozone_ug_m3"].values[1])

    ict = (
        "15, 1001\nPI Name\nNASA\nDC-8\nAEROMMA\n1, 1\n"
        "2024, 06, 01, 2024, 06, 02\n1\nTime_Start, seconds\n4\n"
        "1.0, 1.0, 1.0, 0.001\n-9999, -9999, -9999, -9999\n"
        "Latitude, deg\nLongitude, deg\nAltitude, m\nO3_ppbv, ppbv\n"
        "3600, 38.5, -77.1, 1500.0, 55000\n"
    )
    ip = tmp_path / "flight.ict"
    ip.write_text(ict)
    ds_ict = open_icartt(str(ip))
    validate_cf_dsg(ds_ict, "trajectory")
    assert np.isclose(ds_ict["O3_ppbv"].values[0], 55.0)

    # SKYNET & AirNow
    sky = (
        "# site: POC\n# latitude: 35.0\n# longitude: 139.0\n"
        "date, time, 500aot, ssa\n2024-06-01 12:00:00, 0.24, -999.9\n"
    )
    skp = tmp_path / "POC.AOT"
    skp.write_text(sky)
    ds_sky = open_skynet(str(skp))
    validate_cf_dsg(ds_sky, "timeSeries")
    assert "aod_500nm" in ds_sky.data_vars
    assert np.isnan(ds_sky["single_scattering_albedo"].values[0, 0])

    an = "06/01/24|12:00|240031003|SiteA|-5|OZONE|PPB|47.5|EPA\n"
    anp = tmp_path / "HourlyData.dat"
    anp.write_text(an)
    ds_an = open_airnow(str(anp))
    validate_cf_dsg(ds_an, "timeSeries")
    assert ds_an["OZONE"].attrs["units"] == "PPB"
    assert np.isclose(ds_an["OZONE"].values[0, 0], 47.5)
