import gzip
import json
import zipfile

import numpy as np
import pandas as pd
import pytest
from monetio_rust.cf_dsg import validate_cf_dsg
from monetio_rust.readers import (
    SUPPORTED_NATIVE_READERS,
    open_airnow,
    open_ameriflux,
    open_aqs,
    open_cems,
    open_crn,
    open_gml_ozonesonde,
    open_igra2,
    open_improve,
    open_nadp,
    open_ndbc,
    open_openaq,
    open_openaq_aws,
    open_skynet,
)


def test_aqs_zip_with_readme_directory_and_mixed_hourly_daily_rejection(tmp_path):
    hourly_csv = (
        '"State Code","County Code","Site Num","Parameter Code","POC","Latitude","Longitude",'
        '"Datum","Parameter Name","Date Local","Time Local","Date GMT","Time GMT",'
        '"Sample Measurement","Units of Measure"\n'
        '"24","003","1003","44201","1",39.10,-76.55,"WGS84","Ozone","2024-06-01","08:00",'
        '"2024-06-01","13:00",0.048,"Parts per million"\n'
        '"24","003","1003","88101","1",39.10,-76.55,"WGS84","PM2.5 - Local Conditions",'
        '"2024-06-01","08:00","2024-06-01","13:00",12.4,"Micrograms/cubic meter (LC)"\n'
    )
    # Include a directory entry and README.txt BEFORE the CSV to verify multi-entry ZIP filtering!
    zpath = tmp_path / "hourly_44201_2024.zip"
    with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("aqs_archive/", "")
        zf.writestr("README_AQS.txt", "EPA AQS Archive Metadata Readme\n")
        zf.writestr("aqs_archive/hourly_44201_2024.csv", hourly_csv)

    ds = open_aqs(str(zpath), dates="2024-06-01")
    validate_cf_dsg(ds, "timeSeries")
    assert ds["siteid"].values[0] == "240031003"
    assert ds["OZONE"].attrs["units"] == "ppb"
    assert np.isclose(ds["OZONE"].values[0, 0], 48.0)
    assert ds["PM2.5"].attrs["units"] == "ug/m3"
    assert np.isclose(ds["PM2.5"].values[0, 0], 12.4)

    # Daily AQS file (Date Local only, Arithmetic Mean) -> mixing with hourly MUST raise ValueError
    daily_csv = (
        '"State Code","County Code","Site Num","Parameter Code","POC","Latitude","Longitude",'
        '"Parameter Name","Date Local","Arithmetic Mean","Units of Measure"\n'
        '"24","003","1003","44201","1",39.10,-76.55,"Ozone","2024-06-01",0.041,"Parts per million"\n'
    )
    daily_p = tmp_path / "daily_44201_2024.csv"
    daily_p.write_text(daily_csv)
    ds_daily = open_aqs(str(daily_p))
    validate_cf_dsg(ds_daily, "timeSeries")

    with pytest.raises(ValueError, match="mix hourly"):
        open_aqs([str(zpath), str(daily_p)])


def test_airnow_station_join_and_bad_utcoffset_drop(tmp_path):
    dat = (
        "06/01/24|12:00|240031003|GoodSite|-5|OZONE|PPB|45.0|EPA\n"
        "06/01/24|12:00|060371103|BadUtcZeroSite|0|OZONE|PPB|99.0|EPA\n"
    )
    p = tmp_path / "HourlyData_2024060112.dat"
    p.write_text(dat)

    stations = pd.DataFrame(
        {
            "siteid": ["240031003", "060371103"],
            "latitude": [39.10, 34.05],
            "longitude": [-76.55, -118.24],
        }
    )
    ds = open_airnow(str(p), stations_df=stations, bad_utcoffset="drop")
    validate_cf_dsg(ds, "timeSeries")
    assert list(ds["siteid"].values) == ["240031003"]
    assert np.isclose(ds["OZONE"].values[0, 0], 45.0)


def test_openaq_aws_coalesced_ragged_v3_json_and_cems_zip(tmp_path):
    # Two parameters at the SAME station and timestamp + one at a second timestamp
    oaq_csv = (
        "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value\n"
        "2178,3919,Del Norte,2024-06-01T05:00:00-07:00,35.1353,-106.5847,o3,µg/m³,199.0\n"
        "2178,3920,Del Norte,2024-06-01T05:00:00-07:00,35.1353,-106.5847,pm25,µg/m³,15.2\n"
        "2178,3920,Del Norte,2024-06-01T06:00:00-07:00,35.1353,-106.5847,pm25,µg/m³,16.8\n"
    )
    oaq_gz = tmp_path / "location-2178-20240601.csv.gz"
    with gzip.open(oaq_gz, "wt", encoding="utf-8") as gz:
        gz.write(oaq_csv)

    ds_oaq = open_openaq(str(oaq_gz), wide_fmt=True)
    validate_cf_dsg(ds_oaq, "timeSeries")
    assert np.isclose(ds_oaq["o3_ppm"].values[0, 0], 0.1)
    assert np.isclose(ds_oaq["pm25_ugm3"].values[0, 0], 15.2)

    # Coalesced Ragged OpenAQ AWS (wide_fmt=False): 3 long rows at 2 unique timestamps -> obs=2!
    ds_oaq_rag = open_openaq_aws(str(oaq_gz), wide_fmt=False)
    validate_cf_dsg(ds_oaq_rag, "timeSeries")
    assert dict(ds_oaq_rag.sizes) == {"site": 1, "obs": 2}
    assert np.isclose(ds_oaq_rag["o3_ppm"].values[0], 0.1)
    assert np.isclose(ds_oaq_rag["pm25_ugm3"].values[0], 15.2)
    assert np.isnan(ds_oaq_rag["o3_ppm"].values[1])
    assert np.isclose(ds_oaq_rag["pm25_ugm3"].values[1], 16.8)

    # as_xarray=False on ragged dataset MUST return exactly obs=2 rows (no Cartesian product)
    df_oaq_rag = open_openaq_aws(str(oaq_gz), wide_fmt=False, as_xarray=False)
    assert len(df_oaq_rag) == 2

    # OpenAQ v3 REST JSON (/v3/measurements schema: period.datetimeFrom.utc, parameter object, sensorsId)
    oaq_v3 = tmp_path / "openaq_v3.json"
    oaq_v3.write_text(
        json.dumps(
            {
                "results": [
                    {
                        "sensorsId": 3920,
                        "value": 18.4,
                        "parameter": {"id": 2, "name": "pm25", "units": "µg/m³"},
                        "period": {
                            "label": "1 hour",
                            "datetimeFrom": {"utc": "2024-06-01T12:00:00Z"},
                            "datetimeTo": {"utc": "2024-06-01T13:00:00Z"},
                        },
                        "coordinates": {"latitude": 35.1353, "longitude": -106.5847},
                    }
                ]
            }
        )
    )
    ds_v3 = open_openaq(str(oaq_v3))
    validate_cf_dsg(ds_v3, "timeSeries")
    assert ds_v3["siteid"].values[0] == "3920"
    assert ds_v3["pm25"].attrs["units"] == "µg/m³"
    assert np.isclose(ds_v3["pm25"].values[0, 0], 18.4)

    # EPA CEMS ZIP
    cems_csv = (
        "State,Facility Name,ORISPL_CODE,Unit ID,Date,Hour,SO2 (lbs),NOx (lbs),CO2 (short tons),Gross Load (MW),Latitude,Longitude\n"
        "MD,Brandon Shores,1554,1,2024-06-01,14,120.5,85.2,410.0,395.0,39.18,-76.53\n"
    )
    cems_zip = tmp_path / "2024md06.zip"
    with zipfile.ZipFile(cems_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("2024md06.csv", cems_csv)

    ds_cems = open_cems(str(cems_zip))
    validate_cf_dsg(ds_cems, "timeSeries")
    assert ds_cems["siteid"].values[0] == "1554"
    assert np.isclose(ds_cems["so2_lbs"].values[0, 0], 120.5)


def test_crn_ameriflux_ndbc_improve_nadp_skynet_dmy_and_profiles_df(tmp_path):
    # 1. NOAA USCRN hourly02 (38 columns)
    crn_row = [
        "54808",
        "20240601",
        "1200",
        "20240601",
        "0700",
        "2.6",
        "-88.37",
        "40.05",
        "21.4",
        "21.2",
        "21.8",
        "20.9",
        "0.0",
        "540.0",
        "0",
        "590.0",
        "0",
        "480.0",
        "0",
        "C",
        "23.1",
        "0",
        "24.0",
        "0",
        "22.5",
        "0",
        "64.0",
        "0",
        "-99.0",
        "-99.0",
        "-99.0",
        "-99.0",
        "-99.0",
        "18.5",
        "18.1",
        "17.6",
        "16.8",
        "15.2",
    ]
    crn_p = tmp_path / "CRNH0203-2024-IL_Champaign_9_SW.txt"
    crn_p.write_text(" ".join(crn_row) + "\n")
    ds_crn = open_crn(str(crn_p))
    validate_cf_dsg(ds_crn, "timeSeries")
    assert np.isclose(ds_crn["t_hr_avg"].values[0, 0], 21.2)

    # 2. AmeriFlux BASE CSV
    af_p = tmp_path / "AMF_US-Ha1_BASE_HH_10-5.csv"
    af_p.write_text(
        "# AmeriFlux BASE\nTIMESTAMP_START,TIMESTAMP_END,TA_PI_F,FC\n"
        "202406011200,202406011230,22.4,-9999\n"
    )
    ds_af = open_ameriflux(str(af_p))
    validate_cf_dsg(ds_af, "timeSeries")
    assert ds_af["siteid"].values[0] == "US-Ha1"
    assert np.isnan(ds_af["FC"].values[0, 0])

    # 3. NOAA NDBC Buoy: un-hashed historical header + WDIR=99 (valid 99 deg!) + PRES=9999.0 (missing!)
    ndbc_txt = (
        "YYYY MM DD hh mm WDIR WSPD GST  WVHT   DPD   APD MWD   PRES  ATMP  WTMP  DEWP  VIS  TIDE\n"
        "yr   mo dy hr mn degT m/s  m/s     m   sec   sec degT   hPa  degC  degC  degC  nmi    ft\n"
        "2024 06 01 12 40   99  6.2  7.8  99.0   8.0   5.5  99 9999.0  23.4  24.1 999.0  99.0 99.00\n"
    )
    ndbc_p = tmp_path / "41002h2024.txt"
    ndbc_p.write_text(ndbc_txt)
    ds_ndbc = open_ndbc(str(ndbc_p))
    validate_cf_dsg(ds_ndbc, "timeSeries")
    assert np.isclose(ds_ndbc["wind_direction"].values[0, 0], 99.0)
    assert np.isclose(ds_ndbc["mean_wave_direction"].values[0, 0], 99.0)
    assert np.isnan(ds_ndbc["air_pressure"].values[0, 0])
    assert np.isnan(ds_ndbc["dew_point_temperature"].values[0, 0])
    assert np.isnan(ds_ndbc["wave_height"].values[0, 0])

    # 4. IMPROVE wide CIRA/FED CSV with Elevation + wide_fmt=False ragged option
    imp_wide = (
        "SiteCode,Date,Latitude,Longitude,Elevation,MF:Value,SO4f:Value\n"
        "ACAD1,2024-06-01,44.377,-68.261,152.0,4.85,0.92\n"
    )
    imp_p = tmp_path / "improve_wide.csv"
    imp_p.write_text(imp_wide)
    ds_imp_orth = open_improve(str(imp_p), wide_fmt=True)
    validate_cf_dsg(ds_imp_orth, "timeSeries")
    assert np.isclose(ds_imp_orth["elevation"].values[0], 152.0)

    ds_imp_rag = open_improve(str(imp_p), wide_fmt=False)
    validate_cf_dsg(ds_imp_rag, "timeSeries")
    assert dict(ds_imp_rag.sizes) == {"site": 1, "obs": 1}
    assert np.isclose(ds_imp_rag["elevation"].values[0], 152.0)

    # 5. NADP NTN CSV with -9.99 missing value sentinel
    nadp_p = tmp_path / "NTN-MD13.csv"
    nadp_p.write_text(
        "siteID,dateOn,dateOff,ph,SO4,NO3,Latitude,Longitude\n"
        "MD13,2024-05-28 12:00,2024-06-04 12:00,5.12,-9.99,-9.0,38.91,-76.15\n"
    )
    ds_nadp = open_nadp(str(nadp_p))
    validate_cf_dsg(ds_nadp, "timeSeries")
    assert np.isclose(ds_nadp["ph"].values[0, 0], 5.12)
    assert np.isnan(ds_nadp["so4"].values[0, 0])
    assert np.isnan(ds_nadp["no3"].values[0, 0])

    # 6. SKYNET with DD-MM-YYYY dates (both ambiguous 06-08-2024 and unambiguous 18-08-2024 -> August!)
    sky_p = tmp_path / "POC_dmy.AOT"
    sky_p.write_text(
        "# site: POC\n# latitude: 35.0\n# longitude: 139.0\n"
        "date, time, 500aot\n"
        "06-08-2024, 12:00:00, 0.21\n"
        "18-08-2024, 12:00:00, 0.34\n"
    )
    ds_sky = open_skynet(str(sky_p))
    validate_cf_dsg(ds_sky, "timeSeries")
    ts_months = pd.DatetimeIndex(ds_sky["time"].values).month.tolist()
    assert ts_months == [8, 8]

    # 7. GML Ozonesonde & multi-site IGRA2 with as_xarray=False (verifying zero Cartesian product!)
    gml_p = tmp_path / "bld_20240601_l100.dat"
    gml_p.write_text(
        "Station : Boulder, CO (BLD)\nLatitude : 39.950\nLongitude : -105.200\n"
        "Launch Date : 2024-06-01\nLaunch Time : 17:15:00\n"
        "Level Press Alt Temp RH O3_mPa O3_ppmv\n[num] [hPa] [km] [C] [%] [mPa] [ppmv]\n"
        "1 840.0 1.65 21.4 38.0 3.20 0.038\n2 500.0 5.75 -12.5 22.0 2.95 0.059\n"
    )
    df_gml = open_gml_ozonesonde(str(gml_p), as_xarray=False)
    assert len(df_gml) == 2

    igra_multi = (
        "#USM00072403 2024 06 01 12 1130    2               389800 -774700\n"
        "10 -9999 100000   120   225   800    30   180    55\n"
        "20 -9999  85000  1500   120   650 -9999   220   110\n"
        "#USM00072520 2024 06 01 12 1145    1               405300 -802200\n"
        "10 -9999 100000   350   210   750    25   200    45\n"
    )
    igra_p = tmp_path / "multi_site_igra.txt"
    igra_p.write_text(igra_multi)
    df_igra = open_igra2(str(igra_p), as_xarray=False)
    # 2 sites * 2 profiles * 3 obs would have been 12 rows under Cartesian product; must be 3!
    assert len(df_igra) == 3
    assert list(df_igra["siteid"]) == ["USM00072403", "USM00072403", "USM00072520"]
    assert len(SUPPORTED_NATIVE_READERS) == 27
