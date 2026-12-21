import numpy as np
import pandas as pd
import pytest
from monetio_rust import _core
from monetio_rust.cf_dsg import validate_cf_dsg
from monetio_rust.readers import build_aeronet_urls, open_aeronet


def _write_aeronet_v3_direct_sun(path):
    preamble = (
        "AERONET Version 3 Direct Sun Algorithm\n"
        "Level 1.5 Data. Quality Filtered.\n"
        "The following data are cloud cleared and quality controls have been applied\n"
        "Contact: PI=Brent_Holben; email=Brent.N.Holben@nasa.gov\n"
        "AllPoints,AVG=10\n"
    )
    header = (
        "AERONET_Site,Date(dd:mm:yyyy),Time(hh:mm:ss),Day_of_Year,"
        "AOD_1020nm,AOD_870nm,AOD_675nm,AOD_500nm,AOD_440nm,AOD_340nm,"
        "Exact_Wavelengths_of_AOD(um)_500nm,Exact_Wavelengths_of_AOD(um)_Empty,"
        "440-870_Angstrom_Exponent,"
        "Site_Latitude(Degrees),Site_Longitude(Degrees),Site_Elevation(m),Data_Quality_Level\n"
    )
    rows = (
        # Site 1 (GSFC): dusty observation (AOD_1020 > 0.3 and AE < 0.6) + clean observation
        "GSFC,01:08:2024,13:15:20,214,0.42,0.45,0.49,0.55,0.58,0.64,0.5001,-999.0,0.42,38.9925,-76.8398,87.0,lev15\n"
        "GSFC,01:08:2024,14:40:10,214,0.08,0.10,0.14,0.20,0.24,0.32,0.5001,-999.0,1.35,38.9925,-76.8398,87.0,lev15\n"
        # Row with missing coordinates (-999.0) -> must be dropped by scientific hygiene
        "BAD_SITE,01:08:2024,15:00:00,214,0.10,0.12,0.15,0.20,0.25,0.30,0.5000,-999.0,1.20,-999.0,-999.0,-999.0,lev15\n"
        # Site 2 (Mauna_Loa): asynchronous timestamp
        "Mauna_Loa,01:08:2024,18:05:44,214,0.015,0.018,0.022,0.030,0.035,0.045,0.5002,-999.0,1.15,19.5365,-155.5762,3402.0,lev15\n"
    )
    path.write_text(preamble + header + rows)


def _write_aeronet_v3_inversion(path):
    # Inversion files have 6 preamble lines before header
    preamble = (
        "AERONET Inversion Product\n"
        "Version 3: Almucantar Level 1.5\n"
        "Line 3\n"
        "Line 4\n"
        "Line 5\n"
        "Inversion,AVG=10\n"
    )
    header = (
        "AERONET_Site,Date(dd:mm:yyyy),Time(hh:mm:ss),"
        "Single_Scattering_Albedo[440nm],Single_Scattering_Albedo[675nm],"
        "Latitude(Degrees),Longitude(Degrees),Elevation(m)\n"
    )
    rows = "GSFC,01:08:2024,13:30:00,0.92,0.94,38.9925,-76.8398,87.0\n"
    path.write_text(preamble + header + rows)


def test_aeronet_ragged_and_orthogonal_with_fused_tspack_dust_and_diagnostics(tmp_path):
    f = tmp_path / "aeronet_aod15.txt"
    _write_aeronet_v3_direct_sun(f)

    # 1. Default Ragged CF-1.12 timeSeries: 2 valid sites, 3 valid obs (BAD_SITE dropped, _Empty dropped)
    ds_rag = open_aeronet(
        str(f),
        interp_to_aod_values=[500.0, 550.0],
        detect_dust=True,
        add_diagnostics=False,
    )
    validate_cf_dsg(ds_rag, "timeSeries")
    assert dict(ds_rag.sizes) == {"site": 2, "obs": 3}
    assert list(ds_rag["siteid"].values) == ["GSFC", "Mauna_Loa"]
    assert list(ds_rag["row_size"].values) == [2, 1]
    assert "AERONET Version 3 Direct Sun" in ds_rag.attrs["info"]
    assert "exact_wavelengths_of_aod(um)_empty" not in ds_rag.variables

    # Colliding 500nm column renamed to *_orig, and 550nm interpolated smoothly between 500nm and 675nm
    assert "aod_500nm_orig" in ds_rag.data_vars
    assert "exact_wavelengths_of_aod(um)_500nm_orig" in ds_rag.data_vars
    assert "aod_550nm" in ds_rag.data_vars
    assert 0.49 < ds_rag["aod_550nm"].values[0] < 0.55

    # Dust boolean flag: True on first GSFC obs, False on others
    assert list(ds_rag["dust"].values) == [True, False, False]

    # 2. Orthogonal 2D ('time', 'site') + Angstrom 550nm diagnostic + predicate pushdown
    ds_orth = open_aeronet(
        str(f),
        representation="orthogonal",
        add_diagnostics=True,
        siteid="GSFC",
    )
    validate_cf_dsg(ds_orth, "timeSeries")
    assert dict(ds_orth.sizes) == {"time": 2, "site": 1}
    assert "aod_550nm" in ds_orth.data_vars
    expected_550 = 0.55 * (550.0 / 500.0) ** (-0.42)
    assert np.isclose(ds_orth["aod_550nm"].values[0, 0], expected_550, rtol=1e-5)

    # 3. Resampling (`freq='1h'`) & DataFrame (`as_xarray=False`)
    ds_1h = open_aeronet(str(f), freq="1h", siteid="GSFC")
    validate_cf_dsg(ds_1h, "timeSeries")
    assert dict(ds_1h.sizes) == {"time": 2, "site": 1}

    df = open_aeronet(str(f), as_xarray=False)
    assert isinstance(df, pd.DataFrame)
    assert len(df) == 3


def test_aeronet_inversion_and_html_rejection(tmp_path):
    finv = tmp_path / "aeronet_inv.txt"
    _write_aeronet_v3_inversion(finv)
    ds_inv = open_aeronet(str(finv), representation="orthogonal")
    validate_cf_dsg(ds_inv, "timeSeries")
    assert np.isclose(ds_inv["single_scattering_albedo[440nm]"].values[0, 0], 0.92)

    fhtml = tmp_path / "no_data.html"
    fhtml.write_text("<html><body>No AERONET data found</body></html>")
    with pytest.raises(_core.MalformedInputError):
        open_aeronet(str(fhtml))

    urls = build_aeronet_urls("2024-08-01", siteid="GSFC", product="AOD15")
    assert len(urls) == 1
    assert "hour2=23" in urls[0] and "if_no_html=1" in urls[0]
