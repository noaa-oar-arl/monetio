import pytest

from monetio.grids import _get_sinu_grid_df, _sinu_grid_latlon_boundary


def test_sinu_grid_df():
    df = _get_sinu_grid_df()

    assert len(df) == 18 * 36
    assert df.ihiv.is_unique
    assert {"h00v00", "h08v05", "h35v17"} < set(df.ihiv)


def test_sinu_grid_latlon_boundary():
    # MODIS tile h08v05 (western US)
    lonmin, latmin, lonmax, latmax = _sinu_grid_latlon_boundary("08", "05")

    assert (lonmin, lonmax) == pytest.approx((-130.5407, -103.9134))
    assert (latmin, latmax) == pytest.approx((30, 40))
