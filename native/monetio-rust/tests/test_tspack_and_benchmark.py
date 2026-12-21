import time

import numpy as np
import pandas as pd
from monetio_rust.cf_dsg import dataframe_or_dataset_to_cf_dsg
from monetio_rust.readers import interp_aeronet_aod


def test_tspack_aeronet_aod_interpolation():
    wvs = np.array([340.0, 440.0, 500.0, 675.0, 870.0, 1020.0])
    ae = np.linspace(0.4, 1.8, 100)[:, None]
    aods = 0.4 * (wvs[None, :] / 500.0) ** (-ae)
    aods[5, :] = np.nan

    out = interp_aeronet_aod(wvs, aods, [440.0, 550.0, 870.0], tension=1.5)
    # Verify Fortran-ordered (column-major, e.g. from Pandas df[cols].to_numpy()) 2D arrays match C-order!
    from monetio_rust import _core

    out_fortran = _core.tspack_interp_2d(
        wvs, np.asfortranarray(aods), np.array([440.0, 550.0, 870.0]), 1.5
    )
    np.testing.assert_allclose(out, out_fortran, equal_nan=True)
    assert out.shape == (100, 3)
    assert np.all(np.isnan(out[5]))
    expected_550 = 0.4 * (550.0 / 500.0) ** (-ae[:, 0])
    np.testing.assert_allclose(out[:5, 1], expected_550[:5], rtol=1.5e-2)
    np.testing.assert_allclose(out[6:, 0], aods[6:, 1], rtol=1e-12)


def test_benchmark_rust_scatter_vs_pandas_pivot():
    rng = np.random.default_rng(42)
    n_times = 168
    n_sites = 500
    n_vars = 3
    times = pd.date_range("2024-06-01", periods=n_times, freq="h")
    sites = [f"SITE_{i:04d}" for i in range(n_sites)]

    n_rows = n_times * n_sites * n_vars
    df = pd.DataFrame(
        {
            "time": np.tile(times, n_sites * n_vars),
            "siteid": np.repeat(sites, n_times * n_vars),
            "latitude": rng.uniform(25.0, 49.0, n_rows),
            "longitude": rng.uniform(-124.0, -67.0, n_rows),
            "variable": np.tile(["OZONE", "PM2.5", "NO2"], n_times * n_sites),
            "obs": rng.uniform(0.0, 100.0, n_rows),
        }
    )

    t0 = time.perf_counter()
    ds_rust = dataframe_or_dataset_to_cf_dsg(
        df, feature_type="timeSeries", representation="orthogonal"
    )
    t_rust = time.perf_counter() - t0

    t1 = time.perf_counter()
    _ = df.pivot_table(values="obs", index=["time", "siteid"], columns="variable")
    t_pd = time.perf_counter() - t1

    print(
        f"\n[Benchmark {n_rows:,} rows] Rust CF-DSG scatter: {t_rust:.3f}s | Pandas pivot_table: {t_pd:.3f}s"
    )
    assert dict(ds_rust.sizes) == {"time": n_times, "site": n_sites}
