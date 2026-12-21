# MONETIO Rust backend

This optional companion builds the Rust extension independently of the MONETIO package.
Install both from the repository root with Python 3.11+ and Rust 1.89+.

```sh
python -m pip install . ./native/monetio-rust
```

```python
import monetio

aod = monetio.load("aeronet", files="aod.txt", backend="rust")
cdump = monetio.load(
    "hysplit", files=["cdump1", "cdump2"], backend="rust", defer=True, chunks={"time": 4}
)
```

Supply paths to local files or URLs for the remote readers below. Source-specific keywords follow the entry points below, and
binary time range selection uses `drange_ns=(start_ns, end_ns)`. Dask-backed reads cover
packed HYSPLIT concentration files and PARDUMP. PARDUMP builds its index by reading
particle records once up front. Computing a selected Dask chunk reads its records again.
For PARDUMP, group files from one run per load so particle IDs refer to the same
trajectories across files.
Point and profile readers emit CF-1.12 layouts. HYSPLIT uses the heights from its binary
header for the `z` coordinate. Existing Python readers cover globbing and their
source-specific metadata and preprocessing.

## Remote input

```python
observations = monetio.load("aeronet", files=aeronet_url, backend="rust")
concentrations = monetio.load(
    "hysplit", files=cdump_url, backend="rust", defer=True, chunks={"time": 4}
)
```

- AERONET, ISH and ISH-Lite read remote plain text and gzip incrementally. Rust
  retains parsed observations for the final CF dataset. Keep the station filename in
  ISH-Lite URLs so the reader can derive the station ID. ZIP archives are local inputs.
- Packed HYSPLIT cdump and PARDUMP use seekable remote files. An HTTP server must
  support byte-range requests and expose the object size. PARDUMP reads particle
  records while indexing, then fetches the records needed by selected Dask chunks.
  Use immutable files for the lifetime of a deferred dataset.
- MONETIO passes `storage_options` to fsspec. Install the protocol driver for
  S3 or GCS and configure credentials on each Dask worker that reads private data.
  The other Rust readers accept local files.

## Supported formats

| Manifest Source(s) | Format Type | CF-1.12 `featureType` | Python Entry Point |
| :--- | :--- | :--- | :--- |
| **`airnow`** | Pipe-delimited hourly/daily `.dat` | `timeSeries` | `open_airnow` |
| **`aqs`** | EPA AQS hourly/daily `.csv` / `.zip` | `timeSeries` | `open_aqs` |
| **`cems`** | EPA CEMS hourly emissions `.csv` / `.zip` | `timeSeries` | `open_cems` |
| **`openaq`**, **`openaq_v2`**, **`openaq_aws`** | OpenAQ AWS `.csv.gz` & REST `.json` | `timeSeries` | `open_openaq` / `open_openaq_aws` / `open_openaq_json` |
| **`pams`** | EPA PAMS `.json` (string/int FIPS) | `timeSeries` | `open_pams` |
| **`aeronet`** | NASA V3 Direct-Sun & Inversion + native tension spline | `timeSeries` | `open_aeronet` |
| **`skynet`** | `# key: value` + dual delimiter `.AOT` | `timeSeries` | `open_skynet` |
| **`ghcnh`** | NOAA GHCNh `.psv`/`.psv.gz` & `.parquet` | `timeSeries` | `open_ghcnh` |
| **`ish`**, **`ish_lite`** | NOAA ISD 105-byte fixed-width & Lite `.gz` | `timeSeries` | `open_ish` / `open_ish_lite` |
| **`surfrad`**, **`solrad`** | NOAA radiation `.dat` (std + Madison DPIR) | `timeSeries` | `open_surfrad` / `open_solrad` |
| **`crn`** | NOAA USCRN `hourly02`/`daily01`/`subhourly01` | `timeSeries` | `open_crn` |
| **`ndbc`** | NOAA NDBC buoy `realtime2` & `stdmet` `.txt.gz` | `timeSeries` | `open_ndbc` |
| **`ameriflux`** | AmeriFlux / FLUXNET BASE `.csv` | `timeSeries` | `open_ameriflux` |
| **`improve`** | CIRA/FED aerosol `.csv` / pipe / tab | `timeSeries` | `open_improve` |
| **`nadp`** | NADP NTN/MDN/AMoN deposition `.csv` | `timeSeries` | `open_nadp` |
| **`actris`** | EBAS NASA-Ames 1001 space-delimited | `timeSeries` | `open_actris` |
| **`pandora`** (tabular) | Blick L2 3-section `.txt` / `.txt.gz` | `timeSeries` | `open_pandora_txt` |
| **`igra2`** | NCEI raw & derived soundings `.txt.zip` | `timeSeriesProfile` | `open_igra2` |
| **`gml_ozonesonde`** | NOAA GML / SHADOZ `l100` & `.dat` profiles | `timeSeriesProfile` | `open_gml_ozonesonde` |
| **`hytraj`** | HYSPLIT `tdump` ASCII trajectories | `trajectory` | `open_hytraj` |
| **`icartt`** | NASA ICARTT 1001 `.ict` aircraft tracks | `trajectory` | `open_icartt` |
| **`pardump`** | HYSPLIT binary particle dump (eager & lazy) | `trajectory` | `open_pardump` |
| **`hysplit`** | Packed HYSPLIT binary `cdump` 4D grid (eager & lazy) | Gridded 4D CF | `open_hysplit_cdump` |

The GHCNh Parquet path uses pandas and PyArrow for decoding and Rust for CF assembly.
`dataframe_or_dataset_to_cf_dsg` also accepts normalized point tables from other
sources. It expects a single observation axis on dataset inputs.

The format inventory describes available entry points. Format variants, scientific
units and metadata, and CF conformance still need representative archive and
CF-checker coverage before the Rust backend becomes a default.

## Verification

```bash
cargo test --locked --manifest-path native/monetio-rust/Cargo.toml -p monetio-core
python -m pip install pytest 'dask[array,dataframe]'
python -m pytest --import-mode=importlib native/monetio-rust/tests tests/test_rust_backend.py tests/test_rust_remote.py
python scripts/benchmark_rust_backend.py
```
