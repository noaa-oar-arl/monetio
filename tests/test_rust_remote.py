"""Remote Rust backend integration, using HTTP with and without byte ranges."""

import gzip
import io
import json
import re
import zipfile
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd
import pytest
import xarray as xr

import monetio

DATA = Path(__file__).parent / "data"
pytestmark = pytest.mark.usefixtures("native")


@pytest.fixture
def native():
    pytest.importorskip("monetio_rust._core")


@pytest.fixture
def http_files():
    files = {}
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def respond(self, include_body):
            path = urlsplit(self.path).path
            if path not in files:
                self.send_error(404)
                return
            payload, supports_ranges = files[path]
            content = payload
            range_header = self.headers.get("Range")
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", range_header or "")
            if match and supports_ranges:
                start, end = map(int, match.groups())
                end = min(end, len(payload) - 1)
                content = payload[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(payload)}")
            else:
                self.send_response(200)
            if supports_ranges:
                self.send_header("Accept-Ranges", "bytes")
            else:
                self.send_header("Accept-Ranges", "none")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            requests.append(
                (self.command, path, range_header, len(content), self.headers.get("X-Test"))
            )
            if include_body:
                self.wfile.write(content)

        def do_HEAD(self):
            self.respond(False)

        def do_GET(self):
            self.respond(True)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server, ThreadPoolExecutor(1) as pool:
        pool.submit(server.serve_forever)
        try:
            yield f"http://127.0.0.1:{server.server_port}", files, requests
        finally:
            server.shutdown()


@pytest.mark.parametrize(
    ("source", "relative", "compress"),
    [
        ("aeronet", "aeronet-AOD15-example.txt", False),
        ("ish", "samples/ish/040520-99999-2025.dat", False),
        ("ish_lite", "samples/ish_lite/040520-99999-2025.txt", True),
    ],
)
def test_remote_tabular_without_range_support(http_files, source, relative, compress):
    base, files, requests = http_files
    local = DATA / relative
    path = "/" + local.name + (".gz" if compress else "")
    payload = local.read_bytes()
    files[path] = (gzip.compress(payload) if compress else payload, False)
    expected = monetio.load(source, files=local, backend="rust")
    actual = monetio.load(
        source,
        files=f"{base}{path}?v=1",
        backend="rust",
        storage_options={"headers": {"X-Test": "transport"}},
    )
    xr.testing.assert_equal(actual, expected)
    gets = [request for request in requests if request[0] == "GET"]
    assert len(gets) == 1
    assert gets[0][2] is None
    assert gets[0][4] == "transport"


@pytest.mark.parametrize(
    ("source", "relative", "variable", "axis"),
    [
        ("hysplit", "hysplit/cdump_1.bin", "O3", "time"),
        ("pardump", "pardump/PARDUMP.bin", "pmass", "obs"),
    ],
)
def test_remote_binary_eager_and_selected_chunk(
    http_files, monkeypatch, source, relative, variable, axis
):
    from monetio import _rust

    monkeypatch.setattr(_rust, "_RANGE_BLOCK_SIZE", 64)
    base, files, requests = http_files
    local = DATA / "synthetic" / relative
    payload = local.read_bytes()
    files["/input.bin"] = (payload, True)
    url = f"{base}/input.bin"
    expected = monetio.load(source, files=local, backend="rust")
    actual = monetio.load(source, files=url, backend="rust")
    xr.testing.assert_equal(actual, expected)

    lazy = monetio.load(source, files=url, backend="rust", defer=True)
    local_lazy = monetio.load(source, files=local, backend="rust", defer=True)
    assert lazy[variable].chunks
    requests.clear()
    xr.testing.assert_equal(
        lazy[variable].isel({axis: -1}).compute(),
        local_lazy[variable].isel({axis: -1}).compute(),
    )
    gets = [request for request in requests if request[0] == "GET"]
    assert gets and all(request[2] is not None for request in gets)
    assert sum(request[3] for request in gets) < len(payload)


def test_corrupt_remote_gzip_rolls_back_rows_when_tolerated(http_files):
    base, files, _ = http_files
    path = "/123456-01234-2024.gz"
    records = b"2024 01 01 00 120 110 10000 180 27 6 0 0\n" * 1000
    files[path] = (gzip.compress(records)[:-4], False)
    local = DATA / "samples/ish_lite/040520-99999-2025.txt"
    expected = monetio.load("ish_lite", files=local, backend="rust")
    actual = monetio.load("ish_lite", files=[base + path, local], backend="rust", tolerate="input")
    xr.testing.assert_equal(actual, expected)
    assert path in actual.attrs["history"]


def test_remote_binary_requires_seekable_http(http_files):
    base, files, requests = http_files
    files["/cdump"] = ((DATA / "synthetic/hysplit/cdump_1.bin").read_bytes(), False)
    with pytest.raises(OSError, match="byte ranges"):
        monetio.load("hysplit", files=f"{base}/cdump", backend="rust")
    assert all(request[0] == "HEAD" for request in requests)


def _zip(member, payload):
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as zipped:
        zipped.writestr(member, payload)
    return archive.getvalue()


def test_igra2_catalog_reads_zip_from_non_range_server(http_files, monkeypatch):
    from monetio.readers.igra2 import IGRA2Reader

    base, files, requests = http_files
    sid = "AEM00041217"
    local = DATA / f"samples/igra2/{sid}.dat"
    path = f"/{sid}-data.txt.zip"
    files[path] = (_zip(local.name, local.read_bytes()), False)

    def urls(self, *, sites, derived):
        assert (sites, derived) == (sid, False)
        return [base + path]

    monkeypatch.setattr(IGRA2Reader, "build_urls", urls)
    expected = monetio.load("igra2", files=local, backend="rust", site=sid)
    remote = monetio.load("igra2", backend="rust", site=sid, add_metadata=False)
    xr.testing.assert_equal(remote, expected)
    gets = [request for request in requests if request[0] == "GET"]
    assert len(gets) == 1 and gets[0][2] is None


def test_aqs_catalog_reads_zip_with_http_ranges(http_files, monkeypatch):
    from monetio.readers import aqs

    base, files, requests = http_files
    local = DATA / "samples/aqs/daily_88502_1998.csv"
    path = "/daily_88502_1998.zip"
    files[path] = (_zip(local.name, local.read_bytes()), True)

    def urls(params, dates, *, daily):
        assert params == ["PM2.5_FRM"]
        assert dates == ["1998-01-01", "1998-12-31"] and daily
        return [base + path], [path.lstrip("/")]

    monkeypatch.setattr(aqs, "build_urls", urls)
    dates = ["1998-01-01", "1998-12-31"]
    expected = monetio.load("aqs", files=local, backend="rust", dates=dates)
    remote = monetio.load("aqs", backend="rust", dates=dates, param="PM2.5_FRM", daily=True)
    xr.testing.assert_equal(remote, expected)
    gets = [request for request in requests if request[0] == "GET"]
    assert gets and all(request[2] is not None for request in gets)


def test_airnow_catalog_reads_hourly_observations(http_files, monkeypatch):
    from monetio.readers import airnow

    base, files, _ = http_files
    local = DATA / "samples/airnow/HourlyData_2023010100.dat"
    files["/" + local.name] = (local.read_bytes(), False)

    def urls(dates, *, daily):
        assert dates == "2023-01-01T00:00" and not daily
        return pd.Series([base + "/" + local.name]), pd.Series([local.name])

    monkeypatch.setattr(airnow, "build_urls", urls)
    expected = monetio.load("airnow", files=local, backend="rust")
    actual = monetio.load("airnow", backend="rust", dates="2023-01-01T00:00", add_metadata=False)
    xr.testing.assert_equal(actual, expected)


@pytest.mark.parametrize("layout", ["psv", "parquet"])
def test_ghcnh_catalog_preserves_station_selection_and_quality_masking(
    http_files, monkeypatch, tmp_path, layout
):
    from monetio.readers import ghcnh

    base, files, _ = http_files
    data = pd.DataFrame(
        {
            "STATION": ["USW00014739", "USW00014739"],
            "DATE": ["2024-01-01T00:00:00", "2024-01-01T01:00:00"],
            "LATITUDE": [42.75, 42.75],
            "LONGITUDE": [-73.8, -73.8],
            "ELEVATION": [85.0, 85.0],
            "temperature": [1.0, 7.0],
            "temperature_Quality_Code": ["", "X"],
        }
    )
    path = f"/test.{layout}"
    local = tmp_path / path[1:]
    if layout == "psv":
        data.to_csv(local, sep="|", index=False)
    else:
        data.to_parquet(local)
    files[path] = (local.read_bytes(), layout == "parquet")
    stations = pd.DataFrame(
        {"siteid": ["USW00014739", "CA000000000"], "country": ["US", "CA"], "state": ["NY", "ON"]}
    )
    monkeypatch.setattr(ghcnh, "read_station_list", lambda **kwargs: stations)

    def urls(dates, selected, *, layout):
        assert dates[0] == pd.Timestamp("2024-01-01")
        assert list(selected["siteid"]) == ["USW00014739"]
        return [f"{base}/test.{layout}?version=1"]

    monkeypatch.setattr(ghcnh, "build_urls", urls)
    kwargs = {"backend": "rust", "variables": ["temperature"], "dates": "2024-01-01"}
    expected = monetio.load("ghcnh", files=local, **kwargs)
    actual = monetio.load("ghcnh", layout=layout, country="US", state="NY", **kwargs)
    xr.testing.assert_equal(actual, expected)
    assert actual.temperature.isnull().sum().item() == 1


def test_remote_openaq_jsonl(http_files):
    base, files, _ = http_files
    rows = [
        {
            "location": "sample station",
            "parameter": "pm25",
            "value": value,
            "unit": "µg/m³",
            "date": {"utc": f"2024-01-01T0{idx}:00:00Z"},
            "coordinates": {"latitude": 40.0, "longitude": -105.0},
        }
        for idx, value in enumerate([1.0, 2.0])
    ]
    payload = gzip.compress(b"\n".join(json.dumps(row).encode() for row in rows))
    files["/observations.ndjson.gz"] = (payload, False)
    ds = monetio.load("openaq", files=f"{base}/observations.ndjson.gz", backend="rust")
    assert ds.pm25.sel(site=0).values.tolist() == [1.0, 2.0]


def test_rust_backend_expands_remote_filesystem_glob():
    import fsspec

    fs = fsspec.filesystem("memory")
    path = "memory://rust-remote-fixtures/station.psv"
    fs.pipe_file(
        path, b"STATION|DATE|LATITUDE|LONGITUDE|temperature\nNY|2024-01-01T00:00:00|42|-73|2\n"
    )
    try:
        ds = monetio.load(
            "ghcnh",
            files="memory://rust-remote-fixtures/*.psv",
            backend="rust",
            variables=["temperature"],
        )
        assert ds.temperature.item() == 2.0
    finally:
        fs.rm(path)
