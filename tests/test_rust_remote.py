"""Remote Rust backend integration, using HTTP with and without byte ranges."""

import gzip
import re
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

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
