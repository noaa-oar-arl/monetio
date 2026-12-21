"""Compare warm local MONETIO reads after checking common scientific values."""

import argparse
import statistics
import tempfile
import time
import warnings
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

import monetio

DATA = Path(__file__).resolve().parents[1] / "tests" / "data"


def expand_aeronet(destination, copies):
    """Repeat a real station file with unique dates across copies."""
    lines = (DATA / "aeronet-AOD15-example.txt").read_bytes().splitlines(keepends=True)
    header_end = next(i + 1 for i, line in enumerate(lines) if line.startswith(b"AERONET_Site,"))
    fields = [line.split(b",", 2) for line in lines[header_end:] if line.strip()]
    dates = {
        date: datetime.strptime(date.decode(), "%d:%m:%Y") for date in {row[1] for row in fields}
    }
    period = (max(dates.values()) - min(dates.values())).days + 1
    with destination.open("wb") as file:
        file.writelines(lines[:header_end])
        for copy in range(copies):
            shifted = {
                text: (date + timedelta(days=period * copy)).strftime("%d:%m:%Y").encode()
                for text, date in dates.items()
            }
            file.writelines(b",".join((site, shifted[date], rest)) for site, date, rest in fields)
    return len(fields) * copies


def median_seconds(read, repetitions):
    durations = []
    for _ in range(repetitions):
        start = time.perf_counter()
        result = read()
        durations.append(time.perf_counter() - start)
        del result
    return statistics.median(durations)


def compare(label, python, rust, check, repetitions):
    check(python(), rust())
    py_time = median_seconds(python, repetitions)
    rust_time = median_seconds(rust, repetitions)
    print(
        f"{label:<28} Python {py_time * 1e3:8.2f} ms   Rust {rust_time * 1e3:8.2f} ms   {py_time / rust_time:.2f}×"
    )


def check_aeronet(python, rust):
    for column in ("time", "siteid", "aod_500nm"):
        np.testing.assert_array_equal(python[column], rust[column])


def check_cdump(python, rust):
    python = python.rename({name: name.strip() for name in python.data_vars})
    for name in ("O3", "time", "latitude", "longitude"):
        np.testing.assert_array_equal(python[name], rust[name])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--copies", type=int, default=128)
    parser.add_argument("--repetitions", type=int, default=7)
    args = parser.parse_args()
    if args.copies < 1 or args.repetitions < 1:
        parser.error("copies and repetitions must be positive")
    with tempfile.TemporaryDirectory() as directory, warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=FutureWarning, module="monetio.readers.hysplit")
        path = Path(directory) / "aeronet.txt"
        count = expand_aeronet(path, args.copies)
        compare(
            f"AERONET ({count:,} rows)",
            lambda: monetio.load("aeronet", files=str(path), as_xarray=False),
            lambda: monetio.load("aeronet", files=path, backend="rust", as_xarray=False),
            check_aeronet,
            args.repetitions,
        )
        path = DATA / "synthetic/hysplit/cdump_1.bin"
        compare(
            "HYSPLIT (fixture)",
            lambda: monetio.load("hysplit", files=str(path), century=2000),
            lambda: monetio.load("hysplit", files=path, backend="rust", century=2000),
            check_cdump,
            args.repetitions,
        )


if __name__ == "__main__":
    main()
