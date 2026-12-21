import os
from pathlib import Path

import pandas as pd
import pytest

from monetio import ish
from monetio.util import _get_pandas_version

PD_GTE_3 = _get_pandas_version() >= (3, 0)


def test_ish_read_history():
    dates = pd.date_range("2020-09-01", "2020-09-02")
    ish_ = ish.ISH()
    ish_.dates = dates
    ish_.read_ish_history()

    df = ish_.history

    assert len(df) > 0
    assert {"latitude", "longitude", "begin", "end"} < set(df.columns)
    for col in ["begin", "end"]:
        assert df[col].dtype == ("datetime64[us]" if PD_GTE_3 else "datetime64[ns]")
        assert (df[col].dt.hour == 0).all()

    assert df.station_id.nunique() == len(df), "unique ID for station"

    # Ensure docstring info matches this
    x = df.usaf.value_counts()
    assert sorted(x[x == 2].index) == ["720481", "722158", "725244"]
    assert x[x.index != "999999"].max() == 2
    x = df.wban.value_counts()
    assert sorted(x[x == 2].index) == ["13752", "23176", "24267", "41231", "41420"]
    assert x[x.index != "99999"].max() == 2
    assert (df.usaf == "999999").sum() > 100
    assert (df.wban == "99999").sum() > 10_000


@pytest.mark.parametrize("download", [False, True])
def test_ish_one_site(download):
    dates = pd.date_range("2020-09-01", "2020-09-02")
    site = "72224400358"  # "College Park AP"

    df = ish.add_data(dates, site=site, download=download)

    if download:
        p = Path("isd.722244-00358-2020")
        assert p.is_file()
        os.remove(p)

    assert (df.nunique()[["usaf", "wban"]] == 1).all(), "one site"
    assert (df.usaf + df.wban).iloc[0] == site, "correct site"
    assert (df.time.diff().dropna() == pd.Timedelta("1h")).all(), "hourly data"
    assert len(df) == 24, "resampled from sub-hourly, so no hour 0 on second day"

    assert {
        "usaf",
        "wban",
        "latitude",
        "longitude",
        "country",
        "state",
    } < set(df.columns), "useful site metadata"
    assert {
        "time",
        "wdir",
        "ws",
        "ceiling",
        "vsb",
        "t",
        "dpt",
        "p",
    } < set(df.columns), "data columns"
    assert (df.t < 100).all(), "temp in degC"
    assert (df.dpt < 100).all(), "temp in degC"
    assert (df.vsb == 99999).sum() == 0


def test_ish_no_resample():
    dates = pd.date_range("2020-09-01", "2020-09-02")
    site = "72224400358"  # "College Park AP"

    df = ish.add_data(dates, site=site, resample=False)

    assert (df.time.diff().dropna() < pd.Timedelta("1h")).all()
    assert len(df) > 24
    assert sum(col.endswith("_quality") for col in df.columns) == 8


def test_ish_one_state_partially_empty():
    dates = pd.date_range("2020-09-01", "2020-09-02")
    state = "DE"

    ish_ = ish.ISH()
    ish_.dates = dates
    ish_.read_ish_history()
    meta = ish_.history
    all_sites = sorted(meta.query("state == @state").station_id)  # 8 sites

    df = ish.add_data(dates, state=state, n_procs=2)
    assert len(df) >= 1
    sites = sorted(df.siteid.unique())
    assert set(all_sites) - set(sites) == {
        "99816999999"
    }, "one empty site not included in state results"  # "Delaware Reserve"


@pytest.mark.parametrize("resample", [False, True])
def test_ish_one_site_empty(resample):
    dates = pd.date_range("2020-09-01", "2020-09-02")
    site = "99816999999"  # "Delaware Reserve"

    df = ish.add_data(dates, site=site, resample=resample)
    assert df.empty


def test_ish_resample():
    dates = pd.date_range("2020-09-01", "2020-09-02")
    site = "72224400358"  # "College Park AP"
    freq = "3h"

    df = ish.add_data(dates, site=site, resample=True, window=freq)

    assert (df.time.diff().dropna() == pd.Timedelta(freq)).all()
    assert len(df) == 8


@pytest.mark.parametrize("meta", ["country", "state", "site"])
def test_ish_invalid_subset(meta):
    dates = pd.date_range("2020-09-01", "2020-09-02")
    with pytest.raises(ValueError, match="^No data URLs found"):
        _ = ish.add_data(dates, **{meta: "asdf"})


def test_ish_error_on_multiple_subset_options():
    dates = pd.date_range("2020-09-01", "2020-09-02")
    with pytest.raises(ValueError, match="^Only one of "):
        ish.add_data(dates, site="72224400358", state="MD")


def test_ish_read_url_direct():
    url = "https://noaa-isd-pds.s3.amazonaws.com/data/2020/717490-99999-2020.gz"
    ish_ = ish.ISH()

    df = ish_.read_data_frame(url)

    assert len(df) > 0
    assert (df.time.dt.year == 2020).all()

    orig_names, _ = zip(*ish.ISH.DTYPES)
    assert set(df.columns) - set(orig_names) == {"time"}
    assert set(orig_names) - set(df.columns) == {"date", "htime", "latitude", "longitude"}

    assert type(df.t_quality[0]) is str


def test_ish_small_timeout_fails():
    dates = pd.date_range("2020-09-01", "2020-09-02")
    site = "72224400358"  # "College Park AP"

    with pytest.raises(RuntimeError, match="^Failed to connect"):
        ish.add_data(dates, site=site, request_timeout=1e-6, request_retries=0)


def test_ish_bad_retries_error():
    dates = pd.date_range("2020-09-01", "2020-09-02")
    site = "72224400358"  # "College Park AP"

    with pytest.raises(ValueError, match="^`request_retries` must be >= 0"):
        ish.add_data(dates, site=site, request_retries=-1)


@pytest.mark.parametrize("missing_year", [False, True])
def test_ish_build_urls(monkeypatch, missing_year):
    ish_ = ish.ISH()
    dates = pd.to_datetime(["2019-12-31", "2020-01-01", "2020-01-02"])
    sites = pd.DataFrame({"usaf": ["722244", "998169"], "wban": ["00358", "99999"]})
    listed = []

    def ls(path):
        listed.append(path)
        if path == "noaa-isd-pds/data/2019/":
            if missing_year:
                raise FileNotFoundError(path)
            return ["noaa-isd-pds/data/2019/722244-00358-2019.gz"]
        assert path == "noaa-isd-pds/data/2020/"
        return [
            "noaa-isd-pds/data/2020/722244-00358-2020.gz",
            "noaa-isd-pds/data/2020/999999-99999-2020.gz",
            "noaa-isd-pds/data/2020/998169-99999-2020.txt",
        ]

    monkeypatch.setattr(ish_.fs, "ls", ls)
    ish_.dates = dates
    ish_.history = sites
    urls = ish_.build_urls()

    expected = ["https://noaa-isd-pds.s3.amazonaws.com/data/2020/722244-00358-2020.gz"]
    if not missing_year:
        expected.insert(0, "https://noaa-isd-pds.s3.amazonaws.com/data/2019/722244-00358-2019.gz")
    assert urls.columns.tolist() == ["name"]
    assert urls.name.tolist() == expected
    assert listed == ["noaa-isd-pds/data/2019/", "noaa-isd-pds/data/2020/"]


def test_ish_build_urls_all_missing(monkeypatch):
    ish_ = ish.ISH()

    def ls(path):
        raise FileNotFoundError(path)

    monkeypatch.setattr(ish_.fs, "ls", ls)
    urls = ish_.build_urls(
        dates=pd.date_range("2020-09-01", "2020-09-02"),
        sites=pd.DataFrame({"usaf": ["722244"], "wban": ["00358"]}),
    )
    assert urls.columns.tolist() == ["name"]
    assert urls.empty


def test_ish_build_urls_listing_error(monkeypatch):
    ish_ = ish.ISH()

    def ls(path):
        raise PermissionError(path)

    monkeypatch.setattr(ish_.fs, "ls", ls)
    with pytest.raises(PermissionError):
        ish_.build_urls(
            dates=pd.date_range("2020-09-01", "2020-09-02"),
            sites=pd.DataFrame({"usaf": ["722244"], "wban": ["00358"]}),
        )
