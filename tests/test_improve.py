import pandas as pd
import pytest

from monetio import improve

HEADER = "Dataset,SiteCode,Date,ParamCode,POC,Val,Unit,MDL,Latitude,Longitude,State,EPACode"


def write_improve(path, vals, *, mdl="0.01", preamble="", delimiter=","):
    """Write a small file in the FED "skinny" format, one row per value."""
    lines = [HEADER]
    for i, val in enumerate(vals, start=1):
        lines.append(
            f"IMPAER,ACAD1,202401{i:02d},SO4f,1,{val},ug/m3,{mdl},44.37,-68.26,ME,230090103"
        )
    if mdl is None:
        lines = [",".join(x for j, x in enumerate(line.split(",")) if j != 7) for line in lines]
    text = preamble + "\n".join(lines).replace(",", delimiter) + "\n"
    path.write_text(text)
    return path


@pytest.mark.parametrize("preamble", ["", "Some metadata\nData\n"], ids=["data-only", "metadata"])
@pytest.mark.parametrize("delimiter", [",", "\t"], ids=["comma", "tab"])
def test_add_data(tmp_path, preamble, delimiter):
    fp = write_improve(tmp_path / "x.txt", ["0.5", "0.25"], preamble=preamble, delimiter=delimiter)

    df = improve.add_data(fp, delimiter=delimiter)

    assert df.time.tolist() == [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")]
    assert df.obs.tolist() == [0.5, 0.25]
    assert (df.siteid == "ACAD1").all()
    assert (df.epaid == "230090103").all()


@pytest.mark.parametrize("missing", ["-999", "-999.0"], ids=["int", "float"])
@pytest.mark.parametrize("mdl", ["0.01", None], ids=["mdl", "no-mdl"])
def test_missing_values_masked(tmp_path, missing, mdl):
    # With "-999" the whole column is read as integers
    fp = write_improve(tmp_path / "x.txt", ["5", missing], mdl=mdl)

    df = improve.add_data(fp, delimiter=",")

    assert df.obs.iloc[0] == 5
    assert pd.isna(df.obs.iloc[1])


def test_below_detection_limit_masked(tmp_path):
    fp = write_improve(tmp_path / "x.txt", ["0.5", "0.001"], mdl="0.01")

    df = improve.add_data(fp, delimiter=",")

    assert df.obs.iloc[0] == 0.5
    assert pd.isna(df.obs.iloc[1])
