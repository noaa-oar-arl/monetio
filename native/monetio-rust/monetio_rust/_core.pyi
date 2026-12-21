from collections.abc import Callable
from typing import IO, Any

import numpy as np
import numpy.typing as npt

class MalformedInputError(ValueError): ...

def build_cf_timeseries_indexed(
    times_ns: npt.NDArray[np.int64],
    site_codes: npt.NDArray[np.uint32],
    unique_sites: list[str],
    latitudes: npt.NDArray[np.float64] | None = None,
    longitudes: npt.NDArray[np.float64] | None = None,
    elevations: npt.NDArray[np.float64] | None = None,
    wide_vars: dict[str, npt.NDArray[np.float64]] | None = None,
    long_var_codes: npt.NDArray[np.uint32] | None = None,
    unique_vars: list[str] | None = None,
    long_values: npt.NDArray[np.float64] | None = None,
) -> dict[str, Any]: ...
def build_cf_timeseries_orthogonal(
    times_ns: npt.NDArray[np.int64],
    site_ids: list[str],
    latitudes: npt.NDArray[np.float64] | None = None,
    longitudes: npt.NDArray[np.float64] | None = None,
    elevations: npt.NDArray[np.float64] | None = None,
    wide_vars: dict[str, npt.NDArray[np.float64]] | None = None,
    long_var_names: list[str] | None = None,
    long_values: npt.NDArray[np.float64] | None = None,
) -> dict[str, Any]: ...
def build_cf_ragged(
    instance_ids: list[str],
    times_ns: npt.NDArray[np.int64],
    vars: dict[str, npt.NDArray[np.float64]],
    latitudes: npt.NDArray[np.float64] | None = None,
    longitudes: npt.NDArray[np.float64] | None = None,
    elevations: npt.NDArray[np.float64] | None = None,
    contiguous: bool = True,
    coords_on_instance: bool = False,
) -> dict[str, Any]: ...
def build_cf_ragged_indexed(
    times_ns: npt.NDArray[np.int64],
    site_codes: npt.NDArray[np.uint32],
    unique_sites: list[str],
    var_codes: npt.NDArray[np.uint32],
    unique_vars: list[str],
    values: npt.NDArray[np.float64],
    latitudes: npt.NDArray[np.float64] | None = None,
    longitudes: npt.NDArray[np.float64] | None = None,
    elevations: npt.NDArray[np.float64] | None = None,
    contiguous: bool = True,
) -> dict[str, Any]: ...
def scan_cdump_index(
    path: str,
    drange_ns: tuple[int, int] | None = None,
    century: int | None = None,
    sample_time_stamp: str = "start",
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_cdump_chunk(
    path: str,
    block_tuples: list[tuple[int, int, int, int]],
    shape: tuple[int, int, int, int],
    opener: Callable[[str], IO[bytes]] | None = None,
) -> npt.NDArray[np.float32]: ...
def read_cdump_eager(
    path: str,
    drange_ns: tuple[int, int] | None = None,
    century: int | None = None,
    sample_time_stamp: str = "start",
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def scan_pardump_index(
    path: str,
    drange_ns: tuple[int, int] | None = None,
    century: int = 2000,
    sorti_filter: list[int] | None = None,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_pardump_records(
    path: str,
    records: list[tuple[int, int, int]],
    sorti_filter: list[int] | None = None,
    trajectory_ids: list[int] | None = None,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_igra2_station_list(
    path: str, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_igra2(
    files: list[str],
    derived: bool = False,
    drange_ns: tuple[int, int] | None = None,
    siteids: list[str] | None = None,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_ghcnh_station_list(
    path: str,
    siteids: list[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    countries: list[str] | None = None,
    states: list[str] | None = None,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_ghcnh_psv(
    files: list[str],
    variables: list[str] | None = None,
    quality_filter: bool = True,
    orthogonal: bool = True,
    drange_ns: tuple[int, int] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    siteids: list[str] | None = None,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_ish(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_ish_lite(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_pandora_txt(
    files: list[str],
    allowed_qa_flags: list[int] | None = None,
    drop_qa_rows: bool = False,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_hytraj(
    files: list[str],
    renumber: bool = False,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_surfrad(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_solrad(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_pams_json(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_openaq_json(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_nasa_ames(
    files: list[str],
    comma_delimited: bool = False,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_skynet(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_airnow(
    files: list[str],
    orthogonal: bool = True,
    station_coords: dict[str, tuple[float, float]] | None = None,
    bad_utcoffset: str = "drop",
    drange_ns: tuple[int, int] | None = None,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_aqs(
    files: list[str],
    orthogonal: bool = True,
    drange_ns: tuple[int, int] | None = None,
    siteids: list[str] | None = None,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_cems(
    files: list[str],
    orthogonal: bool = True,
    drange_ns: tuple[int, int] | None = None,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_openaq_aws_csv(
    files: list[str],
    orthogonal: bool = False,
    harmonize_units: bool = True,
    drange_ns: tuple[int, int] | None = None,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_crn(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_ameriflux(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_ndbc(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_improve(
    files: list[str],
    orthogonal: bool = True,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def read_nadp(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_gml_ozonesonde(
    files: list[str], tolerate_input: bool = False, opener: Callable[[str], IO[bytes]] | None = None
) -> dict[str, Any]: ...
def read_aeronet(
    files: list[str],
    orthogonal: bool = False,
    interp_wvs: list[float] | None = None,
    tension: float = 0.0,
    detect_dust: bool = False,
    drange_ns: tuple[int, int] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    siteids: list[str] | None = None,
    tolerate_input: bool = False,
    opener: Callable[[str], IO[bytes]] | None = None,
) -> dict[str, Any]: ...
def tspack_interp_2d(
    source_wvs: npt.NDArray[np.float64],
    values_2d: npt.NDArray[np.float64],
    target_wvs: npt.NDArray[np.float64],
    tension: float = 0.0,
) -> npt.NDArray[np.float64]: ...
