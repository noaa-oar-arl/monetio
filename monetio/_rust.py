"""Adapter for the optional Rust readers."""

import inspect
import os
import shutil
from functools import partial
from tempfile import SpooledTemporaryFile
from urllib.parse import urlsplit

from ._rust_catalog import resolve_files
from .readers.errors import DependencyMissingError, MalformedInputError, OptionUnsupportedError

_BYTE_RANGES = frozenset({"hysplit", "pardump"})
_RANGE_BLOCK_SIZE = 64 * 1024
_ARCHIVE_BLOCK_SIZE = 1024 * 1024


def _spool_remote(fs, path):
    archive = SpooledTemporaryFile(max_size=8 * _ARCHIVE_BLOCK_SIZE, mode="w+b")
    try:
        with fs.open(path, "rb", block_size=0) as stream:
            shutil.copyfileobj(stream, archive, length=_ARCHIVE_BLOCK_SIZE)
        archive.seek(0)
        return archive
    except BaseException:
        archive.close()
        raise


def _open_remote(path, *, storage_options, byte_ranges):
    from .readers.drivers import FileUtility, _store_error

    try:
        fs = FileUtility.get_fs(path, storage_options)
        url = urlsplit(path)
        is_http = url.scheme in {"http", "https"}
        seekable_format = url.path.lower().endswith((".zip", ".parquet"))
        if not byte_ranges and not seekable_format:
            if is_http:
                return fs.open(path, "rb", block_size=0)
            return fs.open(path, "rb", block_size=_ARCHIVE_BLOCK_SIZE, cache_type="readahead")
        open_options = {}
        if is_http:
            info = fs.info(path)
            if not info.get("partial", True) or not info.get("size"):
                if byte_ranges:
                    raise OSError(
                        f"{path}: binary Rust readers require HTTP byte ranges and an object size"
                    )
                return _spool_remote(fs, path)
            open_options["size"] = info["size"]
        block_size = _RANGE_BLOCK_SIZE if byte_ranges else _ARCHIVE_BLOCK_SIZE
        stream = fs.open(path, "rb", block_size=block_size, cache_type="blockcache", **open_options)
        if not stream.seekable():
            stream.close()
            raise OSError(f"{path}: binary Rust readers require a seekable object with byte ranges")
        return stream
    except Exception as exc:
        annotated = _store_error(exc, path)
        if annotated is exc:
            raise
        raise annotated from exc


def open_dataset(source):
    """Resolve a native reader without importing the default reader."""
    try:
        from monetio_rust import _core, binary_lazy, readers
    except ImportError as exc:
        raise DependencyMissingError(
            "monetio-rust", "pip install ./native/monetio-rust from the MONETIO checkout"
        ) from exc

    key = "pandora_txt" if source == "pandora" else source
    entry = readers.SUPPORTED_NATIVE_READERS.get(key)
    if entry is None:
        raise OptionUnsupportedError("backend='rust'", source)
    module = binary_lazy if source in _BYTE_RANGES else readers
    reader = getattr(module, entry[1])
    parameters = inspect.signature(reader).parameters

    def read(*, files, **options):
        storage_options = dict(options.pop("storage_options", None) or {})
        opener = partial(
            _open_remote, storage_options=storage_options, byte_ranges=source in _BYTE_RANGES
        )
        if files is None:
            files = resolve_files(source, options, storage_options, opener)
            if files is not None and not isinstance(files, (str, os.PathLike)):
                files = list(files)
        inputs = [files] if isinstance(files, (str, os.PathLike)) else files
        if not isinstance(inputs, (list, tuple)) or not inputs:
            raise ValueError(f"{source}: backend='rust' requires one or more file paths")
        paths = [os.fsdecode(os.fspath(path)) for path in inputs]
        if "" in paths:
            raise ValueError(f"{source}: file paths must not be empty")
        paths = _expand_patterns(paths, storage_options)
        if source == "igra2":
            add_metadata = options.pop("add_metadata", False)
            if (
                add_metadata
                and options.get("stations_df") is None
                and options.get("station_list_file") is None
            ):
                from .readers.igra2 import IGRA2Reader

                options["station_list_file"] = IGRA2Reader().station_list_url
        if (
            source == "airnow"
            and options.pop("add_metadata", False)
            and options.get("stations_df") is None
        ):
            from .readers.epa_utils import read_monitor_file

            options["stations_df"] = read_monitor_file(airnow=True)
        remote = any("://" in path for path in paths) or any(
            "://" in os.fsdecode(os.fspath(options[name]))
            for name in ("station_list_file", "stations_file")
            if options.get(name) is not None
        )
        if remote and not hasattr(readers, "_filename"):
            raise DependencyMissingError(
                "monetio-rust>=0.7", "Upgrade with pip install ./native/monetio-rust"
            )
        if options.get("defer") is False and "defer" not in parameters:
            options.pop("defer")
        unsupported = next(
            (option for option in options if option not in parameters or option.startswith("_")),
            None,
        )
        if unsupported is not None:
            raise OptionUnsupportedError(
                unsupported, source, cause="unsupported by the Rust backend"
            )
        if remote:
            options["_opener"] = opener
        absolute_paths = [path if "://" in path else os.path.abspath(path) for path in paths]
        try:
            return reader(absolute_paths, **options)
        except _core.MalformedInputError as exc:
            location = next(
                (path for path in absolute_paths if str(exc).startswith(f"{path}:")),
                ", ".join(paths),
            )
            raise MalformedInputError(location, str(exc)) from exc

    return read


def _expand_patterns(paths, storage_options):
    from .readers.drivers import FileUtility

    expanded = []
    for path in paths:
        if (
            urlsplit(path).scheme not in {"http", "https"}
            and any(char in path for char in "*?")
            and not os.path.exists(path)
        ):
            expanded.extend(FileUtility.expand_paths(path, storage_options=storage_options))
        else:
            expanded.append(path)
    return expanded
