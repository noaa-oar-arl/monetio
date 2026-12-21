"""Adapter for the optional Rust readers."""

import inspect
import os
from functools import partial
from urllib.parse import urlsplit

from .readers.errors import DependencyMissingError, MalformedInputError, OptionUnsupportedError

_STREAMING = frozenset({"aeronet", "ish", "ish_lite"})
_BYTE_RANGES = frozenset({"hysplit", "pardump"})
_RANGE_BLOCK_SIZE = 64 * 1024


def _open_remote(path, *, storage_options, byte_ranges):
    from .readers.drivers import FileUtility, _store_error

    try:
        fs = FileUtility.get_fs(path, storage_options)
        is_http = urlsplit(path).scheme in {"http", "https"}
        if not byte_ranges:
            if is_http:
                return fs.open(path, "rb", block_size=0)
            return fs.open(path, "rb", block_size=1024 * 1024, cache_type="readahead")
        open_options = {}
        if is_http:
            info = fs.info(path)
            if not info.get("partial", True) or not info.get("size"):
                raise OSError(
                    f"{path}: binary Rust readers require HTTP byte ranges and an object size"
                )
            open_options["size"] = info["size"]
        stream = fs.open(
            path, "rb", block_size=_RANGE_BLOCK_SIZE, cache_type="blockcache", **open_options
        )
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
        inputs = [files] if isinstance(files, (str, os.PathLike)) else files
        if not isinstance(inputs, (list, tuple)) or not inputs:
            raise ValueError(f"{source}: backend='rust' requires one or more file paths")
        paths = [os.fsdecode(os.fspath(path)) for path in inputs]
        if "" in paths:
            raise ValueError(f"{source}: file paths must not be empty")
        remote = [path for path in paths if "://" in path]
        if remote and source not in _STREAMING | _BYTE_RANGES:
            raise OptionUnsupportedError(
                "files", source, cause="this Rust reader requires local file paths"
            )
        if remote and "_opener" not in parameters:
            raise DependencyMissingError(
                "monetio-rust>=0.6", "Upgrade with pip install ./native/monetio-rust"
            )
        if (
            remote
            and source in _STREAMING
            and any(urlsplit(path).path.lower().endswith(".zip") for path in remote)
        ):
            raise OptionUnsupportedError(
                "files", source, cause="remote ZIP archives require local extraction"
            )
        storage_options = options.pop("storage_options", None) if remote else None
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
            options["_opener"] = partial(
                _open_remote,
                storage_options=dict(storage_options or {}),
                byte_ranges=source in _BYTE_RANGES,
            )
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
