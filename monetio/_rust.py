"""Adapter for the optional local-file Rust readers."""

import inspect
import os

from .readers.errors import DependencyMissingError, MalformedInputError, OptionUnsupportedError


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
    module = binary_lazy if source in {"hysplit", "pardump"} else readers
    reader = getattr(module, entry[1])
    parameters = inspect.signature(reader).parameters

    def read(*, files, **options):
        inputs = [files] if isinstance(files, (str, os.PathLike)) else files
        if not isinstance(inputs, (list, tuple)) or not inputs:
            raise ValueError(f"{source}: backend='rust' requires one or more local file paths")
        paths = [os.fsdecode(os.fspath(path)) for path in inputs]
        if any("://" in path for path in paths):
            raise OptionUnsupportedError(
                "files", source, cause="the Rust backend requires local file paths"
            )
        if "" in paths:
            raise ValueError(f"{source}: file paths must not be empty")
        if options.get("defer") is False and "defer" not in parameters:
            options.pop("defer")
        unsupported = next((option for option in options if option not in parameters), None)
        if unsupported is not None:
            raise OptionUnsupportedError(
                unsupported, source, cause="unsupported by the Rust backend"
            )
        absolute_paths = [os.path.abspath(path) for path in paths]
        try:
            return reader(absolute_paths, **options)
        except _core.MalformedInputError as exc:
            location = next(
                (path for path in absolute_paths if str(exc).startswith(f"{path}:")),
                ", ".join(paths),
            )
            raise MalformedInputError(location, str(exc)) from exc

    return read
