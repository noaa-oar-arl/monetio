"""MONETIO Rust Core & Pure CF-1.12 DSG Package (strictly lazy init).

Importing ``monetio_rust`` MUST NOT eagerly import ``_core``, ``xarray``,
``pandas``, or ``dask`` (Constitution C-1.1).
"""

from __future__ import annotations

import importlib

__version__ = "0.6.0"

_LAZY_SUBMODULES = frozenset({"cf_dsg", "binary_lazy", "readers"})

__all__ = ["__version__", "cf_dsg", "binary_lazy", "readers"]


def __getattr__(name: str):
    if name in _LAZY_SUBMODULES:
        mod = importlib.import_module(f"monetio_rust.{name}")
        globals()[name] = mod
        return mod
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
