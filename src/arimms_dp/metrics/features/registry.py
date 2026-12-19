from __future__ import annotations

from typing import Callable

import pyarrow as pa

FeaturePluginFn = Callable[[pa.Table], dict[str, list[float]]]

_PLUGINS: dict[str, FeaturePluginFn] = {}


def register_plugin(name: str, fn: FeaturePluginFn) -> None:
    _PLUGINS[name] = fn


def get_plugin(name: str) -> FeaturePluginFn:
    if name not in _PLUGINS:
        raise KeyError(f"unknown feature plugin {name!r}")
    return _PLUGINS[name]


def list_plugins() -> list[str]:
    return sorted(_PLUGINS.keys())
