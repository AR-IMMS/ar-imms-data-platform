from __future__ import annotations

from typing import Type

from arimms_dp.metrics.detectors.base import BaseDetector

_REGISTRY: dict[str, Type[BaseDetector]] = {}


def register_detector(name: str, cls: Type[BaseDetector]) -> None:
    _REGISTRY[name] = cls


def create_detector(name: str) -> BaseDetector:
    if name not in _REGISTRY:
        raise KeyError(f"unknown detector {name!r}; available={sorted(_REGISTRY.keys())}")
    return _REGISTRY[name]()


def list_detectors() -> list[str]:
    return sorted(_REGISTRY.keys())
