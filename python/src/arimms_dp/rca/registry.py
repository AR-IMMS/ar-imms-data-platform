from __future__ import annotations

from typing import Type

from arimms_dp.rca.base import BaseRCARanker

_REGISTRY: dict[str, Type[BaseRCARanker]] = {}


def register_ranker(name: str, cls: Type[BaseRCARanker]) -> None:
    _REGISTRY[name] = cls


def create_ranker(name: str) -> BaseRCARanker:
    if name not in _REGISTRY:
        raise KeyError(f"unknown RCA ranker {name!r}; available={sorted(_REGISTRY.keys())}")
    return _REGISTRY[name]()


def list_rankers() -> list[str]:
    return sorted(_REGISTRY.keys())
