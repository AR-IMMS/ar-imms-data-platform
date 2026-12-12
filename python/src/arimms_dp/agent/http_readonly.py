from __future__ import annotations

from typing import Any
from urllib.parse import urlparse

import httpx


class ReadOnlyViolationError(PermissionError):
    """Raised when code attempts a non-GET HTTP method through the read-only client."""


class AllowlistViolationError(PermissionError):
    """Raised when a GET request targets an unapproved host/port/scheme."""


class ReadOnlyHttpClient:
    """Strict GET-only HTTP client restricted to approved observability base URLs."""

    def __init__(
        self,
        allowed_base_urls: list[str],
        timeout_s: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._allowed_origins: set[tuple[str, str]] = set()
        for raw in allowed_base_urls:
            parsed = urlparse(raw.strip())
            if parsed.scheme in ("http", "https") and parsed.netloc:
                self._allowed_origins.add((parsed.scheme.lower(), parsed.netloc.lower()))
        if not self._allowed_origins:
            raise ValueError("ReadOnlyHttpClient requires at least one valid allowed base URL")

        self._client = httpx.AsyncClient(timeout=timeout_s, transport=transport)

    async def get_json(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        method: str = "GET",
    ) -> Any:
        normalized_method = method.strip().upper()
        if normalized_method != "GET":
            raise ReadOnlyViolationError(
                f"ReadOnlyHttpClient permits GET only; rejected {normalized_method}"
            )
        parsed = urlparse(url)
        origin = (parsed.scheme.lower(), parsed.netloc.lower())
        if origin not in self._allowed_origins:
            raise AllowlistViolationError(
                f"Target origin {origin[0]}://{origin[1]} is not in observability allowlist"
            )
        resp = await self._client.get(url, params=params)
        resp.raise_for_status()
        return resp.json()

    async def aclose(self) -> None:
        await self._client.aclose()
