"""Read-only HTTP client for querying ``core-backend`` internal SRE read APIs."""

from __future__ import annotations

import json
import os
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, build_opener, urlopen

from ai_runtime.http_security import NoRedirectHandler

_STDLIB_URLOPEN = urlopen


def _format_http_error_detail(body_preview: str) -> str:
    """Extract a concise, safe error detail snippet from an HTTP error body."""
    text = (body_preview or "").strip()
    if not text:
        return ""
    try:
        payload = json.loads(text)
    except ValueError:
        return " ".join(text.split())[:200]
    if isinstance(payload, dict):
        parts: list[str] = []
        errors = payload.get("errors")
        if isinstance(errors, list):
            for err in errors[:3]:
                if not isinstance(err, dict):
                    continue
                field = err.get("field")
                field_str = (
                    ".".join(str(f) for f in field)
                    if isinstance(field, list)
                    else str(field or "")
                )
                msg = str(err.get("message") or err.get("code") or "").strip()
                if field_str and msg:
                    parts.append(f"{field_str}: {msg}")
                elif msg:
                    parts.append(msg)
        if parts:
            return "; ".join(parts)[:200]
        for key in ("detail", "title", "message"):
            val = payload.get(key)
            if isinstance(val, str) and val.strip():
                return " ".join(val.split())[:200]
    return " ".join(text.split())[:200]


class CoreBackendHTTPError(RuntimeError):
    """Raised when ``core-backend`` returns a non-2xx HTTP status."""

    def __init__(self, status_code: int, path: str, body_preview: str = "") -> None:
        detail = _format_http_error_detail(body_preview)
        message = (
            f"core-backend GET {path} HTTP {status_code}: {detail}"
            if detail
            else f"core-backend GET {path} HTTP {status_code}"
        )
        super().__init__(message)
        self.status_code = status_code
        self.path = path
        self.body_preview = body_preview


def _unwrap_data(payload: Any) -> Any:
    """Unwrap ``core-backend`` single-resource envelope ``{data, meta}``."""
    if isinstance(payload, dict) and "data" in payload:
        return payload["data"]
    return payload


class CoreBackendReadOnlyClient:
    """Issues strictly read-only ``GET`` requests to ``/api/v1/internal/sre/*``."""

    def __init__(
        self,
        base_url: str,
        *,
        service_token: str | None = None,
        timeout_s: float = 10.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.service_token = (
            service_token
            if service_token is not None
            else os.environ.get("CORE_SERVICE_TOKEN", "").strip()
            or os.environ.get("MONITORING_SRE_AGENT_TOKEN", "").strip()
        )
        self.timeout_s = timeout_s
        self._opener = build_opener(NoRedirectHandler())

    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        clean_params = {k: v for k, v in (params or {}).items() if v is not None}
        qs = f"?{urlencode(clean_params)}" if clean_params else ""
        url = f"{self.base_url}{path}{qs}"
        headers = {"Accept": "application/json"}
        if self.service_token:
            headers["Authorization"] = f"Bearer {self.service_token}"
        req = Request(url, headers=headers, method="GET")
        try:
            open_fn = self._opener.open if urlopen is _STDLIB_URLOPEN else urlopen
            with open_fn(req, timeout=self.timeout_s) as resp:  # noqa: S310
                return json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            preview = exc.read(300).decode("utf-8", errors="replace")
            exc.close()
            raise CoreBackendHTTPError(exc.code, path, preview) from None
        except URLError as exc:
            raise RuntimeError(
                f"core-backend GET {path} error: {type(exc.reason).__name__}"
            ) from None

    def list_incidents(
        self,
        *,
        asset_ref: str | None = None,
        status: str | None = None,
        severity: str | None = None,
        from_iso: str | None = None,
        to_iso: str | None = None,
        search: str | None = None,
        sort: str | None = None,
        page_size: int = 20,
    ) -> dict[str, Any]:
        return self._get(
            "/api/v1/internal/sre/incidents",
            {
                "asset_ref": asset_ref,
                "status": status,
                "severity": severity,
                "from": from_iso,
                "to": to_iso,
                "search": search,
                "sort": sort,
                "page_size": page_size,
            },
        )

    def get_incident(self, incident_id: str) -> dict[str, Any]:
        raw = self._get(f"/api/v1/internal/sre/incidents/{quote(incident_id, safe='')}")
        return _unwrap_data(raw)

    def search_assets(self, search: str, *, limit: int = 10) -> list[dict[str, Any]]:
        raw = self._get(
            "/api/v1/internal/sre/assets",
            {"search": search, "limit": limit},
        )
        unwrapped = _unwrap_data(raw)
        if isinstance(unwrapped, dict) and isinstance(unwrapped.get("items"), list):
            return unwrapped["items"]
        if isinstance(unwrapped, list):
            return unwrapped
        return []

    def get_asset(self, asset_id: str) -> dict[str, Any]:
        raw = self._get(f"/api/v1/internal/sre/assets/{quote(asset_id, safe='')}")
        return _unwrap_data(raw)

    def get_blast_radius(self, asset_ref: str, *, depth: int = 2) -> dict[str, Any]:
        raw = self._get(
            "/api/v1/internal/sre/asset-graph/blast-radius",
            {"asset_ref": asset_ref, "depth": depth},
        )
        return _unwrap_data(raw)

    def list_maintenance_activities(
        self,
        *,
        asset_id: str | None = None,
        incident_id: str | None = None,
        status: str | None = None,
        lookback_days: int = 30,
        page_size: int = 10,
    ) -> dict[str, Any]:
        return self._get(
            "/api/v1/internal/sre/maintenance-activities",
            {
                "asset_id": asset_id,
                "incident_id": incident_id,
                "status": status,
                "lookback_days": max(1, min(90, int(lookback_days))),
                "page_size": max(1, min(25, int(page_size))),
            },
        )

    def list_scheduling_windows(
        self,
        *,
        asset_id: str | None = None,
        rack_id: str | None = None,
        site_id: str | None = None,
        status: str | None = None,
        from_utc: str | None = None,
        to_utc: str | None = None,
        page_size: int = 10,
    ) -> dict[str, Any]:
        return self._get(
            "/api/v1/internal/sre/scheduling/windows",
            {
                "asset_id": asset_id,
                "rack_id": rack_id,
                "site_id": site_id,
                "status": status,
                "from_utc": from_utc,
                "to_utc": to_utc,
                "page_size": max(1, min(25, int(page_size))),
            },
        )

    def list_change_freezes(
        self,
        *,
        status: str = "ACTIVE",
        from_utc: str | None = None,
        to_utc: str | None = None,
        page_size: int = 10,
    ) -> dict[str, Any]:
        return self._get(
            "/api/v1/internal/sre/scheduling/change-freezes",
            {
                "status": status,
                "from_utc": from_utc,
                "to_utc": to_utc,
                "page_size": max(1, min(20, int(page_size))),
            },
        )
