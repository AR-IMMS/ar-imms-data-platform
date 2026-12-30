"""Read-only HTTP client for querying ``core-backend`` incidents and asset topology."""

from __future__ import annotations

import json
import os
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


class CoreBackendReadOnlyClient:
    """Issues strictly read-only ``GET`` requests to ``core-backend``."""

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

    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        qs = f"?{urlencode({k: v for k, v in (params or {}).items() if v is not None})}" if params else ""
        url = f"{self.base_url}{path}{qs}"
        headers = {"Accept": "application/json"}
        if self.service_token:
            headers["Authorization"] = f"Bearer {self.service_token}"
        req = Request(url, headers=headers, method="GET")
        try:
            with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
                return json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            raise RuntimeError(f"core-backend GET {path} HTTP {exc.code}") from None
        except URLError as exc:
            raise RuntimeError(f"core-backend GET {path} error: {type(exc.reason).__name__}") from None

    def list_incidents(
        self,
        *,
        asset_ref: str | None = None,
        status: str | None = None,
        page_size: int = 20,
    ) -> dict[str, Any]:
        return self._get(
            "/api/v1/incidents",
            {"asset_ref": asset_ref, "status": status, "page_size": page_size},
        )

    def get_incident(self, incident_id: str) -> dict[str, Any]:
        return self._get(f"/api/v1/incidents/{quote(incident_id, safe='')}")

    def get_asset(self, asset_id: str) -> dict[str, Any]:
        return self._get(f"/api/v1/asset-topology/assets/{quote(asset_id, safe='')}")

    def get_blast_radius(self, asset_ref: str, *, depth: int = 2) -> dict[str, Any]:
        return self._get(
            "/api/v1/asset-graph/blast-radius",
            {"asset_ref": asset_ref, "max_depth": depth},
        )
