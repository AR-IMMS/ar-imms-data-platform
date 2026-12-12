from __future__ import annotations

import httpx
import pytest

from arimms_dp.agent.http_readonly import (
    AllowlistViolationError,
    ReadOnlyHttpClient,
    ReadOnlyViolationError,
)


@pytest.mark.asyncio
async def test_readonly_http_client_rejects_non_get_and_unlisted_hosts():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"status": "success", "data": []})

    client = ReadOnlyHttpClient(
        allowed_base_urls=["http://prometheus:9090", "http://loki:3100"],
        transport=httpx.MockTransport(handler),
    )
    try:
        res = await client.get_json("http://prometheus:9090/api/v1/query", params={"query": "up"})
        assert res["status"] == "success"

        for bad_method in ("POST", "PUT", "PATCH", "DELETE"):
            with pytest.raises(ReadOnlyViolationError):
                await client.get_json("http://prometheus:9090/api/v1/query", method=bad_method)

        with pytest.raises(AllowlistViolationError):
            await client.get_json("http://core-backend:8080/api/v1/incidents")

        with pytest.raises(AllowlistViolationError):
            await client.get_json("http://169.254.169.254/latest/meta-data/")
    finally:
        await client.aclose()
