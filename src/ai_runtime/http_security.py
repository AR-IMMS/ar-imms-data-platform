"""Shared callback SSRF validation and no-redirect HTTP helpers for ``ai_runtime``."""

from __future__ import annotations

import ipaddress
import os
import posixpath
from typing import Any
from urllib.error import HTTPError
from urllib.parse import unquote, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirectHandler(HTTPRedirectHandler):
    """Blocks HTTP 3xx redirects so Bearer service tokens cannot leak cross-origin."""

    def redirect_request(
        self,
        req: Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> Request | None:
        raise HTTPError(req.full_url, code, f"Redirect blocked: {msg}", headers, fp)


def normalized_origin_and_path(url: str) -> tuple[tuple[str, str, int], str] | None:
    """Parse ``url`` into ``((scheme, host, port), path)`` or ``None`` if invalid."""
    try:
        parsed = urlparse(url)
        scheme = (parsed.scheme or "").lower()
        if scheme not in {"http", "https"} or not parsed.hostname:
            return None
        if parsed.username is not None or parsed.password is not None:
            return None
        raw_port = parsed.port
    except ValueError:
        return None
    if raw_port is None:
        port = 443 if scheme == "https" else 80
    elif 1 <= raw_port <= 65535:
        port = raw_port
    else:
        return None
    host = parsed.hostname.lower()
    try:
        host = str(ipaddress.ip_address(host))
    except ValueError:
        pass
    path = parsed.path or "/"
    return (scheme, host, port), path


def validate_callback_url(url: str) -> str:
    """Validate callback URL against ``CORE_CALLBACK_BASE_URL`` (fail-closed)."""
    parsed = normalized_origin_and_path(url)
    if parsed is None:
        raise ValueError("Invalid callback URL scheme, host, port, or userinfo")
    origin, path = parsed
    allowed_base = os.environ.get("CORE_CALLBACK_BASE_URL", "").strip()
    if not allowed_base:
        allow_dev = os.environ.get("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        if allow_dev:
            return url
        raise ValueError(
            "CORE_CALLBACK_BASE_URL is required to validate callback URLs (fail-closed)"
        )
    allowed_parsed = normalized_origin_and_path(allowed_base)
    if allowed_parsed is None:
        raise ValueError("CORE_CALLBACK_BASE_URL is invalid")
    allowed_origin, allowed_path = allowed_parsed
    if origin != allowed_origin:
        raise ValueError("Callback URL origin not allowed")
    prefix = allowed_path.rstrip("/")
    if prefix:
        norm_path = posixpath.normpath(unquote(path))
        if not norm_path.startswith("/"):
            norm_path = "/" + norm_path
        if not (norm_path == prefix or norm_path.startswith(prefix + "/")):
            raise ValueError("Callback URL path prefix not allowed")
    return url


def open_no_redirect(req: Request, *, timeout: float) -> Any:
    """Execute ``req`` with a redirect-blocking opener."""
    return build_opener(NoRedirectHandler()).open(req, timeout=timeout)
