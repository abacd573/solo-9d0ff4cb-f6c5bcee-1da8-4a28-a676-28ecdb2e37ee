"""HTTP forwarding to the selected sample backend."""

from __future__ import annotations

import json

import httpx


class UpstreamError(Exception):
    """The selected backend could not be reached or returned a failure."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def forward_get(address: str, path: str, timeout: float) -> dict:
    """GET ``path`` on the backend ``address`` and return its JSON body.

    The backend address is treated as a base URL (e.g. ``http://backend-a:9000``)
    so the same table format works locally and inside compose.
    """

    base = address.rstrip("/")
    suffix = path if path.startswith("/") else "/" + path
    url = base + suffix
    try:
        response = httpx.get(url, timeout=timeout, follow_redirects=False)
    except httpx.TimeoutException as exc:
        raise UpstreamError(f"timeout calling {url}") from exc
    except httpx.HTTPError as exc:
        raise UpstreamError(f"transport error calling {url}: {exc}") from exc

    if response.status_code != 200:
        raise UpstreamError(
            f"upstream {url} returned HTTP {response.status_code}",
            status_code=response.status_code,
        )
    try:
        body = response.json()
    except (json.JSONDecodeError, ValueError) as exc:
        raise UpstreamError(f"upstream {url} did not return JSON") from exc
    if not isinstance(body, dict):
        raise UpstreamError(f"upstream {url} returned a non-object JSON body")
    return {"status_code": response.status_code, "body": body}
