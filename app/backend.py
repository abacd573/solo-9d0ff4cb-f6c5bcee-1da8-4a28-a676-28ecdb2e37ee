"""Two sample backends used as forwarding targets.

Each backend represents one zone in the cross-zone failover drill.  Besides the
identity endpoint it exposes:

* ``GET /slow?delay=<seconds>`` -- a deliberately delayed answer, so a test can
  hold a drill slot for long enough to exercise concurrent borrowing;
* ``GET /state`` -- the current number of in-flight requests being served,
  alongside the backend identity.  The gateway is authoritative for slot
  accounting; this view makes what the backend itself observes visible in the
  demo as well.
"""

from __future__ import annotations

import asyncio
import os
import socket
import threading
import uuid

from fastapi import FastAPI, Query, Request

app = FastAPI(
    title="Sample backend",
    description=(
        "样例后端：/ 返回自身身份；/slow 可延迟应答用于演练占用名额；"
        "/state 展示后端自己观察到的在途请求数。"
    ),
)

BACKEND_NAME = os.environ.get("BACKEND_NAME", socket.gethostname())
BACKEND_ID = os.environ.get("BACKEND_ID", BACKEND_NAME)
BACKEND_COLOR = os.environ.get("BACKEND_COLOR", "blue")
MAX_DELAY = float(os.environ.get("BACKEND_MAX_DELAY", "30"))

_state_lock = threading.Lock()
_in_flight = 0


def _identity_payload(request: Request) -> dict:
    return {
        "backend": BACKEND_NAME,
        "backend_id": BACKEND_ID,
        "color": BACKEND_COLOR,
        "served_at": uuid.uuid4().hex,
        "client": request.client.host if request.client else None,
    }


@app.get("/", summary="后端身份")
def identity(request: Request) -> dict:
    return _identity_payload(request)


@app.get("/slow", summary="延迟应答（用于长时间占用演练名额）")
async def slow(
    request: Request,
    delay: float = Query(
        2.0,
        ge=0,
        description="应答前等待的秒数；等待期间该请求一直占用网关侧的一个名额",
    ),
) -> dict:
    global _in_flight
    wait = min(delay, MAX_DELAY)
    with _state_lock:
        _in_flight += 1
    try:
        await asyncio.sleep(wait)
        payload = _identity_payload(request)
        payload["delay"] = wait
        return payload
    finally:
        with _state_lock:
            _in_flight -= 1


@app.get("/state", summary="后端观察到的在途请求数")
def state() -> dict:
    with _state_lock:
        return {
            "backend": BACKEND_NAME,
            "backend_id": BACKEND_ID,
            "in_flight": _in_flight,
        }


@app.get("/healthz", summary="健康检查")
def healthz() -> dict:
    return {"status": "ok", "backend": BACKEND_NAME}
