"""Two sample backends used as forwarding targets."""

from __future__ import annotations

import os
import socket
import uuid

from fastapi import FastAPI, Request

app = FastAPI(
    title="Sample backend",
    description="样例后端：/ 返回自身身份，供转发演练观察命中了哪一台。",
)

BACKEND_NAME = os.environ.get("BACKEND_NAME", socket.gethostname())
BACKEND_ID = os.environ.get("BACKEND_ID", BACKEND_NAME)
BACKEND_COLOR = os.environ.get("BACKEND_COLOR", "blue")


@app.get("/", summary="后端身份")
def identity(request: Request) -> dict:
    return {
        "backend": BACKEND_NAME,
        "backend_id": BACKEND_ID,
        "color": BACKEND_COLOR,
        "served_at": uuid.uuid4().hex,
        "client": request.client.host if request.client else None,
    }


@app.get("/healthz", summary="健康检查")
def healthz() -> dict:
    return {"status": "ok", "backend": BACKEND_NAME}
