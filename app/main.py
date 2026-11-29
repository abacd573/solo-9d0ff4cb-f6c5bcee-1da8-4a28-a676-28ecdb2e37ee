"""FastAPI app for the EndpointSlice reshard forwarding drill."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

from . import __version__
from .failover import DEFAULT_CAPACITY, ZONES, FailoverRouter, NoSlotAvailableError
from .forwarder import UpstreamError, forward_get
from .schemas import (
    AbortResyncResponse,
    BatchRequest,
    BatchResponse,
    DisconnectResponse,
    EventsRequest,
    EventsResponse,
    ResetRequest,
    ResetResponse,
    ResyncStartRequest,
    ResyncStartResponse,
    StartSubscriptionResponse,
    StatusResponse,
)
from .service import DrillError, RoutingService, parse_initial_slices

DEFAULT_TIMEOUT = float(os.environ.get("DRILL_FORWARD_TIMEOUT", "2.0"))
FORWARD_PATH = os.environ.get("DRILL_FORWARD_PATH", "/")
# The failover drill forwards to the backends' delay-capable endpoint, so a
# borrowed request visibly holds its slot while the backend is still answering.
DR_FORWARD_PATH = os.environ.get("DRILL_DR_FORWARD_PATH", "/slow?delay=1")
DR_CAPACITY = int(os.environ.get("DRILL_SLOTS_PER_ZONE", str(DEFAULT_CAPACITY)))

service = RoutingService()


def _build_failover_router() -> FailoverRouter:
    """Configure the two zone backends from DRILL_ZONE_{A,B}_ADDRESS."""
    zone_addresses = {
        zone: os.environ.get(f"DRILL_ZONE_{zone.upper()}_ADDRESS", f"http://backend-{zone}:9000")
        for zone in ZONES
    }
    return FailoverRouter(service, zone_addresses, capacity=DR_CAPACITY)


failover = _build_failover_router()

DESCRIPTION = """
用一个 FastAPI 服务演练 Kubernetes 重新分片时的本地转发，以及跨区容灾借位：

* EndpointSlice 订阅以增量事件（upsert / delete）更新分片表；
* 同一地址出现在多个分片里时，只要任一就绪分片还把它标为就绪，它就能接新请求，
  且轮询里每个地址只算一次；
* 没有任何就绪地址时 `GET /` 转发返回 503；
* 订阅断线后可分批提交全量清单，全部批次到齐前照旧用旧表转发，
  到齐后一次性换表；
* 断开的订阅如果迟到提交事件，会被拒绝且不影响转发。

## 跨区容灾（`GET /failover?source_zone=a|b`）

两台样例后端各代表一个区，每区有固定数量的演练名额（默认 2 个），是否就绪
完全以**当前已生效的 EndpointSlice 快照**为准：

1. 本区后端就绪且有空位 -> 转给本区；
2. 否则仅当对区后端**就绪且至少有两个空位**时才借一个（给对区自己留一个），
   并发借用同样受此约束；
3. 两条都不满足 -> 网关直接返回 `503 no_slot_available`。

已选路的请求在后端应答或转发失败前一直占用原后端的名额，即使该后端在这期间
被从就绪表移除又加回。
"""


def _seed_from_env() -> None:
    raw = os.environ.get("DRILL_INITIAL_SLICES", "").strip()
    if not raw:
        return
    try:
        slices = parse_initial_slices(raw)
    except ValueError as exc:  # pragma: no cover - config error path
        raise RuntimeError(str(exc)) from exc
    service.seed(slices, source="DRILL_INITIAL_SLICES")


@asynccontextmanager
async def lifespan(_: FastAPI):
    _seed_from_env()
    yield


app = FastAPI(
    title="EndpointSlice 重分片转发演练",
    version=__version__,
    description=DESCRIPTION,
    lifespan=lifespan,
)


@app.exception_handler(DrillError)
async def _drill_error_handler(_: Request, exc: DrillError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail, "code": exc.code},
    )


# ---------------------------------------------------------------- forwarding


@app.get(
    "/",
    summary="转发 GET 到就绪后端",
    tags=["forward"],
    responses={
        200: {"description": "转发成功，返回后端 JSON"},
        503: {"description": "没有就绪地址（或刚选中的后端不可用）"},
        502: {"description": "选中的后端返回错误响应"},
    },
)
def forward(request: Request):
    selection = service.select()
    if selection is None:
        return JSONResponse(
            status_code=503,
            content={
                "detail": "no ready endpoint",
                "code": "no_ready_endpoint",
                "generation": service.generation,
            },
        )

    try:
        result = forward_get(selection["address"], FORWARD_PATH, DEFAULT_TIMEOUT)
    except UpstreamError as exc:
        service.record_forward_upstream_error()
        status = 502 if exc.status_code is not None else 503
        return JSONResponse(
            status_code=status,
            content={
                "detail": str(exc),
                "code": "upstream_error",
                "selected": selection["address"],
                "generation": selection["generation"],
            },
        )

    service.record_forward_ok()
    return {
        "selected": selection["address"],
        "rotation_index": selection["index"],
        "generation": selection["generation"],
        "upstream": result["body"],
    }


# ------------------------------------------------------------------ failover


@app.get(
    "/failover",
    summary="跨区容灾入口：按来源区选路（本区优先，必要时向对区借位）",
    tags=["failover"],
    responses={
        200: {"description": "已在本区或对区后端占得一个名额并转发成功"},
        503: {"description": "没有合适的名额（no_slot_available），或转发的后端不可用"},
        502: {"description": "选中的后端返回错误响应"},
        422: {"description": "source_zone 不是 a / b"},
    },
)
def failover_forward(
    source_zone: Literal["a", "b"] = Query(
        ...,
        description="请求来源区：a 或 b。本区就绪且有空位时留本区，否则才考虑借对区。",
    ),
    delay: float | None = Query(
        None,
        ge=0,
        description=(
            "可选：覆盖后端应答延迟（秒），转发到后端 /slow，用于在 /docs 里"
            "长时间占住名额演示并发借位；省略时用 DRILL_DR_FORWARD_PATH。"
        ),
    ),
):
    forward_path = f"/slow?delay={delay}" if delay is not None else DR_FORWARD_PATH
    try:
        lease = failover.acquire(source_zone)
    except NoSlotAvailableError as exc:
        return JSONResponse(
            status_code=503,
            content={
                "detail": "no slot available for failover routing",
                "code": "no_slot_available",
                "reason": exc.reason,
                "source_zone": exc.source_zone,
                "generation": exc.generation,
            },
        )

    try:
        result = forward_get(lease.address, forward_path, DEFAULT_TIMEOUT)
    except UpstreamError as exc:
        failover.release(lease, failed=True)
        status = 502 if exc.status_code is not None else 503
        return JSONResponse(
            status_code=status,
            content={
                "detail": str(exc),
                "code": "upstream_error",
                "selected": lease.address,
                "source_zone": lease.source_zone,
                "target_zone": lease.target_zone,
                "borrowed": lease.borrowed,
                "generation": lease.generation,
            },
        )

    failover.release(lease)
    return {
        "source_zone": lease.source_zone,
        "target_zone": lease.target_zone,
        "selected": lease.address,
        "borrowed": lease.borrowed,
        "reason": lease.reason,
        "generation": lease.generation,
        "upstream": result["body"],
    }


# -------------------------------------------------------------- subscription


@app.post(
    "/subscription",
    response_model=StartSubscriptionResponse,
    status_code=201,
    summary="建立分片订阅",
    tags=["subscription"],
    responses={409: {"description": "已有活动订阅或存在待提交全量清单"}},
)
def start_subscription() -> dict:
    session = service.start_subscription()
    return {
        "session_id": session.id,
        "status": "active",
        "generation": service.generation,
    }


@app.post(
    "/subscription/{session_id}/events",
    response_model=EventsResponse,
    summary="提交增量分片事件",
    tags=["subscription"],
    responses={
        409: {"description": "订阅已断开（迟到事件被拒绝）或全量清单待提交"},
        404: {"description": "未知订阅"},
    },
)
def apply_events(session_id: str, payload: EventsRequest) -> dict:
    return service.apply_events(session_id, payload.events)


@app.delete(
    "/subscription/{session_id}",
    response_model=DisconnectResponse,
    summary="断开订阅",
    tags=["subscription"],
    responses={404: {"description": "未知订阅"}},
)
def disconnect(session_id: str) -> dict:
    return service.disconnect(session_id)


# ------------------------------------------------------------------- resync


@app.post(
    "/resync",
    response_model=ResyncStartResponse,
    status_code=201,
    summary="开始一次分批全量重列",
    tags=["resync"],
    responses={409: {"description": "仍有活动订阅或已有待提交的重列"}},
)
def start_resync(payload: ResyncStartRequest) -> dict:
    return service.start_resync(payload.total_batches, payload.note)


@app.post(
    "/resync/{resync_id}/batches",
    response_model=BatchResponse,
    summary="提交一个全量清单批次（可乱序）",
    tags=["resync"],
    responses={
        404: {"description": "未知重列"},
        409: {"description": "分片已在其他批次中出现"},
    },
)
def submit_batch(resync_id: str, payload: BatchRequest) -> dict:
    return service.submit_batch(resync_id, payload.batch_index, payload.slices)


@app.delete(
    "/resync/{resync_id}",
    response_model=AbortResyncResponse,
    summary="放弃未完成的重列，继续用旧表",
    tags=["resync"],
    responses={404: {"description": "未知重列"}},
)
def abort_resync(resync_id: str) -> dict:
    return service.abort_resync(resync_id)


# -------------------------------------------------------------------- admin


@app.get(
    "/status",
    response_model=StatusResponse,
    summary="查看当前分片表、轮询位置、容灾名额占用与计数",
    tags=["admin"],
)
def status() -> dict:
    body = service.status()
    body["failover"] = failover.status()
    return body


@app.post(
    "/admin/reset",
    response_model=ResetResponse,
    summary="清空演练状态（可选直接载入分片）",
    tags=["admin"],
)
def reset(payload: ResetRequest | None = None) -> dict:
    result = service.reset()
    failover.reset()
    if payload is not None and payload.slices:
        service.seed(payload.slices, source="admin reset")
        result = {
            "generation": service.generation,
            "ready_addresses": list(service.status()["ready_addresses"]),
        }
    return result


@app.get("/healthz", summary="健康检查", tags=["admin"])
def healthz() -> dict:
    return {"status": "ok", "generation": service.generation}
