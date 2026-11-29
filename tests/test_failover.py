"""Tests for cross-zone failover routing and slot accounting."""

from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

import app.main as main
from app.failover import NoSlotAvailableError

A = "http://backend-a:9000"
B = "http://backend-b:9000"


@pytest.fixture()
def client(monkeypatch):
    """Fresh gateway state per test; outbound forwarding is stubbed."""
    main.service.reset()
    main.failover.reset()

    def fake_forward_get(address: str, path: str, timeout: float) -> dict:
        return {"status_code": 200, "body": {"backend": address, "path": path}}

    monkeypatch.setattr(main, "forward_get", fake_forward_get)
    with TestClient(main.app) as test_client:
        yield test_client

    main.service.reset()
    main.failover.reset()


def reset_table(client, *, a_ready: bool, b_ready: bool) -> None:
    response = client.post(
        "/admin/reset",
        json={
            "slices": [
                {
                    "name": "zone-slice",
                    "endpoints": [
                        {"address": A, "ready": a_ready},
                        {"address": B, "ready": b_ready},
                    ],
                }
            ]
        },
    )
    assert response.status_code == 200, response.text


def dr_status(client) -> dict:
    return client.get("/status").json()["failover"]


def test_local_ready_request_stays_in_its_own_zone(client):
    reset_table(client, a_ready=True, b_ready=True)

    body = client.get("/failover", params={"source_zone": "a"}).json()
    assert body["selected"] == A
    assert body["target_zone"] == "a"
    assert body["borrowed"] is False
    assert body["reason"] == "local_ready_with_free_slot"

    body_b = client.get("/failover", params={"source_zone": "b"}).json()
    assert body_b["selected"] == B
    assert body_b["borrowed"] is False

    status = dr_status(client)
    assert status["counters"]["dr_local"] == 2
    assert status["counters"]["dr_borrowed"] == 0
    # Both requests finished, so all slots are free again.
    assert status["zones"]["a"]["in_flight"] == 0
    assert status["zones"]["b"]["in_flight"] == 0


def test_request_borrows_peer_when_local_zone_not_ready(client):
    reset_table(client, a_ready=False, b_ready=True)

    body = client.get("/failover", params={"source_zone": "a"}).json()
    assert body["selected"] == B
    assert body["target_zone"] == "b"
    assert body["borrowed"] is True
    assert body["reason"] == "borrowed_peer_with_two_free_slots"

    status = dr_status(client)
    assert status["counters"]["dr_borrowed"] == 1
    assert status["zones"]["b"]["in_flight"] == 0  # released after the answer


def test_503_when_neither_zone_is_ready(client):
    reset_table(client, a_ready=False, b_ready=False)

    response = client.get("/failover", params={"source_zone": "a"})
    assert response.status_code == 503
    body = response.json()
    assert body["code"] == "no_slot_available"
    assert "not_ready" in body["reason"]
    assert dr_status(client)["counters"]["dr_rejected"] == 1


def test_borrow_needs_two_free_slots_and_keeps_one_for_peer(client):
    reset_table(client, a_ready=False, b_ready=True)

    # Hold one B slot directly through the router (simulates an in-flight
    # request that has not answered yet).
    first = main.failover.acquire("a")
    assert first.borrowed is True
    assert dr_status(client)["zones"]["b"]["free_slots"] == 1

    # Only one free slot remains: borrowing would leave none for B's own
    # traffic, so the next A request must be rejected.
    with pytest.raises(NoSlotAvailableError):
        main.failover.acquire("a")

    # B's own request still gets the reserved last slot.
    own = main.failover.acquire("b")
    assert own.address == B
    assert own.borrowed is False

    main.failover.release(first)
    main.failover.release(own)


def test_local_full_request_rejected_when_peer_cannot_lend_two(client):
    reset_table(client, a_ready=True, b_ready=True)

    # Fill both local slots with in-flight A requests.
    leases = [main.failover.acquire("a"), main.failover.acquire("a")]
    assert all(lease.address == A for lease in leases)
    assert dr_status(client)["zones"]["a"]["free_slots"] == 0

    # B is completely free (2 slots), so lending one still keeps one free.
    borrowed = main.failover.acquire("a")
    assert borrowed.borrowed is True
    assert borrowed.address == B
    main.failover.release(borrowed)

    # Now occupy one B slot: only one free slot remains, lending is refused.
    b_lease = main.failover.acquire("b")
    with pytest.raises(NoSlotAvailableError):
        main.failover.acquire("a")

    for lease in leases:
        main.failover.release(lease)
    main.failover.release(b_lease)


def test_slot_is_released_when_forward_fails(client, monkeypatch):
    reset_table(client, a_ready=True, b_ready=True)

    def boom(address: str, path: str, timeout: float):
        from app.forwarder import UpstreamError

        raise UpstreamError(f"transport error calling {address}")

    monkeypatch.setattr(main, "forward_get", boom)

    response = client.get("/failover", params={"source_zone": "a"})
    assert response.status_code == 503
    assert response.json()["code"] == "upstream_error"

    status = dr_status(client)
    assert status["zones"]["a"]["in_flight"] == 0
    assert status["counters"]["dr_forward_failed"] == 1

    # Restore a working forwarder: the released slot can be taken again.
    def ok_forward(address: str, path: str, timeout: float) -> dict:
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", ok_forward)
    ok = client.get("/failover", params={"source_zone": "a"})
    assert ok.status_code == 200
    assert ok.json()["selected"] == A


def _set_readiness(client, a_ready: bool, b_ready: bool) -> None:
    """Flip readiness via an incremental slice event, preserving failover leases."""
    session = client.post("/subscription")
    if session.status_code == 409:
        session_id = client.get("/status").json()["active_subscription"]["session_id"]
    else:
        session_id = session.json()["session_id"]
    response = client.post(
        f"/subscription/{session_id}/events",
        json={
            "events": [
                {
                    "kind": "upsert",
                    "slice_name": "zone-slice",
                    "endpoints": [
                        {"address": A, "ready": a_ready},
                        {"address": B, "ready": b_ready},
                    ],
                }
            ]
        },
    )
    assert response.status_code == 200, response.text


def test_lease_survives_backend_leaving_and_rejoining_ready_table(client):
    reset_table(client, a_ready=True, b_ready=True)

    lease = main.failover.acquire("a")
    assert lease.address == A

    # Backend A is removed from the effective EndpointSlice while the request
    # is still in flight: its slot stays occupied.
    _set_readiness(client, a_ready=False, b_ready=True)
    status = dr_status(client)
    assert status["zones"]["a"]["ready"] is False
    assert status["zones"]["a"]["in_flight"] == 1
    assert len(status["active_leases"]) == 1

    # While A is gone, a new A request borrows B.
    borrowed = client.get("/failover", params={"source_zone": "a"}).json()
    assert borrowed["borrowed"] is True
    assert borrowed["selected"] == B

    # A comes back; the original lease is still holding its slot.
    _set_readiness(client, a_ready=True, b_ready=True)
    status = dr_status(client)
    assert status["zones"]["a"]["ready"] is True
    assert status["zones"]["a"]["in_flight"] == 1

    main.failover.release(lease)
    assert dr_status(client)["zones"]["a"]["in_flight"] == 0


def test_concurrent_borrowing_never_takes_more_than_one_peer_slot(client):
    """Hammer borrowing from A while A is down; B must keep one slot free."""
    reset_table(client, a_ready=False, b_ready=True)

    results: list[str] = []
    barrier = threading.Barrier(8)

    def borrow() -> None:
        barrier.wait()
        try:
            lease = main.failover.acquire("a")
        except NoSlotAvailableError:
            results.append("rejected")
            return
        results.append(f"borrowed:{lease.address}")
        # Hold briefly so the other threads contend while the slot is taken.
        if lease.borrowed:
            threading.Event().wait(0.05)
        main.failover.release(lease)

    threads = [threading.Thread(target=borrow) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    borrowed = [r for r in results if r.startswith("borrowed")]
    rejected = [r for r in results if r == "rejected"]
    assert len(borrowed) + len(rejected) == 8
    # At most one B slot is ever lent at a time; the rest are 503s.
    assert len(borrowed) >= 1
    assert all(r == f"borrowed:{B}" for r in borrowed)
    assert len(rejected) >= 1
    assert dr_status(client)["zones"]["b"]["in_flight"] == 0
    assert dr_status(client)["zones"]["b"]["free_slots"] == 2


def test_concurrent_borrowing_through_http_keeps_peer_reservation(
    client, monkeypatch
):
    """End-to-end variant: a blocking forwarder holds the borrowed slot while
    parallel requests arrive, so only one of them can borrow at a time."""
    reset_table(client, a_ready=False, b_ready=True)

    entered = threading.Event()
    release_forward = threading.Event()

    def blocking_forward(address: str, path: str, timeout: float) -> dict:
        entered.set()
        assert release_forward.wait(timeout=5)
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", blocking_forward)

    first = threading.Thread(
        target=lambda: client.get("/failover", params={"source_zone": "a"})
    )
    first.start()
    assert entered.wait(timeout=5)

    # While the first borrow is in flight, B has exactly one free slot left:
    # further A requests must get 503, and B's own request still works once
    # the blocking call returns (checked after release below).
    responses: list[int] = []

    def contend() -> None:
        responses.append(
            client.get("/failover", params={"source_zone": "a"}).status_code
        )

    contenders = [threading.Thread(target=contend) for _ in range(4)]
    for thread in contenders:
        thread.start()
    for thread in contenders:
        thread.join(timeout=10)

    assert responses == [503, 503, 503, 503]
    status = dr_status(client)
    assert status["zones"]["b"]["in_flight"] == 1
    assert status["zones"]["b"]["free_slots"] == 1

    release_forward.set()
    first.join(timeout=10)
    assert dr_status(client)["zones"]["b"]["in_flight"] == 0


def test_invalid_source_zone_is_422(client):
    reset_table(client, a_ready=True, b_ready=True)
    response = client.get("/failover", params={"source_zone": "c"})
    assert response.status_code == 422


def test_reset_clears_failover_state(client):
    reset_table(client, a_ready=True, b_ready=True)
    lease = main.failover.acquire("a")
    assert dr_status(client)["active_leases"]

    client.post("/admin/reset")
    status = dr_status(client)
    assert status["active_leases"] == []
    assert status["zones"]["a"]["in_flight"] == 0
    assert sum(status["counters"].values()) == 0
    main.failover.release(lease)  # no-op after reset, must not raise


def test_status_exposes_zone_readiness_and_capacity(client):
    reset_table(client, a_ready=True, b_ready=False)
    status = dr_status(client)
    assert status["capacity_per_zone"] == 2
    assert status["zones"]["a"] == {
        "address": A,
        "ready": True,
        "capacity": 2,
        "in_flight": 0,
        "free_slots": 2,
    }
    assert status["zones"]["b"]["ready"] is False
