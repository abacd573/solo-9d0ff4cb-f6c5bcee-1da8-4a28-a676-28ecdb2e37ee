"""Cross-zone disaster-recovery routing with bounded drill slots.

Two sample backends represent two zones (``a`` / ``b``).  Each backend owns a
fixed number of drill *slots*; an in-flight request occupies one slot from the
moment the gateway picks the backend until that backend answers or the forward
fails.

Routing rules for a request carrying its source zone:

1. If the source zone's own backend is **ready** (present in the currently
   effective EndpointSlice snapshot) and has a free slot, forward it there.
2. Otherwise it may *borrow* a slot in the other zone -- but only when that
   backend is ready and at least two slots are free.  Taking one of them still
   leaves one free slot for the peer zone's own traffic, including when several
   requests try to borrow concurrently.
3. Neither option works -> the gateway answers ``503`` itself, without
   forwarding anything.

A selected request keeps holding the slot on the chosen backend even if that
backend is removed from the ready table and added back while the request is in
flight: occupancy is tracked per backend address, not per table generation.
"""

from __future__ import annotations

import threading
from collections import Counter, deque
from dataclasses import dataclass
from datetime import UTC, datetime

from .registry import Snapshot
from .schemas import normalize_address
from .service import RoutingService

ZONES = ("a", "b")
DEFAULT_CAPACITY = 2
# Borrowing needs this many free slots in the peer zone: one for the borrowed
# request and one kept free for the peer's own traffic.
BORROW_FREE_SLOTS = 2


def _iso(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class Lease:
    """A slot reservation on one backend for one in-flight request."""

    lease_id: int
    source_zone: str
    target_zone: str
    address: str
    borrowed: bool
    generation: int
    reason: str


class NoSlotAvailableError(Exception):
    """No local slot and no borrowable peer slot exist for this request."""

    def __init__(self, reason: str, *, generation: int, source_zone: str) -> None:
        super().__init__(reason)
        self.reason = reason
        self.generation = generation
        self.source_zone = source_zone


class FailoverRouter:
    """Thread-safe slot accounting and failover decisions for two zones.

    All decisions and all slot mutations happen under one lock, so a burst of
    concurrent requests can never observe a partially updated free-slot count.
    The actual HTTP forwarding runs *after* the lock is released; the lease
    stays registered until ``release`` is called by the route handler.
    """

    def __init__(
        self,
        routing: RoutingService,
        zone_addresses: dict[str, str],
        *,
        capacity: int = DEFAULT_CAPACITY,
    ) -> None:
        if set(zone_addresses) != set(ZONES):
            raise ValueError(f"zone addresses must configure exactly zones {ZONES}")
        if capacity < BORROW_FREE_SLOTS:
            raise ValueError(f"capacity must be >= {BORROW_FREE_SLOTS} so borrowing is possible")
        self._routing = routing
        self._addresses = {zone: normalize_address(url) for zone, url in zone_addresses.items()}
        if len(set(self._addresses.values())) != len(self._addresses):
            raise ValueError("the two zone backends must use different addresses")
        self._capacity = capacity

        self._lock = threading.Lock()
        # backend address -> requests currently holding a slot on it
        self._in_flight: Counter[str] = Counter()
        self._leases: dict[int, Lease] = {}
        self._lease_seq = 0
        self._counters: Counter[str] = Counter(
            {
                "dr_local": 0,
                "dr_borrowed": 0,
                "dr_rejected": 0,
                "dr_completed": 0,
                "dr_forward_failed": 0,
            }
        )
        self._events: deque[dict] = deque(maxlen=100)
        self._event_seq = 0

    # ------------------------------------------------------------------ util

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def zone_addresses(self) -> dict[str, str]:
        return dict(self._addresses)

    def _log_locked(self, kind: str, detail: str, *, generation: int) -> None:
        self._event_seq += 1
        self._events.appendleft(
            {
                "seq": self._event_seq,
                "at": _iso(datetime.now(UTC)),
                "kind": kind,
                "detail": detail,
                "generation": generation,
            }
        )

    def _is_ready(self, snapshot: Snapshot, address: str) -> bool:
        return address in snapshot.ready_addresses

    def _used_locked(self, address: str) -> int:
        return self._in_flight.get(address, 0)

    # ------------------------------------------------------------- decision

    def acquire(self, source_zone: str) -> Lease:
        """Reserve a slot for a request originating in ``source_zone``.

        Raises :class:`NoSlotAvailableError` (mapped to HTTP 503 by the route)
        when neither the local backend nor a borrow can serve the request.
        """
        if source_zone not in ZONES:
            raise ValueError(f"unknown source zone {source_zone!r}; expected one of {ZONES}")
        peer_zone = "b" if source_zone == "a" else "a"
        local = self._addresses[source_zone]
        peer = self._addresses[peer_zone]

        with self._lock:
            snapshot = self._routing.snapshot()
            generation = self._routing.generation
            local_ready = self._is_ready(snapshot, local)
            local_free = self._capacity - self._used_locked(local)
            peer_ready = self._is_ready(snapshot, peer)
            peer_free = self._capacity - self._used_locked(peer)

            # Rule 1: own zone is ready and still has a free slot.
            if local_ready and local_free > 0:
                return self._grant(
                    source_zone=source_zone,
                    target_zone=source_zone,
                    address=local,
                    borrowed=False,
                    reason="local_ready_with_free_slot",
                    generation=generation,
                )

            # Rule 2: borrow from the peer only while it is ready and at least
            # two slots are free, so one slot remains for its own traffic.
            if peer_ready and peer_free >= BORROW_FREE_SLOTS:
                return self._grant(
                    source_zone=source_zone,
                    target_zone=peer_zone,
                    address=peer,
                    borrowed=True,
                    reason="borrowed_peer_with_two_free_slots",
                    generation=generation,
                )

            # Rule 3: nowhere to go -> 503 without touching any backend.
            if not local_ready:
                reason = "local_zone_not_ready"
                if not peer_ready:
                    reason += "_and_peer_not_ready"
                elif peer_free < BORROW_FREE_SLOTS:
                    reason += f"_but_peer_has_only_{peer_free}_free_slot"
            else:
                reason = f"local_zone_full_and_peer_free_slots_{peer_free}"
                if not peer_ready:
                    reason = "local_zone_full_and_peer_not_ready"
            self._counters["dr_rejected"] += 1
            self._log_locked(
                "dr_rejected",
                f"zone {source_zone} request rejected: {reason}",
                generation=generation,
            )
            raise NoSlotAvailableError(reason, generation=generation, source_zone=source_zone)

    def _grant(
        self,
        *,
        source_zone: str,
        target_zone: str,
        address: str,
        borrowed: bool,
        reason: str,
        generation: int,
    ) -> Lease:
        self._lease_seq += 1
        lease_id = self._lease_seq
        lease = Lease(
            lease_id=lease_id,
            source_zone=source_zone,
            target_zone=target_zone,
            address=address,
            borrowed=borrowed,
            generation=generation,
            reason=reason,
        )
        self._leases[lease_id] = lease
        self._in_flight[address] += 1
        self._counters["dr_borrowed" if borrowed else "dr_local"] += 1
        self._log_locked(
            "dr_borrowed" if borrowed else "dr_local",
            f"zone {source_zone} -> zone {target_zone} ({address}); "
            f"in-flight on target now {self._in_flight[address]}/{self._capacity}",
            generation=generation,
        )
        return lease

    def release(self, lease: Lease, *, failed: bool = False) -> None:
        """Return the slot held by ``lease`` once the forward finishes.

        Called from a ``finally`` block, so a backend answer, an upstream error
        and a cancelled request all release exactly once.
        """
        with self._lock:
            if lease.lease_id not in self._leases:
                return  # idempotent against double release
            self._leases.pop(lease.lease_id, None)
            if self._used_locked(lease.address) > 0:
                self._in_flight[lease.address] -= 1
            if failed:
                self._counters["dr_forward_failed"] += 1
            else:
                self._counters["dr_completed"] += 1
            self._log_locked(
                "dr_released",
                f"zone {lease.source_zone} released zone {lease.target_zone} "
                f"({lease.address}); in-flight now {self._used_locked(lease.address)}/"
                f"{self._capacity}",
                generation=self._routing.generation,
            )

    # ---------------------------------------------------------------- admin

    def reset(self) -> None:
        """Drop all leases and counters (admin reset / test isolation)."""
        with self._lock:
            self._in_flight.clear()
            self._leases.clear()
            self._lease_seq = 0
            for key in self._counters:
                self._counters[key] = 0
            self._events.clear()
            self._event_seq = 0

    def status(self) -> dict:
        with self._lock:
            snapshot = self._routing.snapshot()
            zones = {}
            for zone, address in self._addresses.items():
                used = self._used_locked(address)
                zones[zone] = {
                    "address": address,
                    "ready": self._is_ready(snapshot, address),
                    "capacity": self._capacity,
                    "in_flight": used,
                    "free_slots": self._capacity - used,
                }
            active_leases = [
                {
                    "source_zone": lease.source_zone,
                    "target_zone": lease.target_zone,
                    "address": lease.address,
                    "borrowed": lease.borrowed,
                    "generation": lease.generation,
                }
                for lease in self._leases.values()
            ]
            return {
                "capacity_per_zone": self._capacity,
                "zones": zones,
                "active_leases": active_leases,
                "counters": dict(self._counters),
                "recent_events": list(self._events),
            }
