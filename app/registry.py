"""EndpointSlice registry and the derived, immutable routing snapshot.

The registry keeps one *slice* per EndpointSlice document received on the
subscription.  Requests never read the slice map directly: they read a snapshot
that is rebuilt whenever the slice set changes.  That gives the drill the two
properties it is about:

* an address that appears in more than one ready slice is only counted once by
  round robin (per-address "ready if any slice says ready" semantics);
* a new full listing is staged until every batch has arrived and then swapped
  in as one new snapshot, so forwarding never observes a half-applied table.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Endpoint:
    """A single address inside an EndpointSlice."""

    address: str
    ready: bool = True


@dataclass(frozen=True)
class Slice:
    """An EndpointSlice document (only the fields the drill needs)."""

    name: str
    endpoints: tuple[Endpoint, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class Snapshot:
    """Immutable routing table derived from a set of slices."""

    ready_addresses: tuple[str, ...]
    # address -> every slice that mentions it (for /status observability)
    sources: dict[str, tuple[str, ...]]
    # address -> the slices that mark it ready (readiness is an OR over slices)
    ready_sources: dict[str, tuple[str, ...]]


class RoundRobin:
    """Shared round-robin cursor over a tuple of addresses.

    ``next`` returns the address and its slot in the current rotation.  The
    cursor wraps with a modulo, so a table shrink is safe, and ``reset`` is
    called when a new table generation is installed so rotation restarts at the
    first address in the deterministic order.
    """

    def __init__(self) -> None:
        self._cursor = 0
        self._lock = threading.Lock()

    @property
    def cursor(self) -> int:
        with self._lock:
            return self._cursor

    def next(self, addresses: tuple[str, ...]) -> tuple[str, int] | None:
        if not addresses:
            return None
        with self._lock:
            index = self._cursor % len(addresses)
            self._cursor = (index + 1) % len(addresses)
            return addresses[index], index

    def reset(self) -> None:
        with self._lock:
            self._cursor = 0


def _append_unique(mapping: dict[str, list[str]], key: str, value: str) -> None:
    values = mapping.setdefault(key, [])
    if value not in values:
        values.append(value)


def build_snapshot(slices: Iterable[Slice]) -> Snapshot:
    """Collapse slices into the deduplicated ready-address view.

    Ordering is stable and independent of event arrival order: slices are
    visited by name and endpoints in document order.  Dedupe is by address
    across *all* slices, which is exactly what keeps a backend that is briefly
    listed in two slices during a reshard from getting double the traffic.
    """

    ordered = sorted(slices, key=lambda s: s.name)
    sources: dict[str, list[str]] = {}
    ready_sources: dict[str, list[str]] = {}
    ready: list[str] = []
    seen_ready: set[str] = set()

    for sl in ordered:
        for ep in sl.endpoints:
            _append_unique(sources, ep.address, sl.name)
            if not ep.ready:
                continue
            _append_unique(ready_sources, ep.address, sl.name)
            if ep.address not in seen_ready:
                seen_ready.add(ep.address)
                ready.append(ep.address)

    return Snapshot(
        ready_addresses=tuple(ready),
        sources={addr: tuple(sources[addr]) for addr in sorted(sources)},
        ready_sources={addr: tuple(ready_sources[addr]) for addr in sorted(ready_sources)},
    )
