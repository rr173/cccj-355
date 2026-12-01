"""Focused tests for the backend event watermark and per-group monotonic cursor.

These exercise LockerService directly (in-process, no HTTP) so the cursor rule
can be driven deterministically, including the case where an out-of-order event
still passes the global watermark but must be rejected by the group cursor.
"""
from __future__ import annotations

import pathlib
import sys
import tempfile

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from locker.backend import LockerService  # noqa: E402
from locker.schemas import ST_ACTIVE, ST_OPEN  # noqa: E402


class FakeHardware:
    """In-memory hardware double implementing the methods the service calls."""

    def __init__(self):
        self._events: list[dict] = []
        self._requests: dict[str, dict] = {}
        self.acked_up_to = 0

    def seed_row(self, row_id: str, unit_count: int):
        self.unit_count = unit_count
        self.row_id = row_id

    def initialize_row(self, row_id, unit_count):
        self.seed_row(row_id, unit_count)
        return {"row_id": row_id, "unit_count": unit_count}

    def submit_open(self, request_id, row_id, units, sim=None):
        self._requests[request_id] = {"request_id": request_id, "status": "EXECUTED"}
        return self._requests[request_id]

    def submit_reshape(self, request_id, row_id, partition, sim=None):
        self._requests[request_id] = {"request_id": request_id, "status": "EXECUTED"}
        return self._requests[request_id]

    def get_request(self, request_id):
        return self._requests.get(request_id) or {
            "request_id": request_id, "status": "PENDING"}

    def pull_events(self, after_seq, limit=100):
        return [e for e in self._events if e["seq"] > after_seq][:limit]

    def ack_events(self, up_to_seq):
        self.acked_up_to = up_to_seq
        return {"acked_up_to": up_to_seq}

    def push(self, seq: int, units: list[int], event_type: str,
             request_id: str | None = None):
        self._events.append({
            "seq": seq, "row_id": getattr(self, "row_id", "A"),
            "units": units, "event_type": event_type,
            "request_id": request_id, "created_at": 0.0,
        })


class FakeSettlement:
    """Settlement double; never exercised by these hardware-focused tests."""

    def submit_transfer(self, request_id, kind, order_id, amount, sim=None):
        raise AssertionError("settlement must not be used in these tests")

    def get_transfer(self, request_id):
        raise AssertionError("settlement must not be used in these tests")


@pytest.fixture()
def service():
    fake = FakeHardware()
    with tempfile.TemporaryDirectory() as tmp:
        svc = LockerService(f"{tmp}/backend.db", fake, FakeSettlement(),
                            sync_interval=10)
        yield svc, fake


def _open_deposit(svc, fake, row_id="A", units=(1, 1)):
    from locker.schemas import DepositRequest

    svc.initialize_row(type("R", (), {"row_id": row_id, "unit_count": 6})())
    # Reserve the singleton directly to avoid the full reshape machinery.
    import sqlite3

    with svc._connect() as conn:
        conn.execute(
            "UPDATE compartments SET deposit_id=? WHERE row_id=? AND start_unit=?",
            ("dep-1", row_id, units[0]),
        )
        conn.execute(
            "INSERT INTO deposits(deposit_id,row_id,start_unit,end_unit,size,state,"
            "item_placed,emptied,created_at,updated_at) VALUES (?,?,?,?,?,?,0,0,?,?)",
            ("dep-1", row_id, units[0], units[1], 1, "WAIT_OPEN", 0.0, 0.0),
        )
    return "dep-1"


def test_lower_seq_for_same_group_is_rejected_by_cursor(service):
    svc, fake = service
    _open_deposit(svc, fake)
    # Establish the per-group cursor at seq 20 via a normal OPENED fact.
    fake.push(20, [1], "OPENED", request_id="r-open")
    svc.sync_once()
    assert svc.deposit_detail("dep-1")["state"] == ST_OPEN

    # A legitimate CLOSED (21) then OPENED (22) advance the group cursor to 22.
    fake.push(21, [1], "CLOSED", request_id="r-close-21")
    fake.push(22, [1], "OPENED", request_id="r-open-22")
    svc.sync_once()

    # Now fabricate an out-of-order report with a sequence behind the group
    # cursor but ahead of the global watermark, the exact case the per-group
    # cursor exists to catch (the global watermark alone would let it through).
    with svc._connect() as conn:
        conn.execute("UPDATE meta SET value='22' WHERE key='event_watermark'")
    stale_event = {
        "seq": 23, "row_id": "A", "units": [1], "event_type": "CLOSED",
        "request_id": "r-late", "created_at": 0.0,
    }
    with svc._connect() as conn:
        # Force the group cursor above the incoming event's sequence number.
        conn.execute(
            "UPDATE group_cursor SET last_seq=30 WHERE row_id='A' "
            "AND start_unit=1 AND end_unit=1"
        )
        svc._apply_event(conn, stale_event)

    reasons = [e["reason"] or "" for e in svc.exceptions()["stale_events"]]
    assert any("23" in r and "<=" in r for r in reasons), reasons
    # The late CLOSED must not overwrite the latest OPEN state.
    comp = next(c for c in svc.layout()["A"]["compartments"] if c["units"] == [1])
    assert comp["door_state"] == "OPEN"


def test_event_for_reshaped_away_group_is_ignored(service):
    svc, fake = service
    _open_deposit(svc, fake)
    # A report referencing a group that no longer exists.
    fake.push(5, [1, 2, 3], "CLOSED", request_id="r-ghost")
    svc.sync_once()
    reasons = [e["reason"] or "" for e in svc.exceptions()["stale_events"]]
    assert any("reshaped-away" in r for r in reasons), reasons
    # Existing compartments are untouched.
    assert all(c["door_state"] == "CLOSED"
               for c in svc.layout()["A"]["compartments"])
