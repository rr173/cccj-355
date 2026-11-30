"""Standalone, independently persisted HTTP cabinet simulator.

Owns its own SQLite database and HTTP port. The management backend talks to it
exclusively over HTTP. Commands carry client-generated unique IDs so retries are
idempotent; hardware door reports carry a globally monotonic event sequence and
the physical unit group they refer to.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterable
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .schemas import (
    DOOR_CLOSED,
    DOOR_OPEN,
    EV_CLOSED,
    EV_OPENED,
    REQ_AUTO_CLOSE,
    REQ_EXECUTED,
    REQ_FAILED,
    REQ_OPEN,
    REQ_PENDING,
    REQ_RESHAPE,
    CloseDoorRequest,
    EventAck,
    InjectEventRequest,
    OpenRequest,
    RawEventRequest,
    ReshapeRequest,
    RowInitRequest,
    validate_partition,
)


def _now() -> float:
    return time.time()


class MachineService:
    def __init__(self, db_path: str, poll_interval: float = 0.05):
        self.db_path = db_path
        self.poll_interval = poll_interval
        self.lock = threading.RLock()
        self._stop = threading.Event()
        self._worker: threading.Thread | None = None
        self._init_db()

    # ------------------------------------------------------------------ storage
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _init_db(self) -> None:
        with self.lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS rows (
                    row_id TEXT PRIMARY KEY,
                    unit_count INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS compartments (
                    row_id TEXT NOT NULL,
                    start_unit INTEGER NOT NULL,
                    end_unit INTEGER NOT NULL,
                    door_state TEXT NOT NULL,
                    PRIMARY KEY (row_id, start_unit)
                );
                CREATE TABLE IF NOT EXISTS requests (
                    request_id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    row_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    sim TEXT NOT NULL,
                    status TEXT NOT NULL,
                    result TEXT,
                    error TEXT,
                    run_after REAL NOT NULL,
                    created_at REAL NOT NULL,
                    executed_at REAL
                );
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    row_id TEXT NOT NULL,
                    units TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    request_id TEXT,
                    created_at REAL NOT NULL,
                    acked INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_events_pull ON events(acked, seq);
                """
            )

    def start_worker(self) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._stop.clear()
        self._worker = threading.Thread(target=self._run_worker, name="machine-worker", daemon=True)
        self._worker.start()

    def stop_worker(self) -> None:
        self._stop.set()
        if self._worker:
            self._worker.join(timeout=2)

    def _run_worker(self) -> None:
        while not self._wait_timeout(self.poll_interval):
            try:
                self.process_due_requests()
            except Exception:  # pragma: no cover - worker must never die
                import logging

                logging.getLogger("locker.machine").exception("machine worker error")

    def _wait_timeout(self, seconds: float) -> bool:
        return self._stop.wait(seconds)

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _loads(value: str | None):
        return json.loads(value) if value is not None else None

    def _get_row(self, conn: sqlite3.Connection, row_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM rows WHERE row_id=?", (row_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"row {row_id} not initialized")
        return row

    def _compartments(self, conn: sqlite3.Connection, row_id: str) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM compartments WHERE row_id=? ORDER BY start_unit", (row_id,)
        ).fetchall()

    def _find_compartment(self, conn: sqlite3.Connection, row_id: str, units: list[int]) -> sqlite3.Row:
        start, end = units[0], units[-1]
        comp = conn.execute(
            "SELECT * FROM compartments WHERE row_id=? AND start_unit=? AND end_unit=?",
            (row_id, start, end),
        ).fetchone()
        if not comp:
            raise HTTPException(status_code=409, detail=f"no current compartment exactly matches {units}")
        return comp

    def _add_event(self, conn: sqlite3.Connection, row_id: str, units: list[int],
                   event_type: str, request_id: str | None) -> int:
        cur = conn.execute(
            "INSERT INTO events(row_id, units, event_type, request_id, created_at, acked) "
            "VALUES (?,?,?,?,?,0)",
            (row_id, json.dumps(units), event_type, request_id, _now()),
        )
        return int(cur.lastrowid)

    def _has_pending_open(self, conn: sqlite3.Connection, row_id: str, unit_set: set[int]) -> bool:
        for req in conn.execute(
            "SELECT * FROM requests WHERE status=? AND kind IN (?,?)",
            (REQ_PENDING, REQ_OPEN, REQ_AUTO_CLOSE),
        ):
            payload = self._loads(req["payload"])
            if payload.get("row_id") != row_id:
                continue
            if set(payload.get("units", [])) & unit_set:
                return True
        return False

    # ------------------------------------------------------------------ admin/setup
    def initialize_row(self, body: RowInitRequest) -> dict:
        with self.lock, self._connect() as conn:
            existing = conn.execute("SELECT 1 FROM rows WHERE row_id=?", (body.row_id,)).fetchone()
            if existing:
                raise HTTPException(status_code=409, detail=f"row {body.row_id} already initialized")
            conn.execute("INSERT INTO rows(row_id, unit_count) VALUES (?,?)",
                         (body.row_id, body.unit_count))
            for unit in range(1, body.unit_count + 1):
                conn.execute(
                    "INSERT INTO compartments(row_id, start_unit, end_unit, door_state) "
                    "VALUES (?,?,?,?)",
                    (body.row_id, unit, unit, DOOR_CLOSED),
                )
            return {"row_id": body.row_id, "unit_count": body.unit_count,
                    "compartments": [[u, u] for u in range(1, body.unit_count + 1)]}

    def layout(self) -> dict:
        with self.lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM rows ORDER BY row_id").fetchall()
            result = {}
            for row in rows:
                result[row["row_id"]] = {
                    "unit_count": row["unit_count"],
                    "compartments": [
                        {"units": list(range(c["start_unit"], c["end_unit"] + 1)),
                         "door_state": c["door_state"]}
                        for c in self._compartments(conn, row["row_id"])
                    ],
                }
            return result

    def row_health(self, row_id: str) -> dict:
        """Physical facts used by the migration intake preconditions.

        Reports, per current compartment, whether its door is confirmed closed
        and whether any open command is still unresolved. Occupancy is a
        management concept and deliberately absent here.
        """
        with self.lock, self._connect() as conn:
            self._get_row(conn, row_id)
            compartments = []
            for comp in self._compartments(conn, row_id):
                units = set(range(comp["start_unit"], comp["end_unit"] + 1))
                compartments.append({
                    "units": sorted(units),
                    "door_state": comp["door_state"],
                    "door_closed": comp["door_state"] == DOOR_CLOSED,
                    "pending_open": self._has_pending_open(conn, row_id, units),
                })
            return {"row_id": row_id, "compartments": compartments,
                    "all_doors_closed": all(c["door_closed"] for c in compartments),
                    "has_pending_open": any(c["pending_open"] for c in compartments)}

    # ------------------------------------------------------------------ command intake
    def submit_request(self, body: OpenRequest | ReshapeRequest) -> tuple[dict, bool]:
        """Returns (request view, response_lost). Re-posting the same ID is idempotent.

        A failed open may be retried by re-posting the same request ID: the
        simulator re-arms the very same durable command instead of creating a
        second one, so the hardware side stays idempotent too.
        """
        if body.kind not in (REQ_OPEN, REQ_RESHAPE):
            raise HTTPException(status_code=400, detail="unsupported request kind")
        sim = (body.sim.model_dump() if body.sim else {})
        payload = body.model_dump(exclude={"sim"})
        with self.lock, self._connect() as conn:
            self._get_row(conn, body.row_id)
            existing = conn.execute(
                "SELECT * FROM requests WHERE request_id=?", (body.request_id,)
            ).fetchone()
            if existing:
                if (existing["status"] == REQ_FAILED and existing["kind"] == REQ_OPEN
                        and body.kind == REQ_OPEN and self._loads(existing["payload"]) == payload):
                    # Same command, same payload, previously failed: retry it
                    # with the directives supplied now (the caller decides
                    # whether the retry may succeed).
                    run_after = _now() + float(sim.get("delay_seconds") or 0.0)
                    conn.execute(
                        "UPDATE requests SET sim=?, status=?, error=NULL, run_after=? "
                        "WHERE request_id=?",
                        (json.dumps(sim), REQ_PENDING, run_after, body.request_id),
                    )
                    return self._request_view(conn.execute(
                        "SELECT * FROM requests WHERE request_id=?",
                        (body.request_id,)).fetchone()), False
                view = self._request_view(existing)
                # Simulated lost response: retry may now observe the finished work.
                lost = existing["status"] == REQ_EXECUTED and self._loads(existing["sim"]).get("lose_response")
                return view, bool(lost)
            run_after = _now() + float(sim.get("delay_seconds") or 0.0)
            conn.execute(
                "INSERT INTO requests(request_id, kind, row_id, payload, sim, status, "
                "run_after, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (body.request_id, body.kind, body.row_id, json.dumps(payload),
                 json.dumps(sim), REQ_PENDING, run_after, _now()),
            )
            return self._request_view(
                conn.execute("SELECT * FROM requests WHERE request_id=?",
                             (body.request_id,)).fetchone()
            ), False

    def _request_view(self, req: sqlite3.Row) -> dict:
        return {
            "request_id": req["request_id"],
            "kind": req["kind"],
            "row_id": req["row_id"],
            "status": req["status"],
            "result": self._loads(req["result"]),
            "error": req["error"],
            "created_at": req["created_at"],
            "executed_at": req["executed_at"],
        }

    def get_request(self, request_id: str) -> dict:
        with self.lock, self._connect() as conn:
            req = conn.execute("SELECT * FROM requests WHERE request_id=?",
                               (request_id,)).fetchone()
            if not req:
                raise HTTPException(status_code=404, detail="unknown request_id")
            return self._request_view(req)

    def list_requests(self) -> list[dict]:
        with self.lock, self._connect() as conn:
            return [self._request_view(r) for r in
                    conn.execute("SELECT * FROM requests ORDER BY created_at").fetchall()]

    # ------------------------------------------------------------------ execution
    def process_due_requests(self) -> int:
        """Execute every PENDING request whose delay has elapsed. Held requests stay PENDING."""
        executed = 0
        with self.lock, self._connect() as conn:
            due = conn.execute(
                "SELECT * FROM requests WHERE status=? AND run_after<=? ORDER BY rowid",
                (REQ_PENDING, _now()),
            ).fetchall()
            for req in due:
                sim = self._loads(req["sim"])
                if sim.get("hold"):
                    continue
                self._execute(conn, req, sim)
                # Commit per command so a follow-up command (e.g. an open issued
                # right after a reshape) observes the new partition layout.
                conn.commit()
                executed += 1
        return executed

    def execute_now(self, request_id: str) -> dict:
        with self.lock, self._connect() as conn:
            req = conn.execute("SELECT * FROM requests WHERE request_id=?",
                               (request_id,)).fetchone()
            if not req:
                raise HTTPException(status_code=404, detail="unknown request_id")
            if req["status"] != REQ_PENDING:
                return self._request_view(req)
            self._execute(conn, req, self._loads(req["sim"]))
            return self._request_view(
                conn.execute("SELECT * FROM requests WHERE request_id=?",
                             (request_id,)).fetchone()
            )

    def _fail(self, conn: sqlite3.Connection, req: sqlite3.Row, error: str) -> None:
        conn.execute(
            "UPDATE requests SET status=?, error=?, executed_at=? WHERE request_id=?",
            (REQ_FAILED, error, _now(), req["request_id"]),
        )

    def _succeed(self, conn: sqlite3.Connection, req: sqlite3.Row, result: dict) -> None:
        conn.execute(
            "UPDATE requests SET status=?, result=?, executed_at=? WHERE request_id=?",
            (REQ_EXECUTED, json.dumps(result), _now(), req["request_id"]),
        )

    def _execute(self, conn: sqlite3.Connection, req: sqlite3.Row, sim: dict) -> None:
        if sim.get("fail"):
            self._fail(conn, req, "injected simulator failure")
            return
        if req["kind"] == REQ_OPEN:
            self._execute_open(conn, req, sim)
        elif req["kind"] == REQ_AUTO_CLOSE:
            self._execute_auto_close(conn, req, sim)
        elif req["kind"] == REQ_RESHAPE:
            # Partition changes never move a door: the auto_close directive is
            # only meaningful for open commands and must not fabricate events.
            self._execute_reshape(conn, req, {**sim, "auto_close": False})
        else:  # pragma: no cover - guarded at intake
            self._fail(conn, req, "unknown kind")

    def _execute_open(self, conn: sqlite3.Connection, req: sqlite3.Row, sim: dict) -> None:
        payload = self._loads(req["payload"])
        row_id, units = payload["row_id"], payload["units"]
        try:
            comp = self._find_compartment(conn, row_id, units)
            if comp["door_state"] == DOOR_OPEN:
                raise HTTPException(status_code=409, detail="door already open")
            conn.execute(
                "UPDATE compartments SET door_state=? WHERE row_id=? AND start_unit=?",
                (DOOR_OPEN, row_id, comp["start_unit"]),
            )
            seq = self._add_event(conn, row_id, units, EV_OPENED, req["request_id"])
            self._succeed(conn, req, {"door_state": DOOR_OPEN, "event_seq": seq})
        except HTTPException as exc:
            self._fail(conn, req, str(exc.detail))
            return
        if sim.get("auto_close", True):
            close_sim = {
                "delay_seconds": sim.get("close_delay_seconds"),
                "hold": False,
                "lose_response": False,
                "fail": False,
                "auto_close": True,
                "close_delay_seconds": None,
                "inject_closed_open_door": bool(sim.get("inject_closed_open_door")),
            }
            conn.execute(
                "INSERT INTO requests(request_id, kind, row_id, payload, sim, status, "
                "run_after, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (f"auto-close-{uuid.uuid4().hex}", REQ_AUTO_CLOSE, row_id,
                 json.dumps({"row_id": row_id, "units": units}),
                 json.dumps(close_sim), REQ_PENDING,
                 _now() + float(sim.get("close_delay_seconds") or 0.0), _now()),
            )

    def _execute_auto_close(self, conn: sqlite3.Connection, req: sqlite3.Row, sim: dict) -> None:
        payload = self._loads(req["payload"])
        row_id, units = payload["row_id"], payload["units"]
        try:
            comp = self._find_compartment(conn, row_id, units)
            if comp["door_state"] != DOOR_OPEN:
                # Stale auto-close after a manual intervention: nothing to do.
                self._succeed(conn, req, {"skipped": "door not open"})
                return
            if not sim.get("inject_closed_open_door"):
                conn.execute(
                    "UPDATE compartments SET door_state=? WHERE row_id=? AND start_unit=?",
                    (DOOR_CLOSED, row_id, comp["start_unit"]),
                )
            # Door-not-closed injection: CLOSED event is emitted while the door stays OPEN.
            seq = self._add_event(conn, row_id, units, EV_CLOSED, req["request_id"])
            self._succeed(conn, req, {
                "door_state": DOOR_CLOSED if not sim.get("inject_closed_open_door") else DOOR_OPEN,
                "event_seq": seq,
                "injected_open": bool(sim.get("inject_closed_open_door")),
            })
        except HTTPException as exc:
            self._fail(conn, req, str(exc.detail))

    def _execute_reshape(self, conn: sqlite3.Connection, req: sqlite3.Row, sim: dict) -> None:
        payload = self._loads(req["payload"])
        row_id, partition = payload["row_id"], payload["partition"]
        try:
            row = self._get_row(conn, row_id)
            validate_partition(partition, row["unit_count"])
            current = self._compartments(conn, row_id)
            old_ranges = {(c["start_unit"], c["end_unit"]) for c in current}
            new_ranges = {(p[0], p[-1]) for p in partition}
            affected: set[int] = set()
            for start, end in old_ranges.symmetric_difference(new_ranges):
                affected.update(range(start, end + 1))
            for comp in current:
                overlap = set(range(comp["start_unit"], comp["end_unit"] + 1)) & affected
                if overlap and comp["door_state"] == DOOR_OPEN:
                    raise HTTPException(status_code=409,
                                        detail=f"unit(s) {sorted(overlap)} have an open door")
            if self._has_pending_open(conn, row_id, affected):
                raise HTTPException(status_code=409,
                                    detail="pending open command on affected units")
            conn.execute("DELETE FROM compartments WHERE row_id=?", (row_id,))
            for start, end in new_ranges:
                conn.execute(
                    "INSERT INTO compartments(row_id, start_unit, end_unit, door_state) "
                    "VALUES (?,?,?,?)",
                    (row_id, start, end, DOOR_CLOSED),
                )
            self._succeed(conn, req, {"partition": partition})
        except HTTPException as exc:
            self._fail(conn, req, str(exc.detail))
        except ValueError as exc:
            self._fail(conn, req, str(exc))

    # ------------------------------------------------------------------ events
    def pull_events(self, after_seq: int = 0, limit: int = 100) -> dict:
        with self.lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM events WHERE seq>? ORDER BY seq LIMIT ?",
                (after_seq, limit),
            ).fetchall()
            return {"events": [
                {"seq": r["seq"], "row_id": r["row_id"], "units": self._loads(r["units"]),
                 "event_type": r["event_type"], "request_id": r["request_id"],
                 "created_at": r["created_at"]}
                for r in rows
            ]}

    def ack_events(self, body: EventAck) -> dict:
        with self.lock, self._connect() as conn:
            conn.execute("UPDATE events SET acked=1 WHERE seq<=?", (body.up_to_seq,))
            remaining = conn.execute("SELECT COUNT(*) c FROM events WHERE acked=0").fetchone()["c"]
        return {"acked_up_to": body.up_to_seq, "unacked": remaining}

    def inject_event(self, body: InjectEventRequest) -> dict:
        """Admin/test hook: fabricate a hardware door report for an existing compartment."""
        if body.event_type not in (EV_OPENED, EV_CLOSED):
            raise HTTPException(status_code=400, detail="event_type must be OPENED or CLOSED")
        with self.lock, self._connect() as conn:
            comp = self._find_compartment(conn, body.row_id, body.units)
            new_state = DOOR_OPEN if body.event_type == EV_OPENED else DOOR_CLOSED
            conn.execute(
                "UPDATE compartments SET door_state=? WHERE row_id=? AND start_unit=?",
                (new_state, body.row_id, comp["start_unit"]),
            )
            seq = self._add_event(conn, body.row_id, body.units, body.event_type, None)
        return {"seq": seq, "event_type": body.event_type, "units": body.units}

    def inject_raw_event(self, body: RawEventRequest) -> dict:
        """Test-only: insert a door report without touching compartment state.

        Allows reports for a unit group that no longer exists (post-reshape) and
        explicit, possibly out-of-order, sequence numbers.
        """
        if body.event_type not in (EV_OPENED, EV_CLOSED):
            raise HTTPException(status_code=400, detail="event_type must be OPENED or CLOSED")
        with self.lock, self._connect() as conn:
            self._get_row(conn, body.row_id)
            if body.seq is None:
                seq = self._add_event(conn, body.row_id, body.units,
                                      body.event_type, None)
            else:
                clash = conn.execute("SELECT 1 FROM events WHERE seq=?",
                                     (body.seq,)).fetchone()
                if clash:
                    raise HTTPException(status_code=409, detail=f"seq {body.seq} already used")
                conn.execute(
                    "INSERT INTO events(seq, row_id, units, event_type, request_id, "
                    "created_at, acked) VALUES (?,?,?,?,?,?,0)",
                    (body.seq, body.row_id, json.dumps(body.units),
                     body.event_type, None, _now()),
                )
                seq = body.seq
        return {"seq": seq, "event_type": body.event_type, "units": body.units,
                "raw": True}

    def close_door(self, body: CloseDoorRequest) -> dict:
        """Admin/test hook: physical door close, optionally keeping the door open (door-not-closed)."""
        with self.lock, self._connect() as conn:
            comp = self._find_compartment(conn, body.row_id, body.units)
            if not body.leave_open:
                conn.execute(
                    "UPDATE compartments SET door_state=? WHERE row_id=? AND start_unit=?",
                    (DOOR_CLOSED, body.row_id, comp["start_unit"]),
                )
            seq = self._add_event(conn, body.row_id, body.units, EV_CLOSED, None)
        return {"seq": seq, "door_state": DOOR_OPEN if body.leave_open else DOOR_CLOSED}


def create_machine_app(db_path: str, start_background_worker: bool = True) -> FastAPI:
    service = MachineService(db_path)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_background_worker:
            service.start_worker()
        yield
        service.stop_worker()

    app = FastAPI(title="Locker Cabinet Simulator", lifespan=lifespan)
    app.state.service = service

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    @app.post("/admin/rows")
    def initialize_row(body: RowInitRequest):
        return service.initialize_row(body)

    @app.get("/layout")
    def layout():
        return service.layout()

    @app.get("/rows/{row_id}/health")
    def row_health(row_id: str):
        return service.row_health(row_id)

    @app.post("/requests")
    def submit(body: OpenRequest | ReshapeRequest):
        view, response_lost = service.submit_request(body)
        if response_lost:
            # The command really executed; the original HTTP response was lost.
            raise HTTPException(status_code=503,
                                detail="response lost; query GET /requests/{id} for the result")
        return view

    @app.get("/requests")
    def list_requests():
        return service.list_requests()

    @app.get("/requests/{request_id}")
    def get_request(request_id: str):
        return service.get_request(request_id)

    @app.post("/admin/requests/{request_id}/execute")
    def execute_now(request_id: str):
        return service.execute_now(request_id)

    @app.post("/admin/process")
    def process_due():
        return {"executed": service.process_due_requests()}

    @app.get("/events")
    def pull_events(after_seq: int = 0, limit: int = 100):
        return service.pull_events(after_seq, limit)

    @app.post("/events/ack")
    def ack_events(body: EventAck):
        return service.ack_events(body)

    @app.post("/admin/events")
    def inject_event(body: InjectEventRequest):
        return service.inject_event(body)

    @app.post("/admin/events/raw")
    def inject_raw_event(body: RawEventRequest):
        return service.inject_raw_event(body)

    @app.post("/admin/doors/close")
    def close_door(body: CloseDoorRequest):
        return service.close_door(body)

    return app
