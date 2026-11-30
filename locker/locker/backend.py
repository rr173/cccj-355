"""Management backend: reservations, partition planning, deposit state machine,
credential issuance, hardware command reconciliation and restart recovery.

Durability rules implemented here:
  * a timeout / unknown command stays PENDING forever - it is never treated as
    'door closed' or 'item retrieved';
  * door facts are only accepted from the monotonic hardware event stream and
    must exactly match a current compartment of the referenced unit group;
  * stale events (old group after a reshape, or old sequence number) are logged
    but never overwrite newer state;
  * space is released only on the full, ordered hardware/handshake sequence.
"""
from __future__ import annotations

import json
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from .hardware import HardwareClient, HardwareError
from .planning import (
    Compartment,
    build_target_partition,
    choose_compartment,
    exact_compartment_exists,
)
from .schemas import (
    DOOR_CLOSED,
    DOOR_OPEN,
    EV_CLOSED,
    EV_OPENED,
    REQ_EXECUTED,
    REQ_FAILED,
    REQ_OPEN,
    REQ_PENDING,
    REQ_RESHAPE,
    ST_ACTIVE,
    ST_CANCELLED,
    ST_CANCEL_PENDING,
    ST_CLOSED_NO_ITEM,
    ST_COMPLETED,
    ST_FAILED,
    ST_OPEN,
    ST_PICKUP_OPEN,
    ST_PICKUP_PENDING,
    ST_RESHAPE_PENDING,
    ST_WAIT_OPEN,
    TERMINAL_STATES,
    DepositRequest,
    EmptyRequest,
    PickupRequest,
    RowInitRequest,
)

CMD_DONE = "DONE"
CMD_FAILED = "FAILED"


class LockerService:
    def __init__(self, db_path: str, hardware: HardwareClient, sync_interval: float = 0.1):
        self.db_path = db_path
        self.hw = hardware
        self.sync_interval = sync_interval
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
                    deposit_id TEXT,
                    PRIMARY KEY (row_id, start_unit)
                );
                CREATE TABLE IF NOT EXISTS deposits (
                    deposit_id TEXT PRIMARY KEY,
                    row_id TEXT NOT NULL,
                    start_unit INTEGER NOT NULL,
                    end_unit INTEGER NOT NULL,
                    size INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    item_placed INTEGER NOT NULL DEFAULT 0,
                    emptied INTEGER NOT NULL DEFAULT 0,
                    credential TEXT,
                    reshape_snapshot TEXT,
                    anomaly TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS commands (
                    command_id TEXT PRIMARY KEY,
                    deposit_id TEXT,
                    kind TEXT NOT NULL,
                    row_id TEXT NOT NULL,
                    units TEXT NOT NULL,
                    partition TEXT,
                    sim TEXT,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    result TEXT,
                    error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS event_log (
                    seq INTEGER PRIMARY KEY,
                    row_id TEXT NOT NULL,
                    units TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    request_id TEXT,
                    applied INTEGER NOT NULL,
                    reason TEXT,
                    created_at REAL NOT NULL,
                    processed_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS group_cursor (
                    row_id TEXT NOT NULL,
                    start_unit INTEGER NOT NULL,
                    end_unit INTEGER NOT NULL,
                    last_seq INTEGER NOT NULL,
                    PRIMARY KEY (row_id, start_unit, end_unit)
                );
                CREATE TABLE IF NOT EXISTS anomalies (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    deposit_id TEXT,
                    kind TEXT NOT NULL,
                    message TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )

    def start_worker(self) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._stop.clear()
        self._worker = threading.Thread(target=self._run_worker, name="locker-sync", daemon=True)
        self._worker.start()

    def stop_worker(self) -> None:
        self._stop.set()
        if self._worker:
            self._worker.join(timeout=2)

    def _run_worker(self) -> None:
        while not self._stop.wait(self.sync_interval):
            try:
                self.sync_once()
            except Exception:  # pragma: no cover - keep the loop alive
                import logging

                logging.getLogger("locker.backend").exception("sync loop error")

    # ------------------------------------------------------------------ small helpers
    @staticmethod
    def _loads(value: str | None):
        return json.loads(value) if value is not None else None

    def _get_meta(self, conn: sqlite3.Connection, key: str, default: str) -> str:
        row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def _set_meta(self, conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute(
            "INSERT INTO meta(key, value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def _anomaly(self, conn: sqlite3.Connection, kind: str, message: str,
                 deposit_id: str | None = None) -> None:
        conn.execute(
            "INSERT INTO anomalies(deposit_id, kind, message, created_at) VALUES (?,?,?,?)",
            (deposit_id, kind, message, time.time()),
        )
        if deposit_id:
            conn.execute(
                "UPDATE deposits SET anomaly=?, updated_at=? WHERE deposit_id=?",
                (message, time.time(), deposit_id),
            )

    def _get_row(self, conn: sqlite3.Connection, row_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM rows WHERE row_id=?", (row_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"row {row_id} not initialized")
        return row

    def _compartments(self, conn: sqlite3.Connection, row_id: str) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM compartments WHERE row_id=? ORDER BY start_unit", (row_id,)
        ).fetchall()

    def _find_compartment(self, conn: sqlite3.Connection, row_id: str,
                          units: list[int]) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM compartments WHERE row_id=? AND start_unit=? AND end_unit=?",
            (row_id, units[0], units[-1]),
        ).fetchone()

    def _pending_open_units(self, conn: sqlite3.Connection, row_id: str) -> set[int]:
        blocked: set[int] = set()
        for cmd in conn.execute(
            "SELECT * FROM commands WHERE status=? AND kind=?", (REQ_PENDING, REQ_OPEN)
        ):
            if cmd["row_id"] != row_id:
                continue
            blocked.update(self._loads(cmd["units"]))
        return blocked

    def _planning_view(self, conn: sqlite3.Connection, row_id: str) -> list[Compartment]:
        blocked = self._pending_open_units(conn, row_id)
        view = []
        for comp in self._compartments(conn, row_id):
            units = set(range(comp["start_unit"], comp["end_unit"] + 1))
            empty = comp["deposit_id"] is None
            reshapeable = (
                empty
                and comp["door_state"] == DOOR_CLOSED
                and not (units & blocked)
            )
            view.append(Compartment(comp["start_unit"], comp["end_unit"], empty, reshapeable))
        return view

    def _deposit_view(self, row: sqlite3.Row) -> dict:
        return {
            "deposit_id": row["deposit_id"],
            "row_id": row["row_id"],
            "units": list(range(row["start_unit"], row["end_unit"] + 1)),
            "size": row["size"],
            "state": row["state"],
            "item_placed": bool(row["item_placed"]),
            "emptied": bool(row["emptied"]),
            "credential": row["credential"],
            "anomaly": row["anomaly"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _get_deposit(self, conn: sqlite3.Connection, deposit_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM deposits WHERE deposit_id=?",
                           (deposit_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="unknown deposit_id")
        return row

    def _replace_layout(self, conn: sqlite3.Connection, row_id: str,
                        ranges: list[tuple[int, int]], deposit_id: str | None) -> None:
        conn.execute("DELETE FROM compartments WHERE row_id=?", (row_id,))
        for start, end in ranges:
            conn.execute(
                "INSERT INTO compartments(row_id, start_unit, end_unit, door_state, deposit_id) "
                "VALUES (?,?,?,?,?)",
                (row_id, start, end, DOOR_CLOSED, deposit_id),
            )

    def _release_deposit(self, conn: sqlite3.Connection, deposit_id: str) -> None:
        conn.execute(
            "UPDATE compartments SET deposit_id=NULL WHERE deposit_id=?", (deposit_id,)
        )

    # ------------------------------------------------------------------ setup / queries
    def initialize_row(self, body: RowInitRequest) -> dict:
        with self.lock:
            with self._connect() as conn:
                existing = conn.execute("SELECT 1 FROM rows WHERE row_id=?",
                                        (body.row_id,)).fetchone()
                if existing:
                    raise HTTPException(status_code=409,
                                        detail=f"row {body.row_id} already initialized")
            # Hardware is the physical source of truth: provision it first.
            self.hw.initialize_row(body.row_id, body.unit_count)
            with self._connect() as conn:
                conn.execute("INSERT INTO rows(row_id, unit_count) VALUES (?,?)",
                             (body.row_id, body.unit_count))
                self._replace_layout(conn, body.row_id,
                                     [(u, u) for u in range(1, body.unit_count + 1)], None)
                return {"row_id": body.row_id, "unit_count": body.unit_count}

    def layout(self) -> dict:
        with self.lock, self._connect() as conn:
            result = {}
            for row in conn.execute("SELECT * FROM rows ORDER BY row_id").fetchall():
                comps = []
                for comp in self._compartments(conn, row["row_id"]):
                    comps.append({
                        "units": list(range(comp["start_unit"], comp["end_unit"] + 1)),
                        "door_state": comp["door_state"],
                        "occupied": comp["deposit_id"] is not None,
                        "deposit_id": comp["deposit_id"],
                    })
                result[row["row_id"]] = {"unit_count": row["unit_count"],
                                         "compartments": comps}
            return result

    def list_deposits(self) -> list[dict]:
        with self.lock, self._connect() as conn:
            return [self._deposit_view(r) for r in conn.execute(
                "SELECT * FROM deposits ORDER BY created_at").fetchall()]

    def deposit_detail(self, deposit_id: str) -> dict:
        with self.lock, self._connect() as conn:
            return self._deposit_view(self._get_deposit(conn, deposit_id))

    def exceptions(self) -> dict:
        with self.lock, self._connect() as conn:
            anomalies = [dict(r) for r in conn.execute(
                "SELECT * FROM anomalies ORDER BY id").fetchall()]
            stale = [dict(r) for r in conn.execute(
                "SELECT seq, row_id, units, event_type, reason FROM event_log "
                "WHERE applied=0 ORDER BY seq").fetchall()]
            pending = [dict(r) for r in conn.execute(
                "SELECT command_id, deposit_id, kind, row_id, units, attempts "
                "FROM commands WHERE status=? ORDER BY created_at", (REQ_PENDING,)
            ).fetchall()]
            troubled = [self._deposit_view(r) for r in conn.execute(
                "SELECT * FROM deposits WHERE state=? OR anomaly IS NOT NULL ORDER BY created_at",
                (ST_FAILED,)).fetchall()]
            return {"anomalies": anomalies, "stale_events": stale,
                    "pending_commands": pending, "troubled_deposits": troubled}

    # ------------------------------------------------------------------ command issuance
    def _create_command(self, conn: sqlite3.Connection, deposit_id: str, kind: str,
                        row_id: str, units: list[int], sim: dict | None,
                        partition: list[list[int]] | None = None) -> str:
        command_id = uuid.uuid4().hex
        conn.execute(
            "INSERT INTO commands(command_id, deposit_id, kind, row_id, units, partition, "
            "sim, status, attempts, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,0,?,?)",
            (command_id, deposit_id, kind, row_id, json.dumps(units),
             json.dumps(partition) if partition is not None else None,
             json.dumps(sim) if sim is not None else None, REQ_PENDING,
             time.time(), time.time()),
        )
        return command_id

    def _transmit_command(self, cmd: sqlite3.Row) -> None:
        sim = self._loads(cmd["sim"])
        if cmd["kind"] == REQ_OPEN:
            self.hw.submit_open(cmd["command_id"], cmd["row_id"],
                                self._loads(cmd["units"]), sim)
        else:
            self.hw.submit_reshape(cmd["command_id"], cmd["row_id"],
                                   self._loads(cmd["partition"]), sim)
        with self._connect() as conn:
            conn.execute("UPDATE commands SET attempts=attempts+1, updated_at=? "
                         "WHERE command_id=?", (time.time(), cmd["command_id"]))

    # ------------------------------------------------------------------ deposit intake
    def deposit(self, body: DepositRequest) -> tuple[int, dict]:
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                self._get_row(conn, body.row_id)
                plan = choose_compartment(self._planning_view(conn, body.row_id), body.size)
                if plan is None:
                    raise HTTPException(
                        status_code=409,
                        detail="no reshapeable empty run can provide a compartment of that size",
                    )
                start, end, cost = plan
                planning = self._planning_view(conn, body.row_id)
                current = self._compartments(conn, body.row_id)
                deposit_id = uuid.uuid4().hex
                snapshot = [[c["start_unit"], c["end_unit"]] for c in current]
                # Reshape is required unless the target already exists as one
                # whole current compartment (zero wall change is not sufficient:
                # carving a singleton out of a bigger compartment also costs 0).
                already_matches = exact_compartment_exists(planning, start, end)
                if already_matches:
                    # Exact-fit existing empty compartment: just reserve it.
                    conn.execute(
                        "UPDATE compartments SET deposit_id=? WHERE row_id=? AND start_unit=?",
                        (deposit_id, body.row_id, start),
                    )
                    initial_state = ST_WAIT_OPEN
                    partition = None
                else:
                    partition = build_target_partition(planning, start, end)
                    # New layout: only the target compartment is reserved; every
                    # leftover singleton stays empty and available.
                    conn.execute("DELETE FROM compartments WHERE row_id=?",
                                 (body.row_id,))
                    for part in partition:
                        part_deposit = deposit_id if part[0] == start and part[-1] == end else None
                        conn.execute(
                            "INSERT INTO compartments(row_id, start_unit, end_unit, "
                            "door_state, deposit_id) VALUES (?,?,?,?,?)",
                            (body.row_id, part[0], part[-1], DOOR_CLOSED, part_deposit),
                        )
                    initial_state = ST_RESHAPE_PENDING
                conn.execute(
                    "INSERT INTO deposits(deposit_id, row_id, start_unit, end_unit, size, "
                    "state, reshape_snapshot, created_at, updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?)",
                    (deposit_id, body.row_id, start, end, body.size, initial_state,
                     json.dumps(snapshot) if partition is not None else None,
                     time.time(), time.time()),
                )
                if partition is not None:
                    reshape_cmd = self._create_command(
                        conn, deposit_id, REQ_RESHAPE, body.row_id,
                        list(range(start, end + 1)), sim, partition
                    )
                else:
                    open_cmd = self._create_command(
                        conn, deposit_id, REQ_OPEN, body.row_id,
                        list(range(start, end + 1)), sim
                    )
                    reshape_cmd = None
            # Hardware calls outside the write transaction.
            if reshape_cmd:
                self._safe_transmit(reshape_cmd)
            else:
                self._safe_transmit(open_cmd)
            self.sync_once()
            self._wait_for_progress(deposit_id, body.wait_seconds)
            with self._connect() as conn:
                view = self._deposit_view(self._get_deposit(conn, deposit_id))
            status = 202 if view["state"] in (ST_RESHAPE_PENDING, ST_WAIT_OPEN) else 201
            return status, view

    def _safe_transmit(self, command_id: str) -> None:
        with self._connect() as conn:
            cmd = conn.execute("SELECT * FROM commands WHERE command_id=?",
                               (command_id,)).fetchone()
        try:
            self._transmit_command(cmd)
        except HardwareError as exc:
            # Stays PENDING; the sync loop retries the idempotent request.
            with self._connect() as conn:
                self._anomaly(conn, "COMMAND_TRANSMIT",
                              f"command {command_id} transmit failed: {exc}",
                              cmd["deposit_id"])

    def _wait_for_progress(self, deposit_id: str, timeout: float) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._connect() as conn:
                state = self._get_deposit(conn, deposit_id)["state"]
            if state not in (ST_RESHAPE_PENDING, ST_WAIT_OPEN):
                return
            self.sync_once()
            time.sleep(min(0.05, max(0.0, deadline - time.time())))

    # ------------------------------------------------------------------ staff actions
    def place_item(self, deposit_id: str) -> dict:
        with self.lock, self._connect() as conn:
            dep = self._get_deposit(conn, deposit_id)
            if dep["state"] != ST_OPEN:
                raise HTTPException(status_code=409,
                                    detail=f"cannot place item in state {dep['state']}")
            if dep["item_placed"]:
                raise HTTPException(status_code=409, detail="item already placed")
            conn.execute(
                "UPDATE deposits SET item_placed=1, updated_at=? WHERE deposit_id=?",
                (time.time(), deposit_id),
            )
            return self._deposit_view(self._get_deposit(conn, deposit_id))

    def cancel(self, deposit_id: str) -> dict:
        with self.lock:
            with self._connect() as conn:
                dep = self._get_deposit(conn, deposit_id)
                if dep["state"] in TERMINAL_STATES:
                    raise HTTPException(status_code=409,
                                        detail=f"deposit already {dep['state']}")
                if dep["item_placed"]:
                    raise HTTPException(status_code=409,
                                        detail="item already placed; cancel is not allowed")
                if dep["state"] == ST_CLOSED_NO_ITEM:
                    # Door already confirmed closed: release is safe now.
                    conn.execute(
                        "UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                        (ST_CANCELLED, time.time(), deposit_id),
                    )
                    self._release_deposit(conn, deposit_id)
                    return self._deposit_view(self._get_deposit(conn, deposit_id))
                conn.execute(
                    "UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                    (ST_CANCEL_PENDING, time.time(), deposit_id),
                )
            self.sync_once()
            with self._connect() as conn:
                return self._deposit_view(self._get_deposit(conn, deposit_id))

    # ------------------------------------------------------------------ pickup
    def pickup(self, body: PickupRequest) -> tuple[int, dict]:
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                dep = conn.execute(
                    "SELECT * FROM deposits WHERE credential=?",
                    (body.credential,),
                ).fetchone()
                if not dep:
                    raise HTTPException(status_code=404, detail="invalid credential")
                if dep["state"] in TERMINAL_STATES:
                    raise HTTPException(status_code=410,
                                        detail=f"credential no longer usable ({dep['state']})")
                if dep["state"] != ST_ACTIVE:
                    raise HTTPException(status_code=409,
                                        detail=f"cannot pick up in state {dep['state']}")
                conn.execute(
                    "UPDATE deposits SET state=?, emptied=0, updated_at=? WHERE deposit_id=?",
                    (ST_PICKUP_PENDING, time.time(), dep["deposit_id"]),
                )
                cmd_id = self._create_command(
                    conn, dep["deposit_id"], REQ_OPEN, dep["row_id"],
                    list(range(dep["start_unit"], dep["end_unit"] + 1)), sim
                )
            self._safe_transmit(cmd_id)
            self.sync_once()
            with self._connect() as conn:
                view = self._deposit_view(self._get_deposit(conn, dep["deposit_id"]))
            status = 202 if view["state"] == ST_PICKUP_PENDING else 200
            return status, view

    def confirm_empty(self, body: EmptyRequest) -> dict:
        with self.lock, self._connect() as conn:
            dep = conn.execute("SELECT * FROM deposits WHERE credential=?",
                               (body.credential,)).fetchone()
            if not dep:
                raise HTTPException(status_code=404, detail="invalid credential")
            if dep["state"] in TERMINAL_STATES:
                raise HTTPException(status_code=410, detail="credential no longer usable")
            if dep["state"] != ST_PICKUP_OPEN:
                raise HTTPException(
                    status_code=409,
                    detail="can only confirm empty while the pickup door is open",
                )
            conn.execute(
                "UPDATE deposits SET emptied=1, updated_at=? WHERE deposit_id=?",
                (time.time(), dep["deposit_id"]),
            )
            return self._deposit_view(self._get_deposit(conn, dep["deposit_id"]))

    # ------------------------------------------------------------------ event stream
    def sync_once(self) -> None:
        """Reconcile pending commands, then drain hardware events.

        Commands first so a reshaped-then-opened sequence has already advanced
        the deposit to WAIT_OPEN before its OPENED fact is interpreted.
        Safe to run repeatedly; everything is idempotent.
        """
        with self.lock:
            self._reconcile_commands()
            self._pull_and_apply_events()

    def _pull_and_apply_events(self) -> None:
        with self._connect() as conn:
            watermark = int(self._get_meta(conn, "event_watermark", "0"))
        try:
            events = self.hw.pull_events(watermark, limit=200)
        except HardwareError:
            return
        if not events:
            return
        max_seq = watermark
        with self._connect() as conn:
            for event in events:
                max_seq = max(max_seq, event["seq"])
                self._apply_event(conn, event)
        # ACK only after durable processing; a crash re-pulls and dedupes by seq.
        try:
            self.hw.ack_events(max_seq)
        except HardwareError:
            pass
        with self._connect() as conn:
            self._set_meta(conn, "event_watermark", str(max_seq))

    def _apply_event(self, conn: sqlite3.Connection, event: dict) -> None:
        dup = conn.execute("SELECT 1 FROM event_log WHERE seq=?", (event["seq"],)).fetchone()
        if dup:
            return
        units = event["units"]
        start, end = units[0], units[-1]
        comp = self._find_compartment(conn, event["row_id"], units)
        if comp is None:
            # The physical group no longer exists: a reshape happened in between.
            conn.execute(
                "INSERT INTO event_log(seq, row_id, units, event_type, request_id, applied, "
                "reason, created_at, processed_at) VALUES (?,?,?,?,?,0,?,?,?)",
                (event["seq"], event["row_id"], json.dumps(units), event["event_type"],
                 event["request_id"], "stale: unit group reshaped-away",
                 event["created_at"], time.time()),
            )
            self._anomaly(conn, "STALE_EVENT",
                          f"event {event['seq']} for reshaped-away group {units} ignored")
            return
        cursor = conn.execute(
            "SELECT * FROM group_cursor WHERE row_id=? AND start_unit=? AND end_unit=?",
            (event["row_id"], start, end),
        ).fetchone()
        if cursor and event["seq"] <= cursor["last_seq"]:
            conn.execute(
                "INSERT INTO event_log(seq, row_id, units, event_type, request_id, applied, "
                "reason, created_at, processed_at) VALUES (?,?,?,?,?,0,?,?,?)",
                (event["seq"], event["row_id"], json.dumps(units), event["event_type"],
                 event["request_id"],
                 f"stale: seq {event['seq']} <= {cursor['last_seq']}",
                 event["created_at"], time.time()),
            )
            self._anomaly(conn, "STALE_EVENT",
                          f"old event {event['seq']} for {units} cannot overwrite newer state")
            return
        if event["event_type"] == EV_OPENED:
            reason = self._apply_opened(conn, comp, event)
        else:
            reason = self._apply_closed(conn, comp, event)
        conn.execute(
            "INSERT INTO event_log(seq, row_id, units, event_type, request_id, applied, "
            "reason, created_at, processed_at) VALUES (?,?,?,?,?,1,?,?,?)",
            (event["seq"], event["row_id"], json.dumps(units), event["event_type"],
             event["request_id"], reason, event["created_at"], time.time()),
        )
        conn.execute(
            "INSERT INTO group_cursor(row_id, start_unit, end_unit, last_seq) "
            "VALUES (?,?,?,?) ON CONFLICT(row_id, start_unit, end_unit) "
            "DO UPDATE SET last_seq=excluded.last_seq",
            (event["row_id"], start, end, event["seq"]),
        )

    def _apply_opened(self, conn: sqlite3.Connection, comp: sqlite3.Row,
                      event: dict) -> str:
        conn.execute(
            "UPDATE compartments SET door_state=? WHERE row_id=? AND start_unit=?",
            (DOOR_OPEN, comp["row_id"], comp["start_unit"]),
        )
        deposit_id = comp["deposit_id"]
        if deposit_id is None:
            self._anomaly(conn, "DOOR_OPEN_EMPTY",
                          f"OPENED event {event['seq']} for empty compartment "
                          f"{event['units']}", None)
            return "applied: door opened on empty compartment (anomaly)"
        dep = self._get_deposit(conn, deposit_id)
        if dep["state"] == ST_RESHAPE_PENDING:
            # The reshape and its follow-up open can complete within one sync
            # window: the OPENED fact is authoritative proof that both succeeded,
            # so fast-forward through the intermediate WAIT_OPEN state.
            open_cmd = conn.execute(
                "SELECT 1 FROM commands WHERE deposit_id=? AND kind=? "
                "AND row_id=? AND units=?",
                (deposit_id, REQ_OPEN, event["row_id"], json.dumps(event["units"])),
            ).fetchone()
            if open_cmd:
                conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                             (ST_OPEN, time.time(), deposit_id))
                return "applied: RESHAPE_PENDING -> OPEN (open fact after reshape)"
        if dep["state"] == ST_WAIT_OPEN:
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_OPEN, time.time(), deposit_id))
            return "applied: WAIT_OPEN -> OPEN"
        if dep["state"] == ST_PICKUP_PENDING:
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_PICKUP_OPEN, time.time(), deposit_id))
            return "applied: PICKUP_PENDING -> PICKUP_OPEN"
        if dep["state"] == ST_CANCEL_PENDING:
            return "applied: door opened while cancellation pending (still waits for CLOSED)"
        self._anomaly(conn, "UNEXPECTED_OPEN",
                      f"OPENED event {event['seq']} while deposit in state {dep['state']}",
                      deposit_id)
        return f"applied: unexpected OPENED in state {dep['state']}"

    def _apply_closed(self, conn: sqlite3.Connection, comp: sqlite3.Row,
                      event: dict) -> str:
        conn.execute(
            "UPDATE compartments SET door_state=? WHERE row_id=? AND start_unit=?",
            (DOOR_CLOSED, comp["row_id"], comp["start_unit"]),
        )
        deposit_id = comp["deposit_id"]
        if deposit_id is None:
            self._anomaly(conn, "DOOR_CLOSE_EMPTY",
                          f"CLOSED event {event['seq']} for empty compartment "
                          f"{event['units']}", None)
            return "applied: door closed on empty compartment (anomaly)"
        dep = self._get_deposit(conn, deposit_id)
        state = dep["state"]
        if state == ST_OPEN:
            if dep["item_placed"]:
                credential = secrets.token_urlsafe(16)
                conn.execute(
                    "UPDATE deposits SET state=?, credential=?, updated_at=? "
                    "WHERE deposit_id=?",
                    (ST_ACTIVE, credential, time.time(), deposit_id),
                )
                return "applied: OPEN -> ACTIVE, credential issued"
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_CLOSED_NO_ITEM, time.time(), deposit_id))
            return "applied: OPEN -> CLOSED_NO_ITEM"
        if state == ST_CANCEL_PENDING:
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_CANCELLED, time.time(), deposit_id))
            self._release_deposit(conn, deposit_id)
            return "applied: CANCEL_PENDING -> CANCELLED, space released"
        if state == ST_PICKUP_OPEN:
            if dep["emptied"]:
                conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                             (ST_COMPLETED, time.time(), deposit_id))
                self._release_deposit(conn, deposit_id)
                return "applied: PICKUP_OPEN -> COMPLETED, space released"
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_ACTIVE, time.time(), deposit_id))
            return "applied: closed without empty confirmation -> ACTIVE, credential stays valid"
        self._anomaly(conn, "UNEXPECTED_CLOSE",
                      f"CLOSED event {event['seq']} while deposit in state {state}",
                      deposit_id)
        return f"applied: unexpected CLOSED in state {state}"

    # ------------------------------------------------------------------ command reconciliation
    def _reconcile_commands(self) -> None:
        with self._connect() as conn:
            pending = conn.execute(
                "SELECT * FROM commands WHERE status=? ORDER BY created_at", (REQ_PENDING,)
            ).fetchall()
        for cmd in pending:
            self._reconcile_one(cmd["command_id"])

    def _reconcile_one(self, command_id: str) -> None:
        with self._connect() as conn:
            cmd = conn.execute("SELECT * FROM commands WHERE command_id=?",
                               (command_id,)).fetchone()
        if not cmd or cmd["status"] != REQ_PENDING:
            return
        try:
            result = self.hw.get_request(command_id)
        except HardwareError:
            # Unknown to hardware (or transport down): resubmit idempotently.
            self._safe_transmit(command_id)
            return
        hw_status = result["status"]
        if hw_status == REQ_PENDING:
            # A timeout is NOT a completion: leave it pending and check again later.
            return
        with self._connect() as conn:
            cmd = conn.execute("SELECT * FROM commands WHERE command_id=?",
                               (command_id,)).fetchone()
            units = self._loads(cmd["units"])
            group_exists = self._find_compartment(conn, cmd["row_id"], units) is not None
            if hw_status == REQ_FAILED:
                conn.execute(
                    "UPDATE commands SET status=?, error=?, updated_at=? WHERE command_id=?",
                    (CMD_FAILED, result.get("error"), time.time(), command_id),
                )
                self._handle_hardware_failure(conn, cmd)
                return
            # EXECUTED. A late result for a group that has since been reshaped away
            # must not touch the new occupant.
            conn.execute(
                "UPDATE commands SET status=?, result=?, updated_at=? WHERE command_id=?",
                (CMD_DONE, json.dumps(result), time.time(), command_id),
            )
            if not group_exists:
                self._anomaly(
                    conn, "LATE_COMMAND_RESULT",
                    f"executed {cmd['kind']} command {command_id} refers to reshaped-away "
                    f"group {units}; no state changed",
                    cmd["deposit_id"],
                )
                return
            followup_open = self._advance_after_success(conn, cmd)
        if followup_open:
            self._safe_transmit(followup_open)

    def _handle_hardware_failure(self, conn: sqlite3.Connection, cmd: sqlite3.Row) -> None:
        deposit_id = cmd["deposit_id"]
        self._anomaly(conn, "COMMAND_FAILED",
                      f"{cmd['kind']} command {cmd['command_id']} failed: {cmd['error']}",
                      deposit_id)
        if cmd["kind"] == REQ_RESHAPE:
            dep = self._get_deposit(conn, deposit_id)
            snapshot = self._loads(dep["reshape_snapshot"]) or []
            self._replace_layout(conn, cmd["row_id"],
                                 [(r[0], r[1]) for r in snapshot], None)
        conn.execute(
            "UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
            (ST_FAILED, time.time(), deposit_id),
        )
        self._release_deposit(conn, deposit_id)

    def _advance_after_success(self, conn: sqlite3.Connection,
                               cmd: sqlite3.Row) -> str | None:
        if cmd["kind"] != REQ_RESHAPE or not cmd["deposit_id"]:
            return None  # open commands are completed by the OPENED event, not by this result
        dep = self._get_deposit(conn, cmd["deposit_id"])
        if dep["state"] == ST_CANCEL_PENDING:
            # Reshape finished after staff cancellation; the empty units were never
            # opened, so the door-closed precondition already holds.
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_CANCELLED, time.time(), dep["deposit_id"]))
            self._release_deposit(conn, dep["deposit_id"])
            return None
        if dep["state"] != ST_RESHAPE_PENDING:
            self._anomaly(conn, "UNEXPECTED_RESHAPE_RESULT",
                          f"reshape completed while deposit in {dep['state']}",
                          dep["deposit_id"])
            return None
        # The follow-up open must not inherit reshape-only transport directives
        # (hold/delay/lose_response/fail). It keeps only the door-behaviour flags
        # so an auto_close policy still applies consistently.
        source_sim = self._loads(cmd["sim"]) or {}
        open_sim = {
            key: source_sim.get(key)
            for key in ("auto_close", "close_delay_seconds",
                        "inject_closed_open_door")
            if key in source_sim
        } or None
        new_cmd = self._create_command(
            conn, dep["deposit_id"], REQ_OPEN, dep["row_id"],
            list(range(dep["start_unit"], dep["end_unit"] + 1)), open_sim
        )
        conn.execute("UPDATE deposits SET updated_at=? WHERE deposit_id=?",
                     (time.time(), dep["deposit_id"]))
        return new_cmd


def create_backend_app(db_path: str, hardware_base_url: str,
                       start_background_worker: bool = True,
                       sync_interval: float = 0.1) -> FastAPI:
    hw = HardwareClient(hardware_base_url)
    service = LockerService(db_path, hw, sync_interval=sync_interval)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Restart recovery: durable PENDING commands and the event watermark are
        # reconciled before serving traffic. Tolerate the hardware still starting.
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                service.sync_once()
                break
            except HardwareError:
                time.sleep(0.1)
        if start_background_worker:
            service.start_worker()
        yield
        service.stop_worker()
        hw.close()

    app = FastAPI(title="Locker Management Backend", lifespan=lifespan)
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

    @app.post("/deposits", status_code=201)
    def deposit(body: DepositRequest):
        status, view = service.deposit(body)
        return JSONResponse(status_code=status, content=view)

    @app.get("/deposits")
    def list_deposits():
        return service.list_deposits()

    @app.get("/deposits/{deposit_id}")
    def deposit_detail(deposit_id: str):
        return service.deposit_detail(deposit_id)

    @app.post("/deposits/{deposit_id}/place")
    def place_item(deposit_id: str):
        return service.place_item(deposit_id)

    @app.post("/deposits/{deposit_id}/cancel")
    def cancel(deposit_id: str):
        return service.cancel(deposit_id)

    @app.post("/pickups", status_code=200)
    def pickup(body: PickupRequest):
        status, view = service.pickup(body)
        return JSONResponse(status_code=status, content=view)

    @app.post("/pickups/empty")
    def confirm_empty(body: EmptyRequest):
        return service.confirm_empty(body)

    @app.get("/exceptions")
    def exceptions():
        return service.exceptions()

    @app.post("/admin/sync")
    def force_sync():
        service.sync_once()
        return {"status": "synced"}

    return app
