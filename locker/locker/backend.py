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
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from .hardware import HardwareClient, HardwareError
from .planning import (
    Compartment,
    affected_units,
    build_target_partition,
    choose_compartment,
    choose_exact_compartment,
    enumerate_compartment_candidates,
    exact_compartment_exists,
)
from .schemas import (
    DOOR_CLOSED,
    DOOR_OPEN,
    EV_CLOSED,
    EV_OPENED,
    PI_IN_FLIGHT,
    PI_OPEN,
    PI_OPEN_PENDING,
    PI_QUEUED,
    PI_RELEASED,
    PI_TAKEN,
    PO_ACTIVE,
    PO_ENDING,
    PO_SETTLED,
    PROXY_FEE_PER_UNIT,
    REQ_EXECUTED,
    REQ_FAILED,
    REQ_OPEN,
    REQ_PENDING,
    REQ_RESHAPE,
    RI_INVALID,
    RI_STARTED,
    RI_STORED,
    RI_UNCLAIMED,
    ROW_ACTIVE,
    ROW_MAINTENANCE,
    ROW_MIGRATING,
    RSV_ACTIVE,
    RSV_CANCELLED,
    RSV_ENDED,
    RSV_EXPIRED,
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
    STL_EXECUTED,
    STL_PENDING,
    TERMINAL_STATES,
    TR_CONFIRMED,
    TR_FAILED,
    TR_PAYMENT,
    TR_PENDING,
    TR_REFUND,
    DepositRequest,
    EmptyRequest,
    GroupClaimRequest,
    GroupReservationRequest,
    MigrationActionRequest,
    MigrateRequest,
    PickupRequest,
    ProxyEndRequest,
    ProxyItemStartRequest,
    ProxyOrderRequest,
    ProxyPaymentRequest,
    RowInitRequest,
)
from .settlement_client import SettlementClient, SettlementError

CMD_DONE = "DONE"
CMD_FAILED = "FAILED"

# Per-item migration stages (mirrored in schemas.py).
MI_RESERVED = "RESERVED"
MI_SOURCE_OPEN_PENDING = "SOURCE_OPEN_PENDING"
MI_SOURCE_OPEN = "SOURCE_OPEN"
MI_SOURCE_CLOSED_UNCONFIRMED = "SOURCE_CLOSED_UNCONFIRMED"
MI_SOURCE_REOPEN_PENDING = "SOURCE_REOPEN_PENDING"
MI_SOURCE_OPEN_FAILED = "SOURCE_OPEN_FAILED"
MI_IN_HAND = "IN_HAND"
MI_TARGET_OPEN_PENDING = "TARGET_OPEN_PENDING"
MI_TARGET_OPEN = "TARGET_OPEN"
MI_TARGET_CLOSED_UNCONFIRMED = "TARGET_CLOSED_UNCONFIRMED"
MI_TARGET_REOPEN_PENDING = "TARGET_REOPEN_PENDING"
MI_TARGET_OPEN_FAILED = "TARGET_OPEN_FAILED"
MI_DONE = "DONE"
MIG_ACCEPTED = "ACCEPTED"
MIG_COMPLETED = "COMPLETED"


class LockerService:
    def __init__(self, db_path: str, hardware: HardwareClient,
                 settlement: SettlementClient, sync_interval: float = 0.1):
        self.db_path = db_path
        self.hw = hardware
        self.settlement = settlement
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
            # Additive migration: existing databases keep working unchanged.
            self._ensure_column(conn, "rows", "status", f"TEXT NOT NULL DEFAULT '{ROW_ACTIVE}'")
            self._ensure_column(conn, "rows", "migration_id", "TEXT")
            self._ensure_column(conn, "compartments", "reserved_for", "TEXT")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS migrations (
                    migration_id TEXT PRIMARY KEY,
                    source_row_id TEXT NOT NULL,
                    target_row_ids TEXT NOT NULL,
                    state TEXT NOT NULL,
                    sim TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    completed_at REAL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS idx_migrations_open_source
                    ON migrations(source_row_id) WHERE state='ACCEPTED';
                CREATE TABLE IF NOT EXISTS migration_items (
                    migration_id TEXT NOT NULL,
                    deposit_id TEXT PRIMARY KEY,
                    item_index INTEGER NOT NULL,
                    size INTEGER NOT NULL,
                    source_row_id TEXT NOT NULL,
                    source_start INTEGER NOT NULL,
                    source_end INTEGER NOT NULL,
                    target_row_id TEXT,
                    target_start INTEGER NOT NULL,
                    target_end INTEGER NOT NULL,
                    stage TEXT NOT NULL,
                    item_taken INTEGER NOT NULL DEFAULT 0,
                    item_placed INTEGER NOT NULL DEFAULT 0,
                    target_reserved INTEGER NOT NULL DEFAULT 0,
                    credential TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_migration_items_batch
                    ON migration_items(migration_id, item_index);
                CREATE TABLE IF NOT EXISTS group_reservations (
                    reservation_id TEXT PRIMARY KEY,
                    row_ids TEXT NOT NULL,
                    state TEXT NOT NULL,
                    deadline_at REAL NOT NULL,
                    sim TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    ended_at REAL
                );
                CREATE TABLE IF NOT EXISTS group_reservation_items (
                    reservation_id TEXT NOT NULL,
                    item_index INTEGER NOT NULL,
                    item_ref TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    claim_code TEXT NOT NULL UNIQUE,
                    state TEXT NOT NULL,
                    deposit_id TEXT,
                    claim_request_id TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (reservation_id, item_index)
                );
                CREATE TABLE IF NOT EXISTS group_claims (
                    request_id TEXT PRIMARY KEY,
                    reservation_id TEXT NOT NULL,
                    item_index INTEGER NOT NULL,
                    deposit_id TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS proxy_orders (
                    order_id TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL UNIQUE,
                    state TEXT NOT NULL,
                    prepaid_amount INTEGER NOT NULL,
                    refund_sim TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    ended_at REAL,
                    settled_at REAL
                );
                CREATE TABLE IF NOT EXISTS proxy_items (
                    order_id TEXT NOT NULL,
                    deposit_id TEXT NOT NULL,
                    item_index INTEGER NOT NULL,
                    credential TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    fee INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    start_request_id TEXT,
                    command_id TEXT,
                    emptied INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (order_id, deposit_id)
                );
                -- A deposit may belong to at most one live proxy item; only a
                -- RELEASED item frees it for a later order.
                CREATE UNIQUE INDEX IF NOT EXISTS idx_proxy_items_live
                    ON proxy_items(deposit_id) WHERE state<>'RELEASED';
                CREATE TABLE IF NOT EXISTS proxy_transfers (
                    request_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    sim TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_proxy_transfers_order
                    ON proxy_transfers(order_id);
                """
            )
            # Group reservations are a whole-batch guarantee; a started item
            # links to its ordinary deposit handshake through these columns.
            self._ensure_column(conn, "deposits", "reservation_id", "TEXT")
            self._ensure_column(conn, "deposits", "reservation_item_index", "INTEGER")

    @staticmethod
    def _ensure_column(conn: sqlite3.Connection, table: str, column: str,
                       ddl: str) -> None:
        info = conn.execute(f"PRAGMA table_info({table})").fetchall()
        if column not in {row["name"] for row in info}:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")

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

    def _unconfirmed_reshape_units(self, conn: sqlite3.Connection, row_id: str) -> set[int]:
        """Units whose compartment shape comes from a reshape not yet confirmed.

        The backend writes the target layout optimistically when it issues a
        reshape, so until the hardware reports the command EXECUTED those
        changed compartments are not trustworthy: a failed reshape would roll
        the layout back. Only compartments left exactly as they were are
        countable for commitment checks. (Unchanged neighbouring compartments
        remain usable and are deliberately not included.)
        """
        units: set[int] = set()
        for cmd in conn.execute(
            "SELECT * FROM commands WHERE status=? AND kind=? AND row_id=?",
            (REQ_PENDING, REQ_RESHAPE, row_id),
        ):
            snapshot = conn.execute(
                "SELECT reshape_snapshot FROM deposits WHERE deposit_id=?",
                (cmd["deposit_id"],),
            ).fetchone()
            partition = self._loads(cmd["partition"])
            if snapshot and snapshot["reshape_snapshot"] and partition:
                old = [Compartment(r[0], r[1], True, True)
                       for r in self._loads(snapshot["reshape_snapshot"])]
                units |= affected_units(old, partition)
            else:  # defensive: without a snapshot, distrust the target units
                units |= set(self._loads(cmd["units"]) or [])
        return units

    def _planning_view(self, conn: sqlite3.Connection, row_id: str) -> list[Compartment]:
        blocked = self._pending_open_units(conn, row_id)
        blocked |= self._reserved_units(conn, row_id)
        blocked |= self._unconfirmed_reshape_units(conn, row_id)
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

    def _available_compartments(
        self,
        conn: sqlite3.Connection,
        row_id: str,
        *,
        partition: list[list[int]] | None = None,
        extra_occupied: list[tuple[int, int]] | None = None,
        extra_frozen: list[tuple[int, int]] | None = None,
    ) -> list[dict]:
        """Whole compartments of one row that a guarantee may use *right now*.

        A compartment counts only when it is part of an active (ACTIVE) row,
        empty, door confirmed CLOSED, carries no unresolved open command, is
        not affected by an unconfirmed reshape, is not frozen by a migration
        or promotion reservation, and is not otherwise occupied.
        `partition` lets a caller evaluate a would-be layout before issuing it;
        `extra_occupied` removes a proposed new occupant (the target of the
        request being judged); `extra_frozen` removes a range that is being
        reserved for a migration or claim before that write is applied.
        """
        if self._row_status(conn, row_id) != ROW_ACTIVE:
            return []
        blocked = self._pending_open_units(conn, row_id)
        blocked |= self._reserved_units(conn, row_id)
        blocked |= self._unconfirmed_reshape_units(conn, row_id)
        occupied_ranges = set(extra_occupied or ())
        frozen_ranges = set(extra_frozen or ())
        if partition is None:
            ranges = [(c["start_unit"], c["end_unit"], c["door_state"],
                       c["deposit_id"], c["reserved_for"])
                      for c in self._compartments(conn, row_id)]
        else:
            actual = {(c["start_unit"], c["end_unit"]): c
                      for c in self._compartments(conn, row_id)}
            ranges = []
            for part in partition:
                start, end = part[0], part[-1]
                current = actual.get((start, end))
                # Untouched compartments keep their real door state/occupancy;
                # reshaped ranges are assessed as newly closed empty slabs.
                door = current["door_state"] if current is not None else DOOR_CLOSED
                dep = current["deposit_id"] if current is not None else None
                reserved = current["reserved_for"] if current is not None else None
                ranges.append((start, end, door, dep, reserved))
        result = []
        for start, end, door, dep, reserved in ranges:
            if dep is not None:
                continue
            if door != DOOR_CLOSED:
                continue
            if (start, end) in occupied_ranges or (start, end) in frozen_ranges:
                continue
            if reserved is not None:
                continue
            if set(range(start, end + 1)) & blocked:
                continue
            result.append({"row_id": row_id, "start": start, "end": end,
                           "size": end - start + 1})
        return result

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

    def _write_row_partition(self, conn: sqlite3.Connection, row_id: str,
                             partition: list[list[int]],
                             target: tuple[int, int],
                             target_deposit_id: str | None) -> None:
        """Install a reshaped partition, preserving every other occupancy.

        A partition change only alters walls; compartments that already exist
        elsewhere in the row keep their depositor (and their door state). Only
        the requested target range is (re)assigned - to the new deposit, or to
        None when it is merely being freed. This is what stops a customer
        reshape from silently freeing other people's stored luggage.
        """
        current = {c["start_unit"]: c for c in self._compartments(conn, row_id)}
        conn.execute("DELETE FROM compartments WHERE row_id=?", (row_id,))
        for part in partition:
            start, end = part[0], part[-1]
            occupant = None
            door = DOOR_CLOSED
            existing = current.get(start)
            if existing is not None and existing["end_unit"] == end:
                occupant = existing["deposit_id"]
                door = existing["door_state"]
            if (start, end) == target:
                occupant = target_deposit_id
            conn.execute(
                "INSERT INTO compartments(row_id, start_unit, end_unit, door_state, "
                "deposit_id) VALUES (?,?,?,?,?)",
                (row_id, start, end, door, occupant),
            )

    def _release_deposit(self, conn: sqlite3.Connection, deposit_id: str) -> None:
        conn.execute(
            "UPDATE compartments SET deposit_id=NULL WHERE deposit_id=?", (deposit_id,)
        )

    def _mark_reservation_item_stored(self, conn: sqlite3.Connection,
                                      deposit_id: str) -> None:
        """A reserved item is now stored with its ordinary credential.

        Once stored it is ordinary luggage: the quota no longer counts it and
        its later pickup/cancel follows the normal flow. A reservation that
        ends does not touch it.
        """
        dep = conn.execute("SELECT * FROM deposits WHERE deposit_id=?",
                           (deposit_id,)).fetchone()
        if not dep or not dep["reservation_id"]:
            return
        conn.execute(
            "UPDATE group_reservation_items SET state=?, updated_at=? "
            "WHERE reservation_id=? AND item_index=?",
            (RI_STORED, time.time(), dep["reservation_id"],
             dep["reservation_item_index"]),
        )

    def _release_reservation_claim(self, conn: sqlite3.Connection,
                                   deposit_id: str, prior_state: str | None = None) -> None:
        """Intake ended without storing anything: the item returns to unclaimed.

        If the reservation is still active the item may be started again with
        a fresh request_id; otherwise it is invalid and the space is ordinary
        public capacity again. The space itself is released by the caller.
        """
        dep = conn.execute("SELECT * FROM deposits WHERE deposit_id=?",
                           (deposit_id,)).fetchone()
        if not dep or not dep["reservation_id"]:
            return
        rsv = conn.execute("SELECT * FROM group_reservations WHERE reservation_id=?",
                           (dep["reservation_id"],)).fetchone()
        item = conn.execute(
            "SELECT * FROM group_reservation_items WHERE reservation_id=? "
            "AND item_index=?",
            (dep["reservation_id"], dep["reservation_item_index"]),
        ).fetchone()
        if not item or item["state"] != RI_STARTED:
            return
        now = time.time()
        if rsv and rsv["state"] == RSV_ACTIVE:
            conn.execute(
                "UPDATE group_reservation_items SET state=?, deposit_id=NULL, "
                "claim_request_id=NULL, updated_at=? WHERE reservation_id=? "
                "AND item_index=?",
                (RI_UNCLAIMED, now, dep["reservation_id"],
                 dep["reservation_item_index"]),
            )
        else:
            # The reservation ended while this item's intake was in progress:
            # a cancelled intake leaves the item invalid, not re-claimable.
            conn.execute(
                "UPDATE group_reservation_items SET state=?, updated_at=? "
                "WHERE reservation_id=? AND item_index=?",
                (RI_INVALID, now, dep["reservation_id"],
                 dep["reservation_item_index"]),
            )

    def _row_status(self, conn: sqlite3.Connection, row_id: str) -> str:
        row = self._get_row(conn, row_id)
        return row["status"]

    def _reserved_units(self, conn: sqlite3.Connection, row_id: str,
                        exclude_migration: str | None = None) -> set[int]:
        """Units frozen for an accepted migration (as origin or as target).

        Reserved units can never be reshaped, reused, or opened by customer
        flows: a target reservation keeps its compartment shape fixed until
        the item is stored there, and a source reservation keeps the item's
        compartment identifiable while the whole batch is still in progress.
        """
        reserved: set[int] = set()
        for item in conn.execute(
            "SELECT i.*, m.state AS migration_state FROM migration_items i "
            "JOIN migrations m ON m.migration_id=i.migration_id "
            "WHERE i.source_row_id=? OR i.target_row_id=?",
            (row_id, row_id),
        ):
            if exclude_migration and item["migration_id"] == exclude_migration:
                continue
            if item["source_row_id"] == row_id and item["migration_state"] == MIG_ACCEPTED:
                reserved.update(range(item["source_start"], item["source_end"] + 1))
            if (item["target_row_id"] == row_id and item["target_reserved"]
                    and item["migration_state"] == MIG_ACCEPTED):
                reserved.update(range(item["target_start"], item["target_end"] + 1))
        return reserved

    def _migration_items(self, conn: sqlite3.Connection,
                         migration_id: str) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM migration_items WHERE migration_id=? ORDER BY item_index",
            (migration_id,),
        ).fetchall()

    def _get_item(self, conn: sqlite3.Connection, migration_id: str,
                  deposit_id: str) -> sqlite3.Row:
        item = conn.execute(
            "SELECT * FROM migration_items WHERE migration_id=? AND deposit_id=?",
            (migration_id, deposit_id),
        ).fetchone()
        if not item:
            raise HTTPException(status_code=404,
                                detail="deposit is not part of this migration")
        return item

    def _set_item_stage(self, conn: sqlite3.Connection, deposit_id: str,
                        stage: str) -> None:
        conn.execute(
            "UPDATE migration_items SET stage=?, updated_at=? WHERE deposit_id=?",
            (stage, time.time(), deposit_id),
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
                reserved = self._reserved_units(conn, row["row_id"])
                comps = []
                for comp in self._compartments(conn, row["row_id"]):
                    units = list(range(comp["start_unit"], comp["end_unit"] + 1))
                    comps.append({
                        "units": units,
                        "door_state": comp["door_state"],
                        "occupied": comp["deposit_id"] is not None,
                        "deposit_id": comp["deposit_id"],
                        # Frozen by an accepted migration: never reallocatable.
                        "reserved_for_migration": bool(set(units) & reserved),
                    })
                result[row["row_id"]] = {
                    "unit_count": row["unit_count"],
                    "status": row["status"],
                    "migration_id": row["migration_id"],
                    "compartments": comps,
                }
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

    # ------------------------------------------------------------------ group reservations
    def _group_reservation(self, conn: sqlite3.Connection,
                           reservation_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM group_reservations WHERE reservation_id=?",
                           (reservation_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404,
                                detail=f"unknown reservation_id {reservation_id}")
        return row

    def _group_items(self, conn: sqlite3.Connection,
                     reservation_id: str) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM group_reservation_items WHERE reservation_id=? "
            "ORDER BY item_index", (reservation_id,)
        ).fetchall()

    def _open_group_reservations(self, conn: sqlite3.Connection) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM group_reservations WHERE state=? ORDER BY created_at",
            (RSV_ACTIVE,),
        ).fetchall()

    def _expire_due_reservations(self, conn: sqlite3.Connection) -> None:
        """Lazily end reservations whose claim deadline has passed.

        Ending only releases unstarted quota; anything whose intake has begun
        keeps its ordinary handshake and is never freed early.
        """
        now = time.time()
        due = conn.execute(
            "SELECT * FROM group_reservations WHERE state=? AND deadline_at<=?",
            (RSV_ACTIVE, now),
        ).fetchall()
        for rsv in due:
            self._end_group_reservation(conn, rsv, RSV_EXPIRED)

    def _end_group_reservation(self, conn: sqlite3.Connection, rsv: sqlite3.Row,
                               new_state: str) -> None:
        if rsv["state"] in RSV_ENDED:
            return
        now = time.time()
        conn.execute(
            "UPDATE group_reservations SET state=?, ended_at=?, updated_at=? "
            "WHERE reservation_id=?",
            (new_state, now, now, rsv["reservation_id"]),
        )
        for item in self._group_items(conn, rsv["reservation_id"]):
            if item["state"] == RI_UNCLAIMED:
                conn.execute(
                    "UPDATE group_reservation_items SET state=?, updated_at=? "
                    "WHERE reservation_id=? AND item_index=?",
                    (RI_INVALID, now, rsv["reservation_id"], item["item_index"]),
                )

    def _unstarted_group_items(self, conn: sqlite3.Connection,
                               exclude_reservation: str | None = None,
                               exclude_item: tuple[str, int | None] | None = None,
                               ) -> list[dict]:
        """Every still-guaranteed item, with the rows its reservation allows."""
        items: list[dict] = []
        for rsv in self._open_group_reservations(conn):
            if exclude_reservation and rsv["reservation_id"] == exclude_reservation:
                continue
            rows = self._loads(rsv["row_ids"])
            for item in self._group_items(conn, rsv["reservation_id"]):
                if item["state"] != RI_UNCLAIMED:
                    continue
                if exclude_item and exclude_item[0] == rsv["reservation_id"]:
                    if exclude_item[1] is None or exclude_item[1] == item["item_index"]:
                        continue
                items.append({"reservation_id": rsv["reservation_id"],
                              "item_index": item["item_index"],
                              "size": item["size"], "row_ids": rows})
        return items

    def _projection_of(self, conn: sqlite3.Connection, row_id: str,
                       occupant: tuple[int, int]) -> list[list[int]] | None:
        """The target layout a standard deposit would create for `occupant`."""
        view = self._planning_view(conn, row_id)
        start, end = occupant
        if not exact_compartment_exists(view, start, end):
            return build_target_partition(view, start, end)
        return [[c.start, c.end] for c in view]

    @staticmethod
    def _match_items(items: list[dict], compartments: list[dict]) -> tuple[list[dict], list[dict]]:
        """Bipartite exact-size matching of guaranteed items onto real compartments.

        Each item may use any compartment of exactly its size in one of its
        reservation's named rows, and no compartment may serve two items.
        Returns (assignments, unsettled_items). A plain augmenting-path
        maximum matching is used, so a greedy early pick can never falsely
        declare infeasibility. Iteration order is deterministic (item order
        then row-id/start-unit), so repeated checks agree.
        """
        comps = sorted(compartments, key=lambda c: (c["row_id"], c["start"]))
        match_of_comp: dict[tuple[str, int], int] = {}
        assignments: dict[int, dict] = {}

        def try_augment(idx: int, seen: set) -> bool:
            item = items[idx]
            for comp in comps:
                key = (comp["row_id"], comp["start"])
                if comp["size"] != item["size"] or key in seen:
                    continue
                if item["row_ids"] and comp["row_id"] not in item["row_ids"]:
                    continue
                seen.add(key)
                holder = match_of_comp.get(key)
                if holder is None or try_augment(holder, seen):
                    match_of_comp[key] = idx
                    assignments[idx] = comp
                    return True
            return False

        for idx in range(len(items)):
            if idx not in assignments:
                try_augment(idx, set())
        unsettled = [items[i] for i in range(len(items)) if i not in assignments]
        ordered_pairs = [{"item": items[i], "compartment": assignments[i]}
                         for i in sorted(assignments)]
        return ordered_pairs, unsettled

    def _quota_feasible(
        self,
        conn: sqlite3.Connection,
        *,
        row_partition: dict[str, list[list[int]]] | None = None,
        extra_occupied: dict[str, list[tuple[int, int]]] | None = None,
        removed_rows: set[str] | None = None,
        exclude_reservation: str | None = None,
        exclude_item: tuple[str, int] | None = None,
        extra_items: list[dict] | None = None,
    ) -> bool:
        """Whether every unstarted guaranteed item can be placed simultaneously.

        Whole, currently realizable compartments in each reservation's named
        rows are pooled and exactly-size matched to all still-guaranteed
        items. `row_partition` evaluates a proposed reshape layout before it is
        issued; `extra_occupied` removes proposed new occupants; `removed_rows`
        models rows leaving service; `exclude_*` drops the item currently being
        started; `extra_items` evaluates a reservation being accepted.
        """
        items = self._unstarted_group_items(
            conn, exclude_reservation=exclude_reservation, exclude_item=exclude_item)
        items.extend(extra_items or [])
        row_ids = sorted({row_id for item in items for row_id in item["row_ids"]})
        compartments: list[dict] = []
        for row_id in row_ids:
            if removed_rows and row_id in removed_rows:
                continue
            compartments.extend(self._available_compartments(
                conn, row_id,
                partition=(row_partition or {}).get(row_id),
                extra_occupied=(extra_occupied or {}).get(row_id)))
        _, unsettled = self._match_items(items, compartments)
        return not unsettled

    def accept_group_reservation(self, body: GroupReservationRequest
                                 ) -> tuple[int, dict]:
        return self._accept_group_reservation(body)

    def _accept_group_reservation(self, body: GroupReservationRequest
                                  ) -> tuple[int, dict]:
        """Accept a whole-batch guarantee or reject it without any side effect.

        Acceptance issues no hardware command and opens no door. It only
        verifies, under the service lock, that every item can be given a
        distinct same-size *existing* ready compartment in the named rows, and
        that every already-accepted reservation still fits alongside.
        """
        row_ids = list(dict.fromkeys(body.row_ids))
        item_refs: list[str] = [item.item_ref for item in body.items]
        if len(set(item_refs)) != len(item_refs):
            raise HTTPException(status_code=409, detail="item_ref must be unique")
        sizes = [item.size for item in body.items]
        with self.lock:
            with self._connect() as conn:
                self._expire_due_reservations(conn)
                for row_id in row_ids:
                    self._get_row(conn, row_id)
                    if self._row_status(conn, row_id) != ROW_ACTIVE:
                        raise HTTPException(
                            status_code=409,
                            detail=f"row {row_id} cannot accept group quota "
                                   f"({self._row_status(conn, row_id)})",
                        )
                available: list[dict] = []
                for row_id in row_ids:
                    available.extend(self._available_compartments(conn, row_id))
                new_items = [{"reservation_id": None, "item_index": index,
                              "size": item.size, "row_ids": row_ids}
                             for index, item in enumerate(body.items)]
                _, unsettled = self._match_items(new_items, available)
                if unsettled:
                    raise HTTPException(
                        status_code=409,
                        detail=("no distinct ready compartments of the requested sizes "
                                f"for {len(unsettled)} item(s) in rows {row_ids}"),
                    )
                if not self._quota_feasible(conn, extra_items=new_items):
                    raise HTTPException(
                        status_code=409,
                        detail="existing group reservations would no longer fit",
                    )
                now = time.time()
                reservation_id = uuid.uuid4().hex
                # Claim codes are short, unique and returned per item.
                claim_codes: list[str] = []
                used_codes = {r["claim_code"] for r in conn.execute(
                    "SELECT claim_code FROM group_reservation_items")}
                while len(claim_codes) < len(body.items):
                    code = secrets.token_hex(4)
                    if code not in used_codes:
                        claim_codes.append(code)
                        used_codes.add(code)
                conn.execute(
                    "INSERT INTO group_reservations(reservation_id, row_ids, state, "
                    "deadline_at, sim, created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                    (reservation_id, json.dumps(row_ids), RSV_ACTIVE,
                     now + body.deadline_seconds,
                     json.dumps(body.sim.model_dump()) if body.sim else None,
                     now, now),
                )
                for index, item in enumerate(body.items):
                    conn.execute(
                        "INSERT INTO group_reservation_items(reservation_id, "
                        "item_index, item_ref, size, claim_code, state, created_at, "
                        "updated_at) VALUES (?,?,?,?,?,?,?,?)",
                        (reservation_id, index, item.item_ref, item.size,
                         claim_codes[index], RI_UNCLAIMED, now, now),
                    )
            with self._connect() as conn:
                return 201, self._group_reservation_view(conn, reservation_id)

    def _group_reservation_view(self, conn: sqlite3.Connection,
                                reservation_id: str) -> dict:
        rsv = self._group_reservation(conn, reservation_id)
        items = self._group_items(conn, reservation_id)
        out_items = []
        for item in items:
            deposit = None
            if item["deposit_id"]:
                deposit = self._deposit_view(
                    self._get_deposit(conn, item["deposit_id"]))
            out_items.append({
                "item_index": item["item_index"],
                "item_ref": item["item_ref"],
                "size": item["size"],
                "claim_code": item["claim_code"],
                "state": item["state"],
                "deposit_id": item["deposit_id"],
                "deposit_state": deposit["state"] if deposit else None,
                "row_id": deposit["row_id"] if deposit else None,
                "units": deposit["units"] if deposit else None,
                "credential": deposit["credential"] if deposit else None,
            })
        status = {
            "reservation_id": rsv["reservation_id"],
            "row_ids": self._loads(rsv["row_ids"]),
            "state": rsv["state"],
            "deadline_at": rsv["deadline_at"],
            "created_at": rsv["created_at"],
            "ended_at": rsv["ended_at"],
            "items_total": len(items),
            "items_unclaimed": sum(1 for i in items if i["state"] == RI_UNCLAIMED),
            "items_starting": sum(1 for i in items if i["state"] == RI_STARTED),
            "items_stored": sum(1 for i in items if i["state"] == RI_STORED),
            "items_invalid": sum(1 for i in items if i["state"] == RI_INVALID),
            "items": out_items,
        }
        return status

    def list_group_reservations(self) -> list[dict]:
        with self.lock, self._connect() as conn:
            self._expire_due_reservations(conn)
            return [self._group_reservation_view(conn, r["reservation_id"])
                    for r in conn.execute(
                        "SELECT * FROM group_reservations ORDER BY created_at").fetchall()]

    def group_reservation_detail(self, reservation_id: str) -> dict:
        with self.lock, self._connect() as conn:
            self._expire_due_reservations(conn)
            return self._group_reservation_view(conn, reservation_id)

    def group_reservation_item_detail(self, reservation_id: str,
                                      claim_code: str) -> dict:
        with self.lock, self._connect() as conn:
            self._expire_due_reservations(conn)
            return self._group_item_view(conn, reservation_id, claim_code)

    def cancel_group_reservation(self, reservation_id: str) -> dict:
        with self.lock, self._connect() as conn:
            rsv = self._group_reservation(conn, reservation_id)
            self._expire_due_reservations(conn)
            rsv = self._group_reservation(conn, reservation_id)
            if rsv["state"] == RSV_CANCELLED:
                return self._group_reservation_view(conn, reservation_id)
            if rsv["state"] != RSV_ACTIVE:
                raise HTTPException(status_code=409,
                                    detail=f"reservation already {rsv['state']}")
            self._end_group_reservation(conn, rsv, RSV_CANCELLED)
            return self._group_reservation_view(conn, reservation_id)

    def _group_item_view(self, conn: sqlite3.Connection, reservation_id: str,
                         claim_code: str) -> dict:
        item = conn.execute(
            "SELECT * FROM group_reservation_items WHERE reservation_id=? "
            "AND claim_code=?", (reservation_id, claim_code),
        ).fetchone()
        if not item:
            raise HTTPException(status_code=404, detail="unknown claim_code")
        view = self._group_reservation_view(conn, reservation_id)
        return next(i for i in view["items"]
                    if i["item_index"] == item["item_index"])

    def _group_item_by_claim(self, conn: sqlite3.Connection,
                             claim_code: str) -> sqlite3.Row:
        item = conn.execute(
            "SELECT * FROM group_reservation_items WHERE claim_code=?",
            (claim_code,)).fetchone()
        if not item:
            raise HTTPException(status_code=404, detail="unknown claim_code")
        return item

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
            result = self.hw.submit_open(cmd["command_id"], cmd["row_id"],
                                        self._loads(cmd["units"]), sim)
        else:
            result = self.hw.submit_reshape(cmd["command_id"], cmd["row_id"],
                                           self._loads(cmd["partition"]), sim)
            result = None
        with self._connect() as conn:
            conn.execute("UPDATE commands SET attempts=attempts+1, updated_at=? "
                         "WHERE command_id=?", (time.time(), cmd["command_id"]))
            if (result is not None and (result.get("status") == REQ_FAILED
                                        or (isinstance(result.get("status"), str)
                                            and result["status"].upper() == "FAILED"))):
                # The submission itself carried the failure: settle at once so
                # the caller sees a stable, retryable FAILED state.
                self._settle_submission_failure(conn, cmd, result.get("error"))

    def _settle_submission_failure(self, conn: sqlite3.Connection, cmd: sqlite3.Row,
                                   error: str | None) -> None:
        conn.execute(
            "UPDATE commands SET status=?, error=?, updated_at=? WHERE command_id=?",
            (CMD_FAILED, error, time.time(), cmd["command_id"]),
        )
        refreshed = conn.execute("SELECT * FROM commands WHERE command_id=?",
                                 (cmd["command_id"],)).fetchone()
        self._handle_hardware_failure(conn, refreshed)

    # ------------------------------------------------------------------ deposit intake
    def deposit(self, body: DepositRequest) -> tuple[int, dict]:
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                row = self._get_row(conn, body.row_id)
                if row["status"] != ROW_ACTIVE:
                    raise HTTPException(
                        status_code=409,
                        detail=f"row {body.row_id} does not accept deposits ({row['status']})",
                    )
                self._expire_due_reservations(conn)
                plan = choose_compartment(self._planning_view(conn, body.row_id), body.size)
                if plan is None:
                    raise HTTPException(
                        status_code=409,
                        detail="no reshapeable empty run can provide a compartment of that size",
                    )
                start, end, cost = plan
                planning = self._planning_view(conn, body.row_id)
                current = self._compartments(conn, body.row_id)
                # The reservation rule: when this row has more than one way to
                # place the request, keep the planner's original preference
                # order among the alternatives that leave every committed group
                # quota placeable. Without active quota on this row the first
                # (legacy) candidate is exactly what the old code chose.
                candidates = enumerate_compartment_candidates(planning, body.size)
                if any(body.row_id in self._loads(r["row_ids"]) for r in
                       self._open_group_reservations(conn)):
                    chosen = None
                    for candidate in candidates:
                        c_start, c_end, _ = candidate
                        projection = self._projection_of(
                            conn, body.row_id, (c_start, c_end))
                        occupant = (c_start, c_end)
                        # The pool of reservation rows is shared, so the whole
                        # quota is re-matched with this proposal applied.
                        if self._quota_feasible(
                                conn,
                                row_partition={body.row_id: projection},
                                extra_occupied={body.row_id: [occupant]}):
                            chosen = candidate
                            break
                    if chosen is None:
                        raise HTTPException(
                            status_code=409,
                            detail=("no placement of this size keeps the committed "
                                    "group reservation placeable"),
                        )
                    start, end, cost = chosen
                    planning = self._planning_view(conn, body.row_id)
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
                    # leftover compartment keeps its previous occupancy, and the
                    # untouched free pieces stay available.
                    self._write_row_partition(
                        conn, body.row_id, partition, (start, end), deposit_id)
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

    # ------------------------------------------------------------------ migration intake
    def migrate_row(self, body: MigrateRequest) -> tuple[int, dict]:
        """Accept a whole-row migration, or reject it leaving the world untouched.

        Preconditions (checked while holding the service lock, so concurrent
        callers observe a single valid serial order):
          * the source row exists, is ACTIVE, and has no open migration;
          * every target row exists, is ACTIVE and is not itself migrating;
          * no unresolved command / pickup / placement handshake anywhere;
          * the source row has no unfinished deposits (all are ACTIVE items);
          * hardware confirms every source door closed;
          * every item can be given one existing, same-size, empty, confirmed
            closed, unreserved target compartment *without any reshape*.

        Acceptance then atomically stops source deposits and cancels this
        batch's pickups by removing credentials and reserving the target
        compartments for each item.
        """
        with self.lock:
            with self._connect() as conn:
                self._get_row(conn, body.source_row_id)
                source_status = self._row_status(conn, body.source_row_id)
                if source_status != ROW_ACTIVE:
                    raise HTTPException(
                        status_code=409,
                        detail=f"source row {body.source_row_id} is {source_status}",
                    )
                target_ids = list(dict.fromkeys(body.target_row_ids))
                for target in target_ids:
                    self._get_row(conn, target)
                    status = self._row_status(conn, target)
                    if status != ROW_ACTIVE:
                        raise HTTPException(
                            status_code=409,
                            detail=f"target row {target} cannot receive migrations ({status})",
                        )
                    if target == body.source_row_id:
                        raise HTTPException(status_code=409,
                                            detail="source row cannot also be a target")

                inbound = conn.execute(
                    "SELECT 1 FROM migration_items i JOIN migrations m "
                    "ON m.migration_id=i.migration_id WHERE i.target_row_id=? "
                    "AND i.target_reserved=1 AND m.state=? LIMIT 1",
                    (body.source_row_id, MIG_ACCEPTED),
                ).fetchone()
                if inbound:
                    raise HTTPException(
                        status_code=409,
                        detail="row still holds inbound migration reservations and cannot "
                               "be taken out of service",
                    )

                open_migration = conn.execute(
                    "SELECT 1 FROM migrations WHERE source_row_id=? AND state=?",
                    (body.source_row_id, MIG_ACCEPTED),
                ).fetchone()
                if open_migration:
                    raise HTTPException(status_code=409,
                                        detail="source row already has an open migration")
                item_reservation = conn.execute(
                    "SELECT 1 FROM migration_items WHERE source_row_id=? AND stage<>?",
                    (body.source_row_id, MI_DONE),
                ).fetchone()
                if item_reservation:
                    raise HTTPException(
                        status_code=409,
                        detail="source row still holds items reserved by an unfinished migration",
                    )

                # No handshake may be mid-flight anywhere in the batch rows.
                for row_id in [body.source_row_id, *target_ids]:
                    if self._pending_open_units(conn, row_id):
                        raise HTTPException(
                            status_code=409,
                            detail=f"row {row_id} has an unresolved open command",
                        )
                busy = conn.execute(
                    "SELECT 1 FROM deposits WHERE state IN (?,?,?) LIMIT 1",
                    (ST_WAIT_OPEN, ST_OPEN, ST_RESHAPE_PENDING),
                ).fetchone()
                if busy:
                    raise HTTPException(
                        status_code=409,
                        detail="an unfinished deposit handshake is still in progress",
                    )

                source_deposits = conn.execute(
                    "SELECT * FROM deposits WHERE row_id=? ORDER BY created_at, deposit_id",
                    (body.source_row_id,),
                ).fetchall()
                unfinished = [d["deposit_id"] for d in source_deposits
                              if d["state"] != ST_ACTIVE]
                if unfinished:
                    raise HTTPException(
                        status_code=409,
                        detail=f"source row has unfinished deposits: {unfinished}",
                    )

                # A proxy pickup with an undetermined or open door anchors its
                # item to this row; only never-started (QUEUED) proxy items may
                # travel with the batch.
                proxy_busy = conn.execute(
                    "SELECT 1 FROM proxy_items i JOIN deposits d "
                    "ON d.deposit_id=i.deposit_id "
                    "WHERE d.row_id=? AND i.state IN (?,?) LIMIT 1",
                    (body.source_row_id, PI_OPEN_PENDING, PI_OPEN),
                ).fetchone()
                if proxy_busy:
                    raise HTTPException(
                        status_code=409,
                        detail="a proxy pickup is still in progress on the source row",
                    )

                # A group reservation counts the source row's promise only
                # while the row is in service: starting maintenance withdraws
                # it. Before anything is written, prove the whole operation
                # (move every item *and* drop the source quota, with each
                # target slot occupied) keeps all remaining quota placeable.
                if not self._migration_keeps_quota(
                        conn, body.source_row_id,
                        [(d["size"], None) for d in source_deposits]):
                    raise HTTPException(
                        status_code=409,
                        detail=("relocating this row would make an active group "
                                "reservation no longer placeable"),
                    )

                try:
                    health = self.hw.row_health(body.source_row_id)
                except HardwareError as exc:
                    raise HTTPException(
                        status_code=503,
                        detail=f"cannot confirm source doors: {exc}",
                    ) from exc
                if not health.get("all_doors_closed") or health.get("has_pending_open"):
                    raise HTTPException(
                        status_code=409,
                        detail="source row doors are not all confirmed closed",
                    )
                self._require_closed_doors(conn, body.source_row_id)

                # Choose every target before mutating anything: the whole batch
                # must be placeable *and* leave every group quota placeable.
                # If any alternative assignment satisfies both, the migration
                # is accepted; only when none exists is it rejected untouched.
                assignments = self._assign_migration_targets(
                    conn, body.source_row_id, target_ids, source_deposits)
                if not assignments:
                    raise HTTPException(
                        status_code=409,
                        detail="source row has no stored items to relocate",
                    )

                now = time.time()
                migration_id = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO migrations(migration_id, source_row_id, target_row_ids, "
                    "state, sim, created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                    (migration_id, body.source_row_id, json.dumps(target_ids),
                     MIG_ACCEPTED, json.dumps(body.sim.model_dump()) if body.sim else None,
                     now, now),
                )
                conn.execute(
                    "UPDATE rows SET status=?, migration_id=? WHERE row_id=?",
                    (ROW_MIGRATING, migration_id, body.source_row_id),
                )
                for index, (dep, target, start, end) in enumerate(assignments):
                    credential = dep["credential"]
                    conn.execute(
                        "INSERT INTO migration_items(migration_id, deposit_id, item_index, "
                        "size, source_row_id, source_start, source_end, target_row_id, "
                        "target_start, target_end, stage, target_reserved, credential, "
                        "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (migration_id, dep["deposit_id"], index, dep["size"],
                         dep["row_id"], dep["start_unit"], dep["end_unit"], target,
                         start, end, MI_RESERVED, 1, credential, now, now),
                    )
                    # Freeze the target compartment: other requests can neither
                    # occupy nor reshape it. It is not marked as a deposit.
                    conn.execute(
                        "UPDATE compartments SET reserved_for=? WHERE row_id=? "
                        "AND start_unit=? AND end_unit=?",
                        (migration_id, target, start, end),
                    )
                    # This batch's pickups stop immediately at the source.
                    conn.execute(
                        "UPDATE deposits SET credential=NULL, updated_at=? "
                        "WHERE deposit_id=?",
                        (now, dep["deposit_id"]),
                    )
                sim = body.sim.model_dump() if body.sim else None
                # Acceptance immediately opens the first item's source door; the
                # item stays paused for the customer until its own handshake ends.
                first_dep = assignments[0][0]
                first_units = list(range(first_dep["start_unit"], first_dep["end_unit"] + 1))
                first_command = self._create_item_open_command(
                    conn, first_dep["deposit_id"], body.source_row_id, first_units, sim)
                self._set_item_stage(conn, first_dep["deposit_id"],
                                     MI_SOURCE_OPEN_PENDING)
            self._safe_transmit(first_command)
            self.sync_once()
            with self._connect() as conn:
                return 201, self.migration_view(conn, migration_id)

    def _require_closed_doors(self, conn: sqlite3.Connection, row_id: str) -> None:
        for comp in self._compartments(conn, row_id):
            if comp["door_state"] != DOOR_CLOSED:
                raise HTTPException(
                    status_code=409,
                    detail=f"compartment {comp['start_unit']}-{comp['end_unit']} "
                           f"of row {row_id} is not confirmed closed",
                )

    def _create_item_open_command(self, conn: sqlite3.Connection, deposit_id: str,
                                  row_id: str, units: list[int],
                                  sim: dict | None) -> str:
        return self._create_command(conn, deposit_id, REQ_OPEN, row_id, units, sim)

    def _migration_target_keeps_quota(
            self, conn: sqlite3.Connection, target: str,
            occupant: tuple[int, int], batch_occupied: list[tuple[int, int]]) -> bool:
        """Whether moving an item into this exact compartment keeps quota.

        The target space is an existing ready compartment of the item's size
        (migration never reshapes) and becomes occupied, so it leaves the
        shared pool; all still-guaranteed items must remain placeable in the
        remaining pool of their reservation rows.
        """
        return self._quota_feasible(
            conn, extra_occupied={target: [occupant, *batch_occupied]})

    def _assign_migration_targets(
            self, conn: sqlite3.Connection, source_row_id: str,
            target_ids: list[str], source_deposits: list[sqlite3.Row]
            ) -> list[tuple[sqlite3.Row, str, int, int]]:
        """Backtracking search for a whole-batch target assignment.

        Migration never reshapes: each item must get an existing, exactly
        same-size ready compartment, and distinct items need distinct
        compartments. A candidate is only usable while every active group
        reservation's unstarted quota stays placeable. Trying every combination
        (rather than one greedy choice per item) is what lets the migration
        proceed whenever *some* placement satisfies both constraints.
        """
        # Candidate compartments per target row: only compartments that already
        # exist as one whole, empty, ready unit range (migration never reshapes).
        candidates: dict[str, list[tuple[int, int]]] = {}
        for target in target_ids:
            comps = self._available_compartments(conn, target)
            candidates[target] = sorted(
                ((c["start"], c["end"]) for c in comps), key=lambda p: (p[0], p[1]))
        used: dict[str, list[tuple[int, int]]] = {t: [] for t in target_ids}

        def search(index: int) -> list[tuple[sqlite3.Row, str, int, int]] | None:
            if index == len(source_deposits):
                return []
            dep = source_deposits[index]
            size = dep["size"]
            for target in target_ids:
                for start, end in candidates[target]:
                    if end - start + 1 != size:
                        continue
                    if any(start == s for s, _ in used[target]):
                        continue
                    batch_occupied = used[target]
                    if not self._migration_target_keeps_quota(
                            conn, target, (start, end), batch_occupied):
                        continue
                    used[target].append((start, end))
                    rest = search(index + 1)
                    if rest is not None:
                        return [(dep, target, start, end), *rest]
                    used[target].pop()
            return None

        result = search(0)
        if result is None:
            raise HTTPException(
                status_code=409,
                detail=("no placement of the whole batch keeps every ready target "
                        "compartment and active group quota intact"),
            )
        return result

    def _migration_keeps_quota(
            self, conn: sqlite3.Connection, source_row_id: str,
            moving: list[tuple[int, None]]) -> bool:
        """Batch-level feasibility of a whole-row migration against quota.

        Runs before any write. The source row leaves service, so any quota it
        carried must be satisfied by the other rows in each reservation's list.
        Moved items land in existing target compartments; those specific slots
        are additionally occupied (the per-item target check applies the same
        rule once the slot is chosen).
        """
        return self._quota_feasible(
            conn, removed_rows={source_row_id})

    # ------------------------------------------------------------------ migration views
    def _item_stage_view(self, item: sqlite3.Row) -> dict:
        stage = item["stage"]
        if stage == MI_DONE:
            custody = "STORED_AT_TARGET"
        elif stage == MI_IN_HAND:
            custody = "STAFF"
        elif stage in (MI_TARGET_OPEN, MI_TARGET_CLOSED_UNCONFIRMED,
                       MI_TARGET_REOPEN_PENDING, MI_TARGET_OPEN_PENDING):
            custody = "TARGET_DOOR"
        else:
            custody = "SOURCE_DOOR"
        return {
            "deposit_id": item["deposit_id"],
            "item_index": item["item_index"],
            "size": item["size"],
            "stage": stage,
            "custody": custody,
            "source_row_id": item["source_row_id"],
            "source_units": list(range(item["source_start"], item["source_end"] + 1)),
            "target_row_id": item["target_row_id"],
            "target_units": list(range(item["target_start"], item["target_end"] + 1)),
            "item_taken": bool(item["item_taken"]),
            "item_placed": bool(item["item_placed"]),
            "reserved": bool(item["target_reserved"]),
            "credential": item["credential"],
            "credential_usable": stage == MI_DONE and bool(item["credential"]),
        }

    def migration_view(self, conn: sqlite3.Connection, migration_id: str) -> dict:
        mig = conn.execute("SELECT * FROM migrations WHERE migration_id=?",
                           (migration_id,)).fetchone()
        if not mig:
            raise HTTPException(status_code=404, detail="unknown migration_id")
        items = [self._item_stage_view(i) for i in self._migration_items(conn, migration_id)]
        source_status = self._row_status(conn, mig["source_row_id"])
        counts: dict[str, int] = {}
        for item in items:
            counts[item["stage"]] = counts.get(item["stage"], 0) + 1
        done = sum(1 for i in items if i["stage"] == MI_DONE)
        remaining = len(items) - done
        # Everything is explained by an accepted validation and the moving item
        # being DONE (or there being none left), so the item driver can call
        # finalize. Completion still additionally requires confirmed emptiness.
        ready_for_finalize = (
            mig["state"] == MIG_ACCEPTED
            and source_status == ROW_MIGRATING
            and all(i["stage"] == MI_DONE for i in items)
        )
        in_progress = [i["deposit_id"] for i in items
                       if i["stage"] not in (MI_DONE, MI_RESERVED)]
        return {
            "migration_id": mig["migration_id"],
            "source_row_id": mig["source_row_id"],
            "target_row_ids": self._loads(mig["target_row_ids"]),
            "state": mig["state"],
            "source_row_status": source_status,
            "created_at": mig["created_at"],
            "updated_at": mig["updated_at"],
            "completed_at": mig["completed_at"],
            "items_total": len(items),
            "items_done": done,
            "items_remaining": remaining,
            "stage_counts": counts,
            # Items still shelved at the source (target compartment reserved).
            "not_started": [i["deposit_id"] for i in items if i["stage"] == MI_RESERVED],
            "in_progress": in_progress,
            "ready_for_finalize": ready_for_finalize,
            "items": items,
        }

    def list_migrations(self) -> list[dict]:
        with self.lock, self._connect() as conn:
            return [self.migration_view(conn, r["migration_id"]) for r in conn.execute(
                "SELECT migration_id FROM migrations ORDER BY created_at").fetchall()]

    def migration_detail(self, migration_id: str) -> dict:
        with self.lock, self._connect() as conn:
            return self.migration_view(conn, migration_id)

    def migration_item_detail(self, migration_id: str, deposit_id: str) -> dict:
        with self.lock, self._connect() as conn:
            return self._item_stage_view(self._get_item(conn, migration_id, deposit_id))

    def item_stages_for_credential(self, credential: str) -> dict:
        with self.lock, self._connect() as conn:
            return self._credential_lookup(conn, credential)

    def _credential_lookup(self, conn: sqlite3.Connection, credential: str) -> dict:
        """Resolve a credential to its deposit, including migration custody.

        Returns a dict:
          {"status": "unknown" | "migrating" | "available" | "unusable",
           "deposit_id": ..., "migration": {...} | None, "detail": ...}
        """
        item = conn.execute(
            "SELECT * FROM migration_items WHERE credential=?", (credential,)
        ).fetchone()
        dep = conn.execute(
            "SELECT * FROM deposits WHERE credential=?", (credential,)
        ).fetchone()
        if item:
            stage = self._item_stage_view(item)
            mig = conn.execute("SELECT * FROM migrations WHERE migration_id=?",
                               (item["migration_id"],)).fetchone()
            if item["stage"] == MI_DONE:
                return {"status": "available", "deposit_id": item["deposit_id"],
                        "migration_id": item["migration_id"],
                        "item": stage,
                        "migration_state": mig["state"] if mig else None}
            return {"status": "migrating", "deposit_id": item["deposit_id"],
                    "migration_id": item["migration_id"], "item": stage,
                    "migration_state": mig["state"] if mig else None,
                    "detail": "item is being relocated; use the migration endpoints"}
        proxy = conn.execute(
            "SELECT * FROM proxy_items WHERE credential=? AND state<>?",
            (credential, PI_RELEASED),
        ).fetchone()
        if proxy:
            return {"status": "proxy", "deposit_id": proxy["deposit_id"],
                    "order_id": proxy["order_id"],
                    "item_state": proxy["state"],
                    "detail": "item is held by a proxy pickup order"}
        if dep:
            return {"status": "unusable", "deposit_id": dep["deposit_id"],
                    "state": dep["state"],
                    "detail": "credential is not currently usable"}
        return {"status": "unknown", "deposit_id": None,
                "detail": "invalid credential"}

    # ------------------------------------------------------------------ migration item actions
    def _migration_commands(self, conn: sqlite3.Connection, deposit_id: str,
                            row_id: str, units: list[int]) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM commands WHERE deposit_id=? AND row_id=? AND units=? "
            "ORDER BY created_at",
            (deposit_id, row_id, json.dumps(units)),
        ).fetchall()

    def _issue_item_open(self, conn: sqlite3.Connection, item: sqlite3.Row, row_id: str,
                         pending_stage: str, sim: dict | None) -> str:
        if row_id == item["source_row_id"]:
            units = list(range(item["source_start"], item["source_end"] + 1))
        else:
            units = list(range(item["target_start"], item["target_end"] + 1))
        self._set_item_stage(conn, item["deposit_id"], pending_stage)
        # The intake directive (e.g. auto_close policy) is inherited only for
        # the automatic first source open, never for staff-initiated actions.
        return self._create_item_open_command(conn, item["deposit_id"], row_id, units, sim)

    def _reopen_item_side(self, conn: sqlite3.Connection, item: sqlite3.Row,
                          row_id: str, failed_stage: str, pending_stage: str,
                          sim: dict | None) -> tuple[str, bool]:
        """Reopen one door, retrying the same command ID after a confirmed failure.

        Retrying with the original ID keeps the hardware idempotent and proves
        to the simulator that this is the same command. A door that merely
        closed before confirmation was never opened by staff, so the reopen is
        a new command.
        """
        if item["stage"] == failed_stage:
            units = (list(range(item["source_start"], item["source_end"] + 1))
                     if row_id == item["source_row_id"]
                     else list(range(item["target_start"], item["target_end"] + 1)))
            failed = None
            for cmd in self._migration_commands(conn, item["deposit_id"], row_id, units):
                if cmd["status"] == CMD_FAILED and cmd["kind"] == REQ_OPEN:
                    failed = cmd
            if failed is not None:
                self._set_item_stage(conn, item["deposit_id"], pending_stage)
                # The retry uses the staff-supplied directive (the old one
                # carries the injected failure); the unit range is unchanged.
                conn.execute(
                    "UPDATE commands SET sim=? WHERE command_id=?",
                    (json.dumps(sim) if sim is not None else None, failed["command_id"]),
                )
                return failed["command_id"], True
        return self._issue_item_open(conn, item, row_id, pending_stage, sim), False

    def _require_staff_may_start_source_open(self, conn: sqlite3.Connection,
                                             item: sqlite3.Row) -> None:
        """Later items start only while the source row is still migrating.

        The caller has already required stage RESERVED, which proves this item
        never had a migration open issued (its own historical deposit commands
        are not relevant here). The first item is opened by the acceptance
        itself and is therefore never in RESERVED.
        """
        if self._row_status(conn, item["source_row_id"]) != ROW_MIGRATING:
            raise HTTPException(status_code=409, detail="source row is not migrating")

    def migration_action(self, migration_id: str, deposit_id: str, action: str,
                         body: MigrationActionRequest) -> dict:
        """Drive one item one handshake step.

        Actions and their hard preconditions:
          take           SOURCE_OPEN -> IN_HAND (source door is confirmed open)
          reopen_source  SOURCE_CLOSED_UNCONFIRMED/SOURCE_OPEN_FAILED -> open source
          open_target    IN_HAND and every source door confirmed closed -> target open
          place          TARGET_OPEN -> item in target, target door still open
          reopen_target  TARGET_CLOSED_UNCONFIRMED/TARGET_OPEN_FAILED -> open target
        A CLOSED fact arriving before the matching confirmation never advances;
        it only enables the reopen action instead.
        """
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                item = self._get_item(conn, migration_id, deposit_id)
                mig = conn.execute("SELECT * FROM migrations WHERE migration_id=?",
                                   (migration_id,)).fetchone()
                if mig["state"] != MIG_ACCEPTED:
                    raise HTTPException(status_code=409,
                                        detail=f"migration is {mig['state']}")
                stage = item["stage"]
                command_id = None
                reuse = False
                if action == "take":
                    if stage != MI_SOURCE_OPEN:
                        raise HTTPException(
                            status_code=409,
                            detail=f"take requires source door open (state {stage})")
                    self._require_closed_doors(conn, item["target_row_id"])
                    conn.execute(
                        "UPDATE migration_items SET item_taken=1, stage=?, updated_at=? "
                        "WHERE deposit_id=?",
                        (MI_IN_HAND, time.time(), deposit_id),
                    )
                elif action == "open_target":
                    if stage != MI_IN_HAND:
                        raise HTTPException(
                            status_code=409,
                            detail=f"open_target requires staff custody (state {stage})")
                    # The staff member physically carries the item: no target
                    # door may open while any source door is still open.
                    self._require_closed_doors(conn, item["source_row_id"])
                    command_id = self._issue_item_open(
                        conn, item, item["target_row_id"], MI_TARGET_OPEN_PENDING, sim)
                elif action == "place":
                    if stage != MI_TARGET_OPEN:
                        raise HTTPException(
                            status_code=409,
                            detail=f"place requires target door open (state {stage})")
                    if not item["item_taken"]:
                        raise HTTPException(
                            status_code=409,
                            detail="item was never confirmed taken from the source")
                    conn.execute(
                        "UPDATE migration_items SET item_placed=1, updated_at=? "
                        "WHERE deposit_id=?",
                        (time.time(), deposit_id),
                    )
                elif action == "reopen_source":
                    if stage not in (MI_SOURCE_CLOSED_UNCONFIRMED, MI_SOURCE_OPEN_FAILED):
                        raise HTTPException(
                            status_code=409,
                            detail=f"source reopen not applicable in state {stage}")
                    command_id, reuse = self._reopen_item_side(
                        conn, item, item["source_row_id"], MI_SOURCE_OPEN_FAILED,
                        MI_SOURCE_OPEN_PENDING, sim)
                elif action == "reopen_target":
                    if stage not in (MI_TARGET_CLOSED_UNCONFIRMED, MI_TARGET_OPEN_FAILED):
                        raise HTTPException(
                            status_code=409,
                            detail=f"target reopen not applicable in state {stage}")
                    command_id, reuse = self._reopen_item_side(
                        conn, item, item["target_row_id"], MI_TARGET_OPEN_FAILED,
                        MI_TARGET_OPEN_PENDING, sim)
                else:
                    raise HTTPException(status_code=400, detail="unknown action")
            if command_id and reuse:
                self._retransmit_failed_command(command_id)
            elif command_id:
                self._safe_transmit(command_id)
            self.sync_once()
            with self._connect() as conn:
                return {
                    "migration_id": migration_id,
                    "item": self._item_stage_view(
                        self._get_item(conn, migration_id, deposit_id)),
                    "migration": self.migration_view(conn, migration_id),
                }

    def start_migration_item(self, migration_id: str, deposit_id: str,
                             body: MigrationActionRequest) -> dict:
        """Start moving a RESERVED item (source open). Idempotently refuses repeats."""
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                item = self._get_item(conn, migration_id, deposit_id)
                mig = conn.execute("SELECT * FROM migrations WHERE migration_id=?",
                                   (migration_id,)).fetchone()
                if mig["state"] != MIG_ACCEPTED:
                    raise HTTPException(status_code=409,
                                        detail=f"migration is {mig['state']}")
                if item["stage"] != MI_RESERVED:
                    raise HTTPException(
                        status_code=409,
                        detail=f"item already started (state {item['stage']})")
                self._require_staff_may_start_source_open(conn, item)
                command_id = self._issue_item_open(
                    conn, item, item["source_row_id"], MI_SOURCE_OPEN_PENDING, sim)
            self._safe_transmit(command_id)
            self.sync_once()
            with self._connect() as conn:
                return {
                    "migration_id": migration_id,
                    "item": self._item_stage_view(
                        self._get_item(conn, migration_id, deposit_id)),
                    "migration": self.migration_view(conn, migration_id),
                }

    def finalize_migration(self, migration_id: str) -> dict:
        """Mark the source row servicable only after proven emptiness.

        Requirements: every item DONE, the physical source row reports every
        door confirmed closed, and the backend holds no item at the source.
        Deposits are completed only now, so the customer credential stays
        unusable until the moving item is genuinely stored at its target.
        """
        with self.lock:
            with self._connect() as conn:
                mig = conn.execute("SELECT * FROM migrations WHERE migration_id=?",
                                   (migration_id,)).fetchone()
                if not mig:
                    raise HTTPException(status_code=404, detail="unknown migration_id")
                if mig["state"] == MIG_COMPLETED:
                    return self.migration_view(conn, migration_id)
                self._finalize_with_conn(conn, mig)
                return self.migration_view(conn, migration_id)

    def _retransmit_failed_command(self, command_id: str) -> None:
        """Re-arm a command the hardware previously failed, keeping its ID.

        The backend row goes back to PENDING so normal reconciliation applies;
        if the submission fails again the hardware reply makes it FAILED again.
        The staff's compensate directive is applied only by the reconciliation
        path (never at submission), so the retried command can really succeed.
        """
        with self._connect() as conn:
            conn.execute(
                "UPDATE commands SET status=?, error=NULL, updated_at=? WHERE command_id=?",
                (REQ_PENDING, time.time(), command_id),
            )
        self._safe_transmit(command_id)
        # Reconciliation polls the hardware; the request may already be done.
        self._reconcile_one(command_id)

    def _wait_for_progress(self, deposit_id: str, timeout: float) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._connect() as conn:
                state = self._get_deposit(conn, deposit_id)["state"]
            if state not in (ST_RESHAPE_PENDING, ST_WAIT_OPEN):
                return
            self.sync_once()
            time.sleep(min(0.05, max(0.0, deadline - time.time())))

    # ------------------------------------------------------------------ staff claim
    def start_group_claim(self, reservation_id: str, claim_code: str,
                          body: GroupClaimRequest) -> tuple[int, dict]:
        """Staff begin storing one reserved item.

        The reservation only promises sizes and named rows, never a pinned
        compartment, so a compliant whole compartment of exactly the claimed
        size is chosen *now* - the same original selection order as ordinary
        intake - and held exclusively for this item through the normal deposit
        handshake. No door is opened before staff ask to start storing.

        Idempotency: the request_id is persisted with the created deposit.
        Re-sending it returns the original deposit record; a second live claim
        for the same item (different request_id) is refused.
        """
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                self._expire_due_reservations(conn)
                rsv = self._group_reservation(conn, reservation_id)
                item = conn.execute(
                    "SELECT * FROM group_reservation_items WHERE reservation_id=? "
                    "AND claim_code=?", (reservation_id, claim_code),
                ).fetchone()
                if not item:
                    raise HTTPException(status_code=404, detail="unknown claim_code")
                replay = conn.execute(
                    "SELECT * FROM group_claims WHERE request_id=?",
                    (body.request_id,)).fetchone()
                if replay:
                    if (replay["reservation_id"] != reservation_id
                            or replay["item_index"] != item["item_index"]):
                        raise HTTPException(
                            status_code=409,
                            detail="request_id was already used for another claim")
                    with self._connect() as conn2:
                        return 200, self._deposit_view(
                            self._get_deposit(conn2, replay["deposit_id"]))
                if rsv["state"] in RSV_ENDED:
                    raise HTTPException(
                        status_code=409,
                        detail=f"reservation is {rsv['state']}; unstarted quota is released")
                if item["state"] != RI_UNCLAIMED:
                    raise HTTPException(
                        status_code=409,
                        detail=f"item already started ({item['state']})")
                row_ids = self._loads(rsv["row_ids"])
                for row_id in row_ids:
                    self._get_row(conn, row_id)
                if sim is None and rsv["sim"] is not None:
                    sim = self._loads(rsv["sim"])
                # Find a compliant exact-size compartment across the named rows,
                # in the planner's original order, that keeps the rest of this
                # reservation placeable. Only a *currently existing* whole
                # compartment qualifies; starting a claim never reshapes.
                placement = None
                for row_id in row_ids:
                    if self._row_status(conn, row_id) != ROW_ACTIVE:
                        continue
                    comps = self._available_compartments(conn, row_id)
                    for comp in sorted(comps, key=lambda c: c["start"]):
                        if comp["size"] != item["size"]:
                            continue
                        if not self._reservation_rest_fits(
                                conn, reservation_id, item["item_index"],
                                row_id, (comp["start"], comp["end"])):
                            continue
                        placement = (row_id, comp)
                        break
                    if placement:
                        break
                if placement is None:
                    raise HTTPException(
                        status_code=409,
                        detail=("no compliant exact-size compartment for this item "
                                "keeps the reservation placeable"),
                    )
                row_id, comp = placement
                deposit_id = uuid.uuid4().hex
                now = time.time()
                conn.execute(
                    "UPDATE compartments SET deposit_id=? WHERE row_id=? "
                    "AND start_unit=?", (deposit_id, row_id, comp["start"]),
                )
                conn.execute(
                    "INSERT INTO deposits(deposit_id, row_id, start_unit, end_unit, "
                    "size, state, created_at, updated_at, reservation_id, "
                    "reservation_item_index) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (deposit_id, row_id, comp["start"], comp["end"],
                     item["size"], ST_WAIT_OPEN, now, now,
                     reservation_id, item["item_index"]),
                )
                open_cmd = self._create_command(
                    conn, deposit_id, REQ_OPEN, row_id,
                    list(range(comp["start"], comp["end"] + 1)), sim)
                conn.execute(
                    "UPDATE group_reservation_items SET state=?, deposit_id=?, "
                    "claim_request_id=?, updated_at=? WHERE reservation_id=? "
                    "AND item_index=?",
                    (RI_STARTED, deposit_id, body.request_id, now,
                     reservation_id, item["item_index"]),
                )
                conn.execute(
                    "INSERT INTO group_claims(request_id, reservation_id, "
                    "item_index, deposit_id, created_at) VALUES (?,?,?,?,?)",
                    (body.request_id, reservation_id, item["item_index"],
                     deposit_id, now),
                )
            self._safe_transmit(open_cmd)
            self.sync_once()
            with self._connect() as conn:
                return 201, self._deposit_view(self._get_deposit(conn, deposit_id))

    def _reservation_rest_fits(self, conn: sqlite3.Connection,
                               reservation_id: str, item_index: int,
                               row_id: str, occupant: tuple[int, int]) -> bool:
        """Whether taking `occupant` keeps every *other* guaranteed item placeable.

        The item being started is removed from the demand (its own space is the
        occupant), and the pool is re-matched across all reservations' rows.
        """
        return self._quota_feasible(
            conn, exclude_item=(reservation_id, item_index),
            extra_occupied={row_id: [occupant]},
        )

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
                    self._release_reservation_claim(conn, deposit_id, ST_CLOSED_NO_ITEM)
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
                    # A credential held by a moving item never resolves: its
                    # value stays secret until it unlocks at the target.
                    raise HTTPException(status_code=404, detail="invalid credential")
                if dep["state"] in TERMINAL_STATES:
                    raise HTTPException(status_code=410,
                                        detail=f"credential no longer usable ({dep['state']})")
                if dep["state"] != ST_ACTIVE:
                    raise HTTPException(status_code=409,
                                        detail=f"cannot pick up in state {dep['state']}")
                if self._live_proxy_item(conn, dep["deposit_id"]):
                    # Accepted into a proxy order: the service desk retrieves
                    # this item, the customer credential stays parked.
                    raise HTTPException(
                        status_code=409,
                        detail="item is held by a proxy pickup order",
                    )
                if self._row_status(conn, dep["row_id"]) != ROW_ACTIVE:
                    raise HTTPException(
                        status_code=409,
                        detail=f"row {dep['row_id']} is out of service for relocation",
                    )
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

    # ------------------------------------------------------------------ proxy pickup orders (代取订单)
    def _get_proxy_order(self, conn: sqlite3.Connection, order_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM proxy_orders WHERE order_id=?",
                           (order_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"unknown order_id {order_id}")
        return row

    def _proxy_items(self, conn: sqlite3.Connection,
                     order_id: str) -> list[sqlite3.Row]:
        return conn.execute(
            "SELECT * FROM proxy_items WHERE order_id=? ORDER BY item_index",
            (order_id,),
        ).fetchall()

    def _get_proxy_item(self, conn: sqlite3.Connection, order_id: str,
                        deposit_id: str) -> sqlite3.Row:
        item = conn.execute(
            "SELECT * FROM proxy_items WHERE order_id=? AND deposit_id=?",
            (order_id, deposit_id),
        ).fetchone()
        if not item:
            raise HTTPException(status_code=404,
                                detail="deposit is not part of this proxy order")
        return item

    def _live_proxy_item(self, conn: sqlite3.Connection,
                         deposit_id: str) -> sqlite3.Row | None:
        """The proxy item currently holding this deposit, if any.

        A RELEASED item no longer holds anything: the deposit is ordinary
        luggage again and may join a later order.
        """
        return conn.execute(
            "SELECT * FROM proxy_items WHERE deposit_id=? AND state<>?",
            (deposit_id, PI_RELEASED),
        ).fetchone()

    def _order_money(self, conn: sqlite3.Connection, order_id: str) -> dict:
        """Authoritative money view, derived from item and transfer facts.

        received        payments the settlement confirmed (已收)
        consumed        fees of items confirmed taken (已耗用)
        reserved        fees frozen by door opens with undetermined outcomes
        refunded        refunds the settlement confirmed (实退)
        refund_pending  refunds submitted but not yet confirmed (待确认退款)
        available       what a new door open may still draw on
        """
        consumed = reserved = 0
        for item in conn.execute(
                "SELECT state, fee FROM proxy_items WHERE order_id=?", (order_id,)):
            if item["state"] == PI_TAKEN:
                consumed += item["fee"]
            elif item["state"] in PI_IN_FLIGHT:
                reserved += item["fee"]
        received = refunded = refund_pending = payment_pending = 0
        for tr in conn.execute(
                "SELECT kind, amount, status FROM proxy_transfers WHERE order_id=?",
                (order_id,)):
            if tr["status"] == TR_CONFIRMED:
                if tr["kind"] == TR_PAYMENT:
                    received += tr["amount"]
                else:
                    refunded += tr["amount"]
            elif tr["status"] == TR_PENDING:
                if tr["kind"] == TR_PAYMENT:
                    payment_pending += tr["amount"]
                else:
                    refund_pending += tr["amount"]
        return {
            "received": received,
            "consumed": consumed,
            "reserved": reserved,
            "refunded": refunded,
            "refund_pending": refund_pending,
            "payment_pending": payment_pending,
            "available": received - consumed - reserved - refund_pending - refunded,
        }

    def _proxy_item_view(self, conn: sqlite3.Connection, item: sqlite3.Row) -> dict:
        dep = conn.execute("SELECT * FROM deposits WHERE deposit_id=?",
                           (item["deposit_id"],)).fetchone()
        return {
            "deposit_id": item["deposit_id"],
            "item_index": item["item_index"],
            "credential": item["credential"],
            "size": item["size"],
            "fee": item["fee"],
            "state": item["state"],
            # The deposit's *current* location: after a migration this is the
            # new compartment the proxy pickup will open.
            "row_id": dep["row_id"] if dep else None,
            "units": (list(range(dep["start_unit"], dep["end_unit"] + 1))
                      if dep else None),
            "deposit_state": dep["state"] if dep else None,
            "emptied": bool(item["emptied"]),
            "start_request_id": item["start_request_id"],
            "command_id": item["command_id"],
            "last_error": item["last_error"],
        }

    def _proxy_order_view(self, conn: sqlite3.Connection, order_id: str) -> dict:
        order = self._get_proxy_order(conn, order_id)
        money = self._order_money(conn, order_id)
        items = [self._proxy_item_view(conn, i)
                 for i in self._proxy_items(conn, order_id)]
        transfers = [
            {"request_id": t["request_id"], "kind": t["kind"],
             "amount": t["amount"], "status": t["status"], "error": t["error"]}
            for t in conn.execute(
                "SELECT * FROM proxy_transfers WHERE order_id=? "
                "ORDER BY created_at", (order_id,)).fetchall()
        ]
        return {
            "order_id": order["order_id"],
            "request_id": order["request_id"],
            "state": order["state"],
            "prepaid_amount": order["prepaid_amount"],
            "received_amount": money["received"],
            "consumed_amount": money["consumed"],
            "reserved_amount": money["reserved"],
            "available_amount": money["available"],
            "payment_pending_amount": money["payment_pending"],
            "pending_refund_amount": money["refund_pending"],
            "refunded_amount": money["refunded"],
            "items": items,
            "transfers": transfers,
            "created_at": order["created_at"],
            "ended_at": order["ended_at"],
            "settled_at": order["settled_at"],
        }

    def _proxy_item_payload(self, conn: sqlite3.Connection, order_id: str,
                            item: sqlite3.Row) -> dict:
        return {"order_id": order_id,
                "item": self._proxy_item_view(conn, item),
                "order": self._proxy_order_view(conn, order_id)}

    def create_proxy_order(self, body: ProxyOrderRequest) -> tuple[int, dict]:
        """Accept a proxy pickup order, or replay the original record.

        Acceptance collects no door and opens nothing: it validates every
        credential, parks each item as QUEUED (ordinary pickup is refused for
        it from now on) and submits the prepayment to the settlement service.
        The prepayment may be smaller than the total fee; items simply cannot
        start until the confirmed balance covers their own fee.
        """
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                replay = conn.execute(
                    "SELECT * FROM proxy_orders WHERE request_id=?",
                    (body.request_id,)).fetchone()
                if replay:
                    items = self._proxy_items(conn, replay["order_id"])
                    if (replay["prepaid_amount"] != body.prepaid_amount
                            or sorted(i["credential"] for i in items)
                            != sorted(body.credentials)):
                        raise HTTPException(
                            status_code=409,
                            detail="request_id was already used for a different "
                                   "proxy order")
                    return 200, self._proxy_order_view(conn, replay["order_id"])
                if len(set(body.credentials)) != len(body.credentials):
                    raise HTTPException(status_code=409,
                                        detail="credentials must be unique")
                deposits = []
                for credential in body.credentials:
                    dep = conn.execute(
                        "SELECT * FROM deposits WHERE credential=?",
                        (credential,)).fetchone()
                    if not dep:
                        raise HTTPException(status_code=404,
                                            detail="invalid credential")
                    if dep["state"] != ST_ACTIVE:
                        raise HTTPException(
                            status_code=409,
                            detail=f"deposit {dep['deposit_id']} is not stored "
                                   f"(state {dep['state']})")
                    if self._live_proxy_item(conn, dep["deposit_id"]):
                        raise HTTPException(
                            status_code=409,
                            detail=f"deposit {dep['deposit_id']} already belongs "
                                   f"to a proxy order")
                    deposits.append(dep)
                now = time.time()
                order_id = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO proxy_orders(order_id, request_id, state, "
                    "prepaid_amount, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                    (order_id, body.request_id, PO_ACTIVE, body.prepaid_amount,
                     now, now),
                )
                for index, dep in enumerate(deposits):
                    conn.execute(
                        "INSERT INTO proxy_items(order_id, deposit_id, item_index, "
                        "credential, size, fee, state, created_at, updated_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?)",
                        (order_id, dep["deposit_id"], index, dep["credential"],
                         dep["size"], dep["size"] * PROXY_FEE_PER_UNIT,
                         PI_QUEUED, now, now),
                    )
                payment_id = None
                if body.prepaid_amount > 0:
                    payment_id = f"{order_id}:payment:1"
                    self._create_transfer(conn, order_id, payment_id, TR_PAYMENT,
                                          body.prepaid_amount, sim)
            # Settlement call outside the write transaction.
            if payment_id:
                self._safe_submit_transfer(payment_id)
                self._reconcile_one_transfer(payment_id)
            with self._connect() as conn:
                return 201, self._proxy_order_view(conn, order_id)

    def add_proxy_payment(self, order_id: str,
                          body: ProxyPaymentRequest) -> tuple[int, dict]:
        """Top up an active order (or retry after a failed payment)."""
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                order = self._get_proxy_order(conn, order_id)
                replay = conn.execute(
                    "SELECT * FROM proxy_transfers WHERE request_id=?",
                    (body.request_id,)).fetchone()
                if replay:
                    if (replay["order_id"] != order_id
                            or replay["kind"] != TR_PAYMENT
                            or replay["amount"] != body.amount):
                        raise HTTPException(
                            status_code=409,
                            detail="request_id was already used for a different "
                                   "transfer")
                    return 200, self._proxy_order_view(conn, order_id)
                if order["state"] != PO_ACTIVE:
                    raise HTTPException(
                        status_code=409,
                        detail=f"order is {order['state']}; no new payments")
                self._create_transfer(conn, order_id, body.request_id,
                                      TR_PAYMENT, body.amount, sim)
            self._safe_submit_transfer(body.request_id)
            self._reconcile_one_transfer(body.request_id)
            with self._connect() as conn:
                return 201, self._proxy_order_view(conn, order_id)

    def list_proxy_orders(self) -> list[dict]:
        with self.lock, self._connect() as conn:
            return [self._proxy_order_view(conn, r["order_id"]) for r in
                    conn.execute("SELECT order_id FROM proxy_orders "
                                 "ORDER BY created_at").fetchall()]

    def proxy_order_detail(self, order_id: str) -> dict:
        with self.lock, self._connect() as conn:
            return self._proxy_order_view(conn, order_id)

    def start_proxy_item(self, order_id: str, deposit_id: str,
                         body: ProxyItemStartRequest) -> dict:
        """Issue the open command for one item, idempotent by request_id.

        Preconditions: the order is still ACTIVE, the item was never started
        with a different request id, the deposit is retrievable right now
        (not mid-migration, row in service), and the confirmed balance covers
        this fee on top of every other undetermined door open.
        """
        sim = body.sim.model_dump() if body.sim else None
        with self.lock:
            with self._connect() as conn:
                order = self._get_proxy_order(conn, order_id)
                item = self._get_proxy_item(conn, order_id, deposit_id)
                if item["start_request_id"] == body.request_id:
                    # The very same request: report the recorded outcome,
                    # never open the door twice.
                    return self._proxy_item_payload(conn, order_id, item)
                if item["state"] != PI_QUEUED:
                    raise HTTPException(
                        status_code=409,
                        detail=f"item already started (state {item['state']})")
                if order["state"] != PO_ACTIVE:
                    raise HTTPException(
                        status_code=409,
                        detail=f"order is {order['state']}; no new door opens")
                dep = self._get_deposit(conn, deposit_id)
                if dep["state"] != ST_ACTIVE or dep["credential"] is None:
                    raise HTTPException(
                        status_code=409,
                        detail="item is not currently retrievable")
                if self._row_status(conn, dep["row_id"]) != ROW_ACTIVE:
                    raise HTTPException(
                        status_code=409,
                        detail=f"row {dep['row_id']} is out of service; the item "
                               f"may be relocating")
                money = self._order_money(conn, order_id)
                if money["available"] < item["fee"]:
                    raise HTTPException(
                        status_code=409,
                        detail="confirmed balance cannot cover this pickup "
                               "alongside the other undetermined door opens")
                units = list(range(dep["start_unit"], dep["end_unit"] + 1))
                command_id = self._create_command(
                    conn, deposit_id, REQ_OPEN, dep["row_id"], units, sim)
                conn.execute(
                    "UPDATE proxy_items SET state=?, start_request_id=?, "
                    "command_id=?, emptied=0, last_error=NULL, updated_at=? "
                    "WHERE order_id=? AND deposit_id=?",
                    (PI_OPEN_PENDING, body.request_id, command_id, time.time(),
                     order_id, deposit_id),
                )
            self._safe_transmit(command_id)
            self.sync_once()
            with self._connect() as conn:
                return self._proxy_item_payload(
                    conn, order_id, self._get_proxy_item(conn, order_id, deposit_id))

    def confirm_proxy_empty(self, order_id: str, deposit_id: str) -> dict:
        """Service desk confirms the item was taken out of the open door.

        Allowed while the order is ACTIVE and after it started ENDING: an
        approved pickup always finishes its handshake. The fee is charged
        only when the door-close fact arrives after this confirmation.
        """
        with self.lock, self._connect() as conn:
            self._get_proxy_order(conn, order_id)
            item = self._get_proxy_item(conn, order_id, deposit_id)
            if item["state"] != PI_OPEN:
                raise HTTPException(
                    status_code=409,
                    detail="can only confirm empty while the proxy door is open")
            if not item["emptied"]:
                conn.execute(
                    "UPDATE proxy_items SET emptied=1, updated_at=? "
                    "WHERE order_id=? AND deposit_id=?",
                    (time.time(), order_id, deposit_id),
                )
            return self._proxy_item_payload(
                conn, order_id, self._get_proxy_item(conn, order_id, deposit_id))

    def end_proxy_order(self, order_id: str,
                        body: ProxyEndRequest | None = None) -> dict:
        """Customer ends the order. Idempotent; safe to repeat.

        Items never started leave the order at once (ordinary pickup works
        again); items mid-pickup keep their approved handshake until the door
        facts prove whether they were taken. The provably unneeded prepayment
        is refunded first; more follows as the undetermined pickups resolve.
        """
        sim = body.sim.model_dump() if body and body.sim else None
        with self.lock:
            with self._connect() as conn:
                order = self._get_proxy_order(conn, order_id)
                if order["state"] == PO_ACTIVE:
                    now = time.time()
                    conn.execute(
                        "UPDATE proxy_orders SET state=?, refund_sim=?, ended_at=?, "
                        "updated_at=? WHERE order_id=?",
                        (PO_ENDING,
                         json.dumps(sim) if sim is not None else None,
                         now, now, order_id),
                    )
                    conn.execute(
                        "UPDATE proxy_items SET state=?, updated_at=? "
                        "WHERE order_id=? AND state=?",
                        (PI_RELEASED, now, order_id, PI_QUEUED),
                    )
                new_refunds = self._proxy_order_progress(conn, order_id)
            for request_id in new_refunds:
                self._safe_submit_transfer(request_id)
                self._reconcile_one_transfer(request_id)
            with self._connect() as conn:
                return self._proxy_order_view(conn, order_id)

    def _proxy_order_progress(self, conn: sqlite3.Connection,
                              order_id: str) -> list[str]:
        """Advance an ENDING order's money: issue due refunds, settle when done.

        Returns the request IDs of newly created refund transfers; callers
        submit them after the current transaction commits. Settlement is
        reached only when every item is resolved, no transfer is in flight,
        and the confirmed refunds exactly equal received minus consumed.
        """
        order = self._get_proxy_order(conn, order_id)
        if order["state"] != PO_ENDING:
            return []
        money = self._order_money(conn, order_id)
        new_ids: list[str] = []
        if money["available"] > 0 and money["refund_pending"] == 0:
            seq = conn.execute(
                "SELECT COUNT(*) c FROM proxy_transfers WHERE order_id=? AND kind=?",
                (order_id, TR_REFUND)).fetchone()["c"] + 1
            request_id = f"{order_id}:refund:{seq}"
            self._create_transfer(conn, order_id, request_id, TR_REFUND,
                                  money["available"],
                                  self._loads(order["refund_sim"]))
            new_ids.append(request_id)
            money = self._order_money(conn, order_id)
        busy = conn.execute(
            "SELECT 1 FROM proxy_items WHERE order_id=? AND state IN (?,?,?)",
            (order_id, PI_QUEUED, PI_OPEN_PENDING, PI_OPEN)).fetchone()
        pending = conn.execute(
            "SELECT 1 FROM proxy_transfers WHERE order_id=? AND status=?",
            (order_id, TR_PENDING)).fetchone()
        if (not busy and not pending
                and money["refunded"] == money["received"] - money["consumed"]):
            now = time.time()
            conn.execute(
                "UPDATE proxy_orders SET state=?, settled_at=?, updated_at=? "
                "WHERE order_id=?",
                (PO_SETTLED, now, now, order_id),
            )
        return new_ids

    # ------------------------------------------------------------------ proxy transfers
    def _create_transfer(self, conn: sqlite3.Connection, order_id: str,
                         request_id: str, kind: str, amount: int,
                         sim: dict | None) -> None:
        conn.execute(
            "INSERT INTO proxy_transfers(request_id, order_id, kind, amount, "
            "status, sim, attempts, created_at, updated_at) "
            "VALUES (?,?,?,?,?,?,0,?,?)",
            (request_id, order_id, kind, amount, TR_PENDING,
             json.dumps(sim) if sim is not None else None,
             time.time(), time.time()),
        )

    def _safe_submit_transfer(self, request_id: str) -> None:
        """Submit a durable transfer to the settlement; failures stay retryable."""
        with self._connect() as conn:
            tr = conn.execute("SELECT * FROM proxy_transfers WHERE request_id=?",
                              (request_id,)).fetchone()
        if not tr or tr["status"] != TR_PENDING:
            return
        try:
            self.settlement.submit_transfer(request_id, tr["kind"],
                                            tr["order_id"], tr["amount"],
                                            self._loads(tr["sim"]))
        except SettlementError as exc:
            # Stays PENDING; the sync loop resubmits the idempotent request.
            with self._connect() as conn:
                self._anomaly(conn, "TRANSFER_TRANSMIT",
                              f"transfer {request_id} submit failed: {exc}", None)
            return
        with self._connect() as conn:
            conn.execute(
                "UPDATE proxy_transfers SET attempts=attempts+1, updated_at=? "
                "WHERE request_id=?", (time.time(), request_id))

    def _reconcile_transfers(self) -> None:
        with self._connect() as conn:
            pending = [r["request_id"] for r in conn.execute(
                "SELECT request_id FROM proxy_transfers WHERE status=? "
                "ORDER BY created_at", (TR_PENDING,)).fetchall()]
        for request_id in pending:
            self._reconcile_one_transfer(request_id)

    def _reconcile_one_transfer(self, request_id: str) -> None:
        with self._connect() as conn:
            tr = conn.execute("SELECT * FROM proxy_transfers WHERE request_id=?",
                              (request_id,)).fetchone()
        if not tr or tr["status"] != TR_PENDING:
            return
        try:
            result = self.settlement.get_transfer(request_id)
        except SettlementError:
            # Unknown to the settlement (never submitted, or the submit answer
            # was lost before persisting there) or transport down: (re)submit
            # the very same durable transfer ID.
            self._safe_submit_transfer(request_id)
            return
        if result["status"] == STL_PENDING:
            # In flight is not a result: the money is treated as not moved yet.
            return
        with self._connect() as conn:
            tr = conn.execute("SELECT * FROM proxy_transfers WHERE request_id=?",
                              (request_id,)).fetchone()
            if not tr or tr["status"] != TR_PENDING:
                return
            if result["status"] == STL_EXECUTED:
                new_status, error = TR_CONFIRMED, None
            else:
                new_status, error = TR_FAILED, result.get("error")
            conn.execute(
                "UPDATE proxy_transfers SET status=?, error=?, updated_at=? "
                "WHERE request_id=?",
                (new_status, error, time.time(), request_id),
            )
            if new_status == TR_FAILED:
                self._anomaly(conn, "TRANSFER_FAILED",
                              f"{tr['kind']} transfer {request_id} failed: {error}",
                              None)
            new_refunds = self._proxy_order_progress(conn, tr["order_id"])
        for rid in new_refunds:
            self._safe_submit_transfer(rid)
            self._reconcile_one_transfer(rid)

    def _proxy_sweep(self) -> None:
        """Periodic money housekeeping for ENDING orders (refunds, settlement)."""
        with self._connect() as conn:
            order_ids = [r["order_id"] for r in conn.execute(
                "SELECT order_id FROM proxy_orders WHERE state=?",
                (PO_ENDING,)).fetchall()]
        new_refunds: list[str] = []
        for order_id in order_ids:
            with self._connect() as conn:
                new_refunds.extend(self._proxy_order_progress(conn, order_id))
        for request_id in new_refunds:
            self._safe_submit_transfer(request_id)
            self._reconcile_one_transfer(request_id)

    # ------------------------------------------------------------------ proxy door facts
    def _proxy_item_for_event(self, conn: sqlite3.Connection,
                              deposit_id: str | None) -> sqlite3.Row | None:
        """The proxy item awaiting door facts for this deposit, if any."""
        if deposit_id is None:
            return None
        return conn.execute(
            "SELECT * FROM proxy_items WHERE deposit_id=? AND state IN (?,?)",
            (deposit_id, PI_OPEN_PENDING, PI_OPEN),
        ).fetchone()

    def _apply_proxy_opened(self, conn: sqlite3.Connection, item: sqlite3.Row,
                            event: dict) -> str:
        if item["state"] == PI_OPEN_PENDING:
            conn.execute(
                "UPDATE proxy_items SET state=?, updated_at=? "
                "WHERE order_id=? AND deposit_id=?",
                (PI_OPEN, time.time(), item["order_id"], item["deposit_id"]),
            )
            return "applied: proxy pickup door opened"
        return "applied: proxy door already open"

    def _apply_proxy_closed(self, conn: sqlite3.Connection, item: sqlite3.Row,
                            event: dict) -> str:
        order = self._get_proxy_order(conn, item["order_id"])
        if item["state"] == PI_OPEN:
            if item["emptied"]:
                # The only charging point: confirmed empty AND door closed.
                conn.execute(
                    "UPDATE proxy_items SET state=?, updated_at=? "
                    "WHERE order_id=? AND deposit_id=?",
                    (PI_TAKEN, time.time(), item["order_id"], item["deposit_id"]),
                )
                conn.execute(
                    "UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                    (ST_COMPLETED, time.time(), item["deposit_id"]),
                )
                self._release_deposit(conn, item["deposit_id"])
                return "applied: proxy item taken, fee charged"
            # Closed before the empty confirmation: never charged. An active
            # order may retry; an ending order hands the item back to the
            # ordinary pickup flow.
            new_state = PI_QUEUED if order["state"] == PO_ACTIVE else PI_RELEASED
            conn.execute(
                "UPDATE proxy_items SET state=?, command_id=NULL, updated_at=? "
                "WHERE order_id=? AND deposit_id=?",
                (new_state, time.time(), item["order_id"], item["deposit_id"]),
            )
            return "applied: proxy door closed before empty confirmation; not charged"
        # OPEN_PENDING: the open command is still unresolved; a close fact
        # cannot settle it. Until the command result arrives the item is
        # treated as possibly taken.
        return "applied: proxy open still unresolved; no advance"

    # ------------------------------------------------------------------ event stream
    def sync_once(self) -> None:
        """Reconcile pending commands, then drain hardware events.

        Commands first so a reshaped-then-opened sequence has already advanced
        the deposit to WAIT_OPEN before its OPENED fact is interpreted.
        Safe to run repeatedly; everything is idempotent.
        """
        with self.lock:
            self._reconcile_commands()
            self._reconcile_transfers()
            self._pull_and_apply_events()
            self._proxy_sweep()
            try:
                self.retry_finalize_pending()
            except Exception:  # pragma: no cover - never break the sync loop
                pass
            # Deadlines are also enforced without waiting for an API call, so
            # released quota becomes public capacity even on an idle backend.
            try:
                with self._connect() as conn:
                    self._expire_due_reservations(conn)
            except Exception:  # pragma: no cover - never break the sync loop
                pass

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
        # A migration move preserves the compartment's shape (same size, no
        # reshape), so a door report may legitimately arrive after the item was
        # stored at the target and the source reservation was dropped. Resolve
        # it against the item's source group instead of calling it stale.
        comp = self._find_compartment(conn, event["row_id"], event["units"])
        side = self._migration_item_by_side(
            conn, event["row_id"], event["units"], source=True)
        if side is not None and side["stage"] == MI_DONE:
            # Finished batch: log only. A replay must not touch door state of a
            # compartment that is no longer part of any move.
            return self._apply_migration_event_without_compartment(
                conn, event, side)
        if comp is None and side is not None:
            return self._apply_migration_event_without_compartment(
                conn, event, side)
        return self._apply_event_to_compartment(conn, event, comp)

    def _apply_migration_event_without_compartment(
            self, conn: sqlite3.Connection, event: dict, item: sqlite3.Row) -> None:
        dup = conn.execute("SELECT 1 FROM event_log WHERE seq=?", (event["seq"],)).fetchone()
        if dup:
            return
        units = list(event["units"])
        if item["stage"] == MI_DONE:
            # The item is stored at its target and the source reservation has
            # been dropped: keep the report in the log but never rebuild layout.
            conn.execute(
                "INSERT INTO event_log(seq, row_id, units, event_type, request_id, applied, "
                "reason, created_at, processed_at) VALUES (?,?,?,?,?,0,?,?,?)",
                (event["seq"], event["row_id"], json.dumps(units), event["event_type"],
                 event["request_id"],
                 "stale: item already stored at its target", event["created_at"],
                 time.time()),
            )
            return
        # Reinstall the source group as an empty, closed phantom compartment so
        # the monotonic cursor logic stays uniform; it disappears at finalize.
        # Never create one that would overlap a real compartment.
        overlap = conn.execute(
            "SELECT 1 FROM compartments WHERE row_id=? AND start_unit<=? AND end_unit>=?",
            (event["row_id"], units[-1], units[0]),
        ).fetchone()
        if overlap:
            self._anomaly(conn, "STALE_EVENT",
                          f"event {event['seq']} for {event['row_id']} {units} overlaps "
                          f"a current compartment; ignored")
            return
        conn.execute(
            "INSERT INTO compartments(row_id, start_unit, end_unit, door_state, reserved_for) "
            "VALUES (?,?,?,?,?)",
            (event["row_id"], units[0], units[-1], DOOR_CLOSED, item["migration_id"]),
        )
        phantom = self._find_compartment(conn, event["row_id"], units)
        if phantom is None or phantom["deposit_id"] is not None:
            self._anomaly(conn, "STALE_EVENT",
                          f"event {event['seq']} for {event['row_id']} {units} ignored")
            return
        return self._apply_event_to_compartment(conn, event, phantom)

    def _apply_event_to_compartment(self, conn: sqlite3.Connection, event: dict,
                                    comp: sqlite3.Row | None) -> None:
        units = event["units"]
        start, end = units[0], units[-1]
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
        item = self._migration_item_for_event(conn, event, deposit_id)
        if item is not None:
            return self._apply_migration_opened(conn, item, event)
        proxy = self._proxy_item_for_event(conn, deposit_id)
        if proxy is not None:
            return self._apply_proxy_opened(conn, proxy, event)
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
        item = self._migration_item_for_event(conn, event, deposit_id)
        if item is not None:
            return self._apply_migration_closed(conn, item, event)
        proxy = self._proxy_item_for_event(conn, deposit_id)
        if proxy is not None:
            return self._apply_proxy_closed(conn, proxy, event)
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
                self._mark_reservation_item_stored(conn, deposit_id)
                return "applied: OPEN -> ACTIVE, credential issued"
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_CLOSED_NO_ITEM, time.time(), deposit_id))
            # A reservation claim's space is safe to hand back as soon as the
            # no-item close is confirmed: the still-active reservation may then
            # start this piece again with a fresh request id. Ordinary
            # deposits keep the historical rule (space is freed on cancel) so
            # the door-not-closed injection is never reused prematurely.
            if dep["reservation_id"]:
                self._release_deposit(conn, deposit_id)
                self._release_reservation_claim(conn, deposit_id, ST_CLOSED_NO_ITEM)
            return "applied: OPEN -> CLOSED_NO_ITEM"
        if state == ST_CANCEL_PENDING:
            conn.execute("UPDATE deposits SET state=?, updated_at=? WHERE deposit_id=?",
                         (ST_CANCELLED, time.time(), deposit_id))
            self._release_deposit(conn, deposit_id)
            self._release_reservation_claim(conn, deposit_id, ST_CANCELLED)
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

    # ------------------------------------------------------------------ migration event handling
    def _migration_item_for_group(self, conn: sqlite3.Connection, row_id: str,
                                  units: list[int]) -> sqlite3.Row | None:
        """The migration item (if any) whose source or target *is* this group.

        Matching is by exact unit range on the correct side, so a late report
        for a group that was reshaped away, or a same-numbered unit on the
        other side, can never drive another item.
        """
        units = list(units)
        item = conn.execute(
            "SELECT * FROM migration_items WHERE source_row_id=? AND source_start=? "
            "AND source_end=? AND stage IN (?,?,?,?)",
            (row_id, units[0], units[-1], MI_SOURCE_OPEN_PENDING, MI_SOURCE_OPEN,
             MI_SOURCE_CLOSED_UNCONFIRMED, MI_SOURCE_REOPEN_PENDING),
        ).fetchone()
        if item:
            return item
        item = conn.execute(
            "SELECT * FROM migration_items WHERE target_row_id=? AND target_start=? "
            "AND target_end=? AND stage IN (?,?,?,?,?)",
            (row_id, units[0], units[-1], MI_TARGET_OPEN_PENDING, MI_TARGET_OPEN,
             MI_TARGET_CLOSED_UNCONFIRMED, MI_TARGET_REOPEN_PENDING,
             MI_TARGET_OPEN_FAILED),
        ).fetchone()
        if item:
            return item
        # The item is physically stored at its target (stage DONE): its deposit
        # now owns that compartment, and any later report is handled by the
        # ordinary deposit flow so a customer pickup works unchanged.
        return None

    def _migration_item_by_side(self, conn: sqlite3.Connection, row_id: str,
                                units: list[int], source: bool) -> sqlite3.Row | None:
        """Any migration item whose exact source (or target) group this is."""
        units = list(units)
        if source:
            return conn.execute(
                "SELECT * FROM migration_items WHERE source_row_id=? AND source_start=? "
                "AND source_end=? ORDER BY created_at DESC",
                (row_id, units[0], units[-1]),
            ).fetchone()
        return conn.execute(
            "SELECT * FROM migration_items WHERE target_row_id=? AND target_start=? "
            "AND target_end=? ORDER BY created_at DESC",
            (row_id, units[0], units[-1]),
        ).fetchone()

    def _migration_item_for_event(self, conn: sqlite3.Connection, event: dict,
                                  deposit_id: str | None) -> sqlite3.Row | None:
        """Decide whether a door report belongs to an in-flight migration item.

        Migration takes precedence over the ordinary deposit flow for its own
        deposit: its source compartment is still owned by the original deposit
        row, yet an OPENED/CLOSED fact there must drive the relocation, not the
        customer states. After the item is stored at its target (DONE) the
        deposit record lives on the target and the normal pickup flow applies.

        Matching requires the item's stage to expect that side, so a report for
        a group that merely coincides with a not-yet-started item's future
        target never hijacks it.
        """
        row_id, units = event["row_id"], list(event["units"])
        item = (self._migration_item_for_group(conn, row_id, units)
                or self._migration_item_by_side(conn, row_id, units,
                                                source=event["event_type"] == EV_CLOSED))
        if item is not None and item["stage"] != MI_DONE:
            return item
        # Not an in-flight migration group: treat it as an ordinary deposit
        # report. The caller then applies the normal (possibly unexpected)
        # state transition with the deposit that owns the compartment.
        return None

    def _apply_migration_opened(self, conn: sqlite3.Connection, item: sqlite3.Row,
                                event: dict) -> str:
        stage = item["stage"]
        row_id = event["row_id"]
        if stage == MI_DONE:
            return "applied: door opened for an item already stored at target"
        if row_id == item["source_row_id"] and stage in (
                MI_SOURCE_OPEN_PENDING, MI_SOURCE_REOPEN_PENDING):
            self._set_item_stage(conn, item["deposit_id"], MI_SOURCE_OPEN)
            return "applied: migration source opened"
        if row_id == item["target_row_id"] and stage in (
                MI_TARGET_OPEN_PENDING, MI_TARGET_REOPEN_PENDING):
            self._set_item_stage(conn, item["deposit_id"], MI_TARGET_OPEN)
            return "applied: migration target opened"
        if row_id == item["source_row_id"] and stage in (
                MI_SOURCE_OPEN, MI_SOURCE_CLOSED_UNCONFIRMED):
            # Repeated/late source open: the item is still guarded by custody.
            return "applied: source reopened; still awaiting takeover"
        if row_id == item["target_row_id"] and stage in (
                MI_TARGET_OPEN, MI_TARGET_CLOSED_UNCONFIRMED):
            return "applied: target reopened; still awaiting placement"
        self._anomaly(conn, "UNEXPECTED_MIGRATION_OPEN",
                      f"OPENED event {event['seq']} for row {row_id} {event['units']} "
                      f"while migration item {item['deposit_id']} is in {stage}",
                      None)
        return f"applied: unexpected migration OPENED in stage {stage}"

    def _apply_migration_closed(self, conn: sqlite3.Connection, item: sqlite3.Row,
                                event: dict) -> str:
        stage = item["stage"]
        row_id = event["row_id"]
        deposit_id = item["deposit_id"]
        if row_id == item["source_row_id"]:
            if stage == MI_SOURCE_OPEN:
                if not item["item_taken"]:
                    # Closed before staff confirmed taking the item: hold the
                    # item, allow a source reopen, never advance.
                    self._set_item_stage(conn, deposit_id, MI_SOURCE_CLOSED_UNCONFIRMED)
                    return "applied: source closed before takeover -> reopen allowed"
                # Item is in staff custody; the source being shut is exactly the
                # precondition for opening the target.
                return "applied: source closed with item in custody"
            if stage == MI_SOURCE_OPEN_PENDING:
                return "applied: source open command still unresolved; no advance"
            if stage in (MI_SOURCE_CLOSED_UNCONFIRMED, MI_SOURCE_REOPEN_PENDING):
                return "applied: source remains closed before takeover"
            if stage in (MI_IN_HAND, MI_TARGET_OPEN, MI_TARGET_CLOSED_UNCONFIRMED,
                         MI_TARGET_REOPEN_PENDING, MI_TARGET_OPEN_PENDING,
                         MI_TARGET_OPEN_FAILED, MI_DONE):
                return "applied: source closed after takeover (item already moved on)"
            self._anomaly(conn, "UNEXPECTED_MIGRATION_CLOSE",
                          f"source CLOSED event {event['seq']} in stage {stage}",
                          deposit_id)
            return f"applied: unexpected source CLOSED in stage {stage}"
        if row_id == item["target_row_id"]:
            if stage == MI_TARGET_OPEN:
                if not item["item_placed"]:
                    self._set_item_stage(conn, deposit_id, MI_TARGET_CLOSED_UNCONFIRMED)
                    return "applied: target closed before placement -> reopen allowed"
                self._complete_migration_item(conn, item)
                return "applied: item stored at target, credential restored"
            if stage == MI_TARGET_OPEN_PENDING:
                return "applied: target open command still unresolved; no advance"
            if stage in (MI_TARGET_CLOSED_UNCONFIRMED, MI_TARGET_REOPEN_PENDING):
                return "applied: target remains closed before placement"
            if stage == MI_DONE:
                return "applied: target door closed for an item already stored"
            self._anomaly(conn, "UNEXPECTED_MIGRATION_CLOSE",
                          f"target CLOSED event {event['seq']} in stage {stage}",
                          deposit_id)
            return f"applied: unexpected target CLOSED in stage {stage}"
        return "applied: migration event for unrelated row"

    def _complete_migration_item(self, conn: sqlite3.Connection, item: sqlite3.Row) -> None:
        deposit_id = item["deposit_id"]
        now = time.time()
        # Move the deposit record to the target so an ordinary pickup opens the
        # right physical compartment; the credential value itself is unchanged.
        conn.execute(
            "UPDATE deposits SET row_id=?, start_unit=?, end_unit=?, state=?, "
            "credential=?, updated_at=? WHERE deposit_id=?",
            (item["target_row_id"], item["target_start"], item["target_end"],
             ST_ACTIVE, item["credential"], now, deposit_id),
        )
        conn.execute(
            "UPDATE compartments SET deposit_id=NULL WHERE row_id=? AND deposit_id=?",
            (item["source_row_id"], deposit_id),
        )
        conn.execute(
            "UPDATE compartments SET deposit_id=? WHERE row_id=? AND start_unit=?",
            (deposit_id, item["target_row_id"], item["target_start"]),
        )
        # Target reservation has served its purpose; the deposit now owns it.
        conn.execute(
            "UPDATE compartments SET reserved_for=NULL WHERE row_id=? AND start_unit=?",
            (item["target_row_id"], item["target_start"]),
        )
        # Source reservation is kept until the whole row is proven empty.
        conn.execute(
            "UPDATE migration_items SET stage=?, target_reserved=0, updated_at=? "
            "WHERE deposit_id=?",
            (MI_DONE, now, deposit_id),
        )
        self._maybe_finalize_migration(conn, item["migration_id"])

    def _maybe_finalize_migration(self, conn: sqlite3.Connection, migration_id: str) -> None:
        mig = conn.execute("SELECT * FROM migrations WHERE migration_id=?",
                           (migration_id,)).fetchone()
        if not mig or mig["state"] != MIG_ACCEPTED:
            return
        conn.commit()
        items = self._migration_items(conn, migration_id)
        if any(i["stage"] != MI_DONE for i in items):
            return
        # Every item is stored on the target side. Emptiness of the source row
        # is validated by finalize_migration (hardware doors + no deposits).
        try:
            self._finalize_with_conn(conn, mig)
        except HTTPException as exc:
            self._anomaly(conn, "MIGRATION_FINALIZE_PENDING",
                          f"migration {migration_id} ready; source not yet proven empty: "
                          f"{exc.detail}", None)

    def retry_finalize_pending(self) -> None:
        """Finish batches whose last item completed before the row was proven empty."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM migrations WHERE state=?", (MIG_ACCEPTED,)
            ).fetchall()
        for mig in rows:
            with self._connect() as conn:
                items = self._migration_items(conn, mig["migration_id"])
                if items and all(i["stage"] == MI_DONE for i in items):
                    try:
                        self._finalize_with_conn(conn, mig)
                    except HTTPException:
                        pass

    def _finalize_with_conn(self, conn: sqlite3.Connection,
                            mig: sqlite3.Row) -> None:
        migration_id = mig["migration_id"]
        items = self._migration_items(conn, migration_id)
        not_done = [i["deposit_id"] for i in items if i["stage"] != MI_DONE]
        if not_done:
            raise HTTPException(
                status_code=409,
                detail=f"items still not stored at target: {not_done}")
        try:
            health = self.hw.row_health(mig["source_row_id"])
        except HardwareError as exc:
            raise HTTPException(status_code=503,
                                detail=f"cannot confirm empty row: {exc}") from exc
        if not health.get("all_doors_closed") or health.get("has_pending_open"):
            raise HTTPException(status_code=409,
                                detail="source row doors are not all confirmed closed")
        self._require_closed_doors(conn, mig["source_row_id"])
        occupied = conn.execute(
            "SELECT deposit_id FROM deposits WHERE row_id=?",
            (mig["source_row_id"],),
        ).fetchone()
        if occupied:
            raise HTTPException(status_code=409,
                                detail="source row still holds deposits")
        now = time.time()
        conn.execute(
            "DELETE FROM compartments WHERE row_id=? AND reserved_for=?",
            (mig["source_row_id"], migration_id),
        )
        conn.execute(
            "UPDATE migrations SET state=?, updated_at=?, completed_at=? "
            "WHERE migration_id=?",
            (MIG_COMPLETED, now, now, migration_id),
        )
        conn.execute(
            "UPDATE rows SET status=?, migration_id=NULL WHERE row_id=?",
            (ROW_MAINTENANCE, mig["source_row_id"]),
        )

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
                refreshed = conn.execute(
                    "SELECT * FROM commands WHERE command_id=?",
                    (command_id,)).fetchone()
                self._handle_hardware_failure(conn, refreshed)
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
                # Even a late result must not stall a migration: if the group is
                # gone, the door facts will never come either.
                self._recover_migration_open(conn, cmd)
                return
            followup_open = self._advance_after_success(conn, cmd)
        if followup_open:
            # Transmit only after the creating transaction is committed, so the
            # command row is visible to the transmit path.
            self._safe_transmit(followup_open)

    def _recover_migration_open(self, conn: sqlite3.Connection, cmd: sqlite3.Row) -> None:
        """Place a migration item whose open command can no longer produce facts."""
        item = conn.execute(
            "SELECT * FROM migration_items WHERE deposit_id=? AND stage IN (?,?,?,?,?)",
            (cmd["deposit_id"], MI_SOURCE_OPEN_PENDING, MI_TARGET_OPEN_PENDING,
             MI_SOURCE_OPEN_FAILED, MI_TARGET_OPEN_FAILED, MI_SOURCE_REOPEN_PENDING),
        ).fetchone()
        if not item:
            return
        if item["stage"] == MI_TARGET_OPEN_PENDING:
            # The target group is gone: the door may be physically open already.
            self._set_item_stage(conn, item["deposit_id"], MI_TARGET_OPEN)
        else:
            self._set_item_stage(conn, item["deposit_id"], MI_SOURCE_OPEN_FAILED)
        self._anomaly(conn, "MIGRATION_GROUP_GONE",
                      f"migration item {item['deposit_id']} open command {cmd['command_id']} "
                      f"targets a group that no longer exists", item["deposit_id"])

    def _handle_migration_failure(self, conn: sqlite3.Connection,
                                  cmd: sqlite3.Row) -> None:
        item = conn.execute(
            "SELECT * FROM migration_items WHERE deposit_id=? AND stage IN (?,?,?,?,?)",
            (cmd["deposit_id"], MI_SOURCE_OPEN_PENDING, MI_TARGET_OPEN_PENDING,
             MI_SOURCE_OPEN_FAILED, MI_TARGET_OPEN_FAILED, MI_SOURCE_REOPEN_PENDING),
        ).fetchone()
        if not item:
            return
        if item["stage"] in (MI_SOURCE_OPEN_PENDING, MI_SOURCE_OPEN_FAILED,
                             MI_SOURCE_REOPEN_PENDING):
            self._set_item_stage(conn, item["deposit_id"], MI_SOURCE_OPEN_FAILED)
        else:
            self._set_item_stage(conn, item["deposit_id"], MI_TARGET_OPEN_FAILED)
        # Unlike deposits, a migration failure is never terminal: the staff may
        # retry the very same open. Space and custody stay exactly as they are.
        self._anomaly(conn, "MIGRATION_OPEN_FAILED",
                      f"migration open {cmd['command_id']} failed: {cmd['error']}; "
                      f"retry via reopen action", item["deposit_id"])

    def _handle_hardware_failure(self, conn: sqlite3.Connection, cmd: sqlite3.Row) -> None:
        deposit_id = cmd["deposit_id"]
        self._anomaly(conn, "COMMAND_FAILED",
                      f"{cmd['kind']} command {cmd['command_id']} failed: {cmd['error']}",
                      deposit_id)
        in_migration = conn.execute(
            "SELECT 1 FROM migration_items WHERE deposit_id=? AND stage<>?",
            (deposit_id, MI_DONE),
        ).fetchone()
        if in_migration:
            self._handle_migration_failure(conn, cmd)
            return
        proxy = conn.execute(
            "SELECT * FROM proxy_items WHERE command_id=? AND state=?",
            (cmd["command_id"], PI_OPEN_PENDING),
        ).fetchone()
        if proxy is not None:
            # A failed proxy open never charges. An active order may retry the
            # item; an ending order lets it go back to ordinary pickup.
            order = self._get_proxy_order(conn, proxy["order_id"])
            new_state = PI_QUEUED if order["state"] == PO_ACTIVE else PI_RELEASED
            conn.execute(
                "UPDATE proxy_items SET state=?, command_id=NULL, last_error=?, "
                "updated_at=? WHERE order_id=? AND deposit_id=?",
                (new_state, cmd["error"], time.time(),
                 proxy["order_id"], proxy["deposit_id"]),
            )
            self._anomaly(conn, "PROXY_OPEN_FAILED",
                          f"proxy open {cmd['command_id']} failed: {cmd['error']}; "
                          f"no fee charged", proxy["deposit_id"])
            return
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
        self._release_reservation_claim(conn, deposit_id, ST_FAILED)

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
                       settlement_base_url: str = "http://127.0.0.1:8002",
                       start_background_worker: bool = True,
                       sync_interval: float = 0.1) -> FastAPI:
    hw = HardwareClient(hardware_base_url)
    settlement = SettlementClient(settlement_base_url)
    service = LockerService(db_path, hw, settlement, sync_interval=sync_interval)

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
        settlement.close()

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

    # ------------------------------------------------------------------ migration API
    @app.post("/migrations", status_code=201)
    def create_migration(body: MigrateRequest):
        status, view = service.migrate_row(body)
        return JSONResponse(status_code=status, content=view)

    @app.get("/migrations")
    def list_migrations():
        return service.list_migrations()

    @app.get("/migrations/{migration_id}")
    def migration_detail(migration_id: str):
        return service.migration_detail(migration_id)

    @app.get("/migrations/{migration_id}/items/{deposit_id}")
    def migration_item_detail(migration_id: str, deposit_id: str):
        return service.migration_item_detail(migration_id, deposit_id)

    @app.post("/migrations/{migration_id}/items/{deposit_id}/start")
    def start_migration_item(migration_id: str, deposit_id: str,
                             body: MigrationActionRequest | None = None):
        return service.start_migration_item(
            migration_id, deposit_id, body or MigrationActionRequest())

    @app.post("/migrations/{migration_id}/items/{deposit_id}/{action}")
    def migration_action(migration_id: str, deposit_id: str, action: str,
                         body: MigrationActionRequest | None = None):
        if action == "start":
            raise HTTPException(status_code=400, detail="use the /start endpoint")
        return service.migration_action(
            migration_id, deposit_id, action, body or MigrationActionRequest())

    @app.post("/migrations/{migration_id}/finalize")
    def finalize_migration(migration_id: str):
        return service.finalize_migration(migration_id)

    @app.get("/credential-status")
    def credential_status(credential: str):
        return service.item_stages_for_credential(credential)

    # ------------------------------------------------------------ group reservations API
    @app.post("/group-reservations", status_code=201)
    def create_group_reservation(body: GroupReservationRequest):
        status, view = service.accept_group_reservation(body)
        return JSONResponse(status_code=status, content=view)

    @app.get("/group-reservations")
    def list_group_reservations():
        return service.list_group_reservations()

    @app.get("/group-reservations/{reservation_id}")
    def group_reservation_detail(reservation_id: str):
        return service.group_reservation_detail(reservation_id)

    @app.get("/group-reservations/{reservation_id}/items/{claim_code}")
    def group_reservation_item(reservation_id: str, claim_code: str):
        return service.group_reservation_item_detail(reservation_id, claim_code)

    @app.post("/group-reservations/{reservation_id}/items/{claim_code}/start")
    def start_group_claim(reservation_id: str, claim_code: str,
                          body: GroupClaimRequest):
        status, view = service.start_group_claim(reservation_id, claim_code, body)
        return JSONResponse(status_code=status, content=view)

    @app.post("/group-reservations/{reservation_id}/cancel")
    def cancel_group_reservation(reservation_id: str):
        return service.cancel_group_reservation(reservation_id)

    # ------------------------------------------------------------ proxy pickup orders API
    @app.post("/proxy-orders", status_code=201)
    def create_proxy_order(body: ProxyOrderRequest):
        status, view = service.create_proxy_order(body)
        return JSONResponse(status_code=status, content=view)

    @app.get("/proxy-orders")
    def list_proxy_orders():
        return service.list_proxy_orders()

    @app.get("/proxy-orders/{order_id}")
    def proxy_order_detail(order_id: str):
        return service.proxy_order_detail(order_id)

    @app.post("/proxy-orders/{order_id}/payments", status_code=201)
    def add_proxy_payment(order_id: str, body: ProxyPaymentRequest):
        status, view = service.add_proxy_payment(order_id, body)
        return JSONResponse(status_code=status, content=view)

    @app.post("/proxy-orders/{order_id}/items/{deposit_id}/start")
    def start_proxy_item(order_id: str, deposit_id: str, body: ProxyItemStartRequest):
        return service.start_proxy_item(order_id, deposit_id, body)

    @app.post("/proxy-orders/{order_id}/items/{deposit_id}/confirm-empty")
    def confirm_proxy_empty(order_id: str, deposit_id: str):
        return service.confirm_proxy_empty(order_id, deposit_id)

    @app.post("/proxy-orders/{order_id}/end")
    def end_proxy_order(order_id: str, body: ProxyEndRequest | None = None):
        return service.end_proxy_order(order_id, body)

    @app.post("/admin/sync")
    def force_sync():
        service.sync_once()
        return {"status": "synced"}

    return app
