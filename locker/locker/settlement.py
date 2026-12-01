"""Standalone, independently persisted mock settlement service.

Owns its own SQLite database and HTTP port, exactly like the cabinet
simulator. The management backend talks to it exclusively over HTTP. Every
money movement is a durable transfer addressed by a client-generated unique
request ID, so retries are idempotent; a separate ledger table records the
confirmed movements.

Fault injection (SimDirective):
  * delay_seconds / hold - the transfer stays PENDING (funds "in flight");
  * lose_response        - the transfer is executed at submission (the funds
                           really move) but the HTTP answer is 503, modelling
                           a lost response; the caller recovers via GET;
  * fail                 - the transfer is permanently refused.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .schemas import (
    STL_EXECUTED,
    STL_FAILED,
    STL_PENDING,
    TR_PAYMENT,
    TR_REFUND,
    SettlementTransferRequest,
)

TRANSFER_KINDS = (TR_PAYMENT, TR_REFUND)


def _now() -> float:
    return time.time()


class SettlementService:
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
                CREATE TABLE IF NOT EXISTS transfers (
                    request_id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    sim TEXT NOT NULL,
                    status TEXT NOT NULL,
                    error TEXT,
                    run_after REAL NOT NULL,
                    created_at REAL NOT NULL,
                    executed_at REAL
                );
                CREATE INDEX IF NOT EXISTS idx_transfers_order
                    ON transfers(order_id);
                CREATE TABLE IF NOT EXISTS ledger (
                    entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    created_at REAL NOT NULL
                );
                """
            )

    def start_worker(self) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._stop.clear()
        self._worker = threading.Thread(target=self._run_worker,
                                        name="settlement-worker", daemon=True)
        self._worker.start()

    def stop_worker(self) -> None:
        self._stop.set()
        if self._worker:
            self._worker.join(timeout=2)

    def _run_worker(self) -> None:
        while not self._stop.wait(self.poll_interval):
            try:
                self.process_due_transfers()
            except Exception:  # pragma: no cover - worker must never die
                import logging

                logging.getLogger("locker.settlement").exception(
                    "settlement worker error")

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _loads(value: str | None):
        return json.loads(value) if value is not None else None

    def _transfer_view(self, tr: sqlite3.Row) -> dict:
        return {
            "request_id": tr["request_id"],
            "kind": tr["kind"],
            "order_id": tr["order_id"],
            "amount": tr["amount"],
            "status": tr["status"],
            "error": tr["error"],
            "created_at": tr["created_at"],
            "executed_at": tr["executed_at"],
        }

    # ------------------------------------------------------------------ intake
    def submit_transfer(self, body: SettlementTransferRequest) -> tuple[dict, bool]:
        """Returns (transfer view, response_lost). Re-posting the same ID is idempotent.

        With `lose_response` the transfer is executed immediately and the
        caller is told the response was lost: the money has moved, only the
        answer is missing. Re-posting then also reports the loss, so the
        caller must reconcile through GET /transfers/{id}.
        """
        if body.kind not in TRANSFER_KINDS:
            raise HTTPException(status_code=400, detail="unsupported transfer kind")
        sim = body.sim.model_dump() if body.sim else {}
        with self.lock, self._connect() as conn:
            existing = conn.execute(
                "SELECT * FROM transfers WHERE request_id=?", (body.request_id,)
            ).fetchone()
            if existing:
                if (existing["kind"] != body.kind
                        or existing["order_id"] != body.order_id
                        or existing["amount"] != body.amount):
                    raise HTTPException(
                        status_code=409,
                        detail="request_id was already used for a different transfer")
                lost = (existing["status"] == STL_EXECUTED
                        and bool(self._loads(existing["sim"]).get("lose_response")))
                return self._transfer_view(existing), lost
            run_after = _now() + float(sim.get("delay_seconds") or 0.0)
            conn.execute(
                "INSERT INTO transfers(request_id, kind, order_id, amount, sim, "
                "status, run_after, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (body.request_id, body.kind, body.order_id, body.amount,
                 json.dumps(sim), STL_PENDING, run_after, _now()),
            )
            tr = conn.execute("SELECT * FROM transfers WHERE request_id=?",
                              (body.request_id,)).fetchone()
            if sim.get("lose_response"):
                # Funds move at once; only the response is lost.
                self._execute(conn, tr, {**sim, "lose_response": False})
                tr = conn.execute("SELECT * FROM transfers WHERE request_id=?",
                                  (body.request_id,)).fetchone()
                return self._transfer_view(tr), True
            return self._transfer_view(tr), False

    def get_transfer(self, request_id: str) -> dict:
        with self.lock, self._connect() as conn:
            tr = conn.execute("SELECT * FROM transfers WHERE request_id=?",
                              (request_id,)).fetchone()
            if not tr:
                raise HTTPException(status_code=404, detail="unknown request_id")
            return self._transfer_view(tr)

    def list_transfers(self, order_id: str | None = None) -> list[dict]:
        with self.lock, self._connect() as conn:
            if order_id is None:
                rows = conn.execute(
                    "SELECT * FROM transfers ORDER BY created_at").fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM transfers WHERE order_id=? ORDER BY created_at",
                    (order_id,)).fetchall()
            return [self._transfer_view(r) for r in rows]

    def account(self, order_id: str) -> dict:
        """Confirmed money movements for one order (the durable ledger truth)."""
        with self.lock, self._connect() as conn:
            entries = conn.execute(
                "SELECT * FROM ledger WHERE order_id=? ORDER BY entry_id",
                (order_id,)).fetchall()
            received = sum(e["amount"] for e in entries if e["kind"] == TR_PAYMENT)
            refunded = sum(e["amount"] for e in entries if e["kind"] == TR_REFUND)
            pending = [self._transfer_view(r) for r in conn.execute(
                "SELECT * FROM transfers WHERE order_id=? AND status=? "
                "ORDER BY created_at", (order_id, STL_PENDING)).fetchall()]
            return {
                "order_id": order_id,
                "received": received,
                "refunded": refunded,
                "ledger": [dict(e) for e in entries],
                "pending_transfers": pending,
            }

    # ------------------------------------------------------------------ execution
    def process_due_transfers(self) -> int:
        """Execute every PENDING transfer whose delay has elapsed. Held ones wait."""
        executed = 0
        with self.lock, self._connect() as conn:
            due = conn.execute(
                "SELECT * FROM transfers WHERE status=? AND run_after<=? "
                "ORDER BY rowid", (STL_PENDING, _now()),
            ).fetchall()
            for tr in due:
                sim = self._loads(tr["sim"])
                if sim.get("hold"):
                    continue
                self._execute(conn, tr, sim)
                conn.commit()
                executed += 1
        return executed

    def execute_now(self, request_id: str) -> dict:
        with self.lock, self._connect() as conn:
            tr = conn.execute("SELECT * FROM transfers WHERE request_id=?",
                              (request_id,)).fetchone()
            if not tr:
                raise HTTPException(status_code=404, detail="unknown request_id")
            if tr["status"] != STL_PENDING:
                return self._transfer_view(tr)
            self._execute(conn, tr, self._loads(tr["sim"]))
            return self._transfer_view(conn.execute(
                "SELECT * FROM transfers WHERE request_id=?",
                (request_id,)).fetchone())

    def _execute(self, conn: sqlite3.Connection, tr: sqlite3.Row, sim: dict) -> None:
        if sim.get("fail"):
            conn.execute(
                "UPDATE transfers SET status=?, error=?, executed_at=? "
                "WHERE request_id=?",
                (STL_FAILED, "injected settlement failure", _now(), tr["request_id"]),
            )
            return
        conn.execute(
            "UPDATE transfers SET status=?, executed_at=? WHERE request_id=?",
            (STL_EXECUTED, _now(), tr["request_id"]),
        )
        # The durable ledger entry is written in the same transaction as the
        # status change: a crash can never lose a confirmed money movement.
        conn.execute(
            "INSERT INTO ledger(request_id, order_id, kind, amount, created_at) "
            "VALUES (?,?,?,?,?)",
            (tr["request_id"], tr["order_id"], tr["kind"], tr["amount"], _now()),
        )


def create_settlement_app(db_path: str,
                          start_background_worker: bool = True) -> FastAPI:
    service = SettlementService(db_path)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_background_worker:
            service.start_worker()
        yield
        service.stop_worker()

    app = FastAPI(title="Mock Settlement Service", lifespan=lifespan)
    app.state.service = service

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    @app.post("/transfers")
    def submit(body: SettlementTransferRequest):
        view, response_lost = service.submit_transfer(body)
        if response_lost:
            # The funds really moved; only this HTTP answer is missing.
            raise HTTPException(
                status_code=503,
                detail="response lost; query GET /transfers/{id} for the result")
        return view

    @app.get("/transfers")
    def list_transfers(order_id: str | None = None):
        return service.list_transfers(order_id)

    @app.get("/transfers/{request_id}")
    def get_transfer(request_id: str):
        return service.get_transfer(request_id)

    @app.get("/accounts/{order_id}")
    def account(order_id: str):
        return service.account(order_id)

    @app.post("/admin/transfers/{request_id}/execute")
    def execute_now(request_id: str):
        return service.execute_now(request_id)

    @app.post("/admin/process")
    def process_due():
        return {"executed": service.process_due_transfers()}

    return app
