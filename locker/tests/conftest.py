"""Pytest fixtures: three real uvicorn HTTP servers in daemon threads.

The cabinet simulator, the mock settlement service and the management backend
each own an isolated SQLite file. A 'restart' recreates the ASGI app against
the same files, which is exactly the durable-recovery scenario the
requirements demand.
"""
from __future__ import annotations

import pathlib
import socket
import sys
import threading
import time

import httpx
import pytest
import uvicorn

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from locker.backend import create_backend_app  # noqa: E402
from locker.machine import create_machine_app  # noqa: E402
from locker.settlement import create_settlement_app  # noqa: E402


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class ServerHandle:
    def __init__(self, name: str, app_factory, db_path: str, **factory_kwargs):
        self.name = name
        self.app_factory = app_factory
        self.db_path = db_path
        self.factory_kwargs = factory_kwargs
        self.port = _free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.server: uvicorn.Server | None = None
        self.thread: threading.Thread | None = None

    def start(self) -> None:
        app = self.app_factory(self.db_path, **self.factory_kwargs)
        config = uvicorn.Config(app, host="127.0.0.1", port=self.port,
                                log_level="error", lifespan="on")
        self.server = uvicorn.Server(config)
        self.server.should_exit = False
        self.thread = threading.Thread(target=self.server.run,
                                       name=f"uvicorn-{self.name}", daemon=True)
        self.thread.start()
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                if httpx.get(f"{self.base_url}/healthz", timeout=1).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.05)
        raise RuntimeError(f"server {self.name} did not start")

    def stop(self) -> None:
        if self.server:
            self.server.should_exit = True
            self.thread.join(timeout=10)

    def restart(self) -> None:
        """Simulate process restart: same durable DB file, fresh application state."""
        self.stop()
        self.start()


@pytest.fixture()
def stack(tmp_path):
    machine_db = str(tmp_path / "machine.db")
    backend_db = str(tmp_path / "backend.db")
    settlement_db = str(tmp_path / "settlement.db")
    machine = ServerHandle("machine", create_machine_app, machine_db,
                           start_background_worker=True)
    settlement = ServerHandle("settlement", create_settlement_app, settlement_db,
                              start_background_worker=True)
    machine.start()
    settlement.start()
    backend = ServerHandle("backend", create_backend_app, backend_db,
                           start_background_worker=False,
                           hardware_base_url=machine.base_url,
                           settlement_base_url=settlement.base_url)
    backend.start()
    try:
        yield machine, backend, settlement
    finally:
        backend.stop()
        machine.stop()
        settlement.stop()


@pytest.fixture()
def api(stack):
    machine, backend, settlement = stack

    class Api:
        machine_url = machine.base_url
        backend_url = backend.base_url
        settlement_url = settlement.base_url

        @staticmethod
        def init_row(row_id: str = "A", unit_count: int = 6):
            resp = httpx.post(f"{backend.base_url}/admin/rows",
                              json={"row_id": row_id, "unit_count": unit_count},
                              timeout=10)
            assert resp.status_code == 200, resp.text
            return resp.json()

        @staticmethod
        def sync():
            resp = httpx.post(f"{backend.base_url}/admin/sync", timeout=10)
            assert resp.status_code == 200, resp.text
            return resp.json()

        @staticmethod
        def deposit(size: int, row_id: str = "A", wait: float = 0.0, sim=None):
            payload = {"row_id": row_id, "size": size,
                       "wait_seconds": wait}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(f"{backend.base_url}/deposits", json=payload, timeout=15)

        @staticmethod
        def full_deposit(size: int, row_id: str = "A", sim=None):
            """Drive the whole intake handshake and return the ACTIVE deposit view."""
            sim = dict(sim or {})
            sim.setdefault("auto_close", False)  # deterministic hand-controlled door
            resp = Api.deposit(size, row_id=row_id, wait=3, sim=sim)
            assert resp.status_code in (200, 201), resp.text
            dep = resp.json()
            # The simulator keeps the door open (auto_close disabled): the backend
            # must still be waiting for the staff placement handshake.
            assert dep["state"] == "OPEN", dep
            assert Api.place(dep["deposit_id"]).status_code == 200
            units = dep["units"]
            assert httpx.post(f"{machine.base_url}/admin/doors/close",
                              json={"row_id": row_id, "units": units},
                              timeout=10).status_code == 200
            Api.sync()
            dep = Api.deposit_get(dep["deposit_id"]).json()
            assert dep["state"] == "ACTIVE", dep
            assert dep["credential"]
            return dep

        @staticmethod
        def full_pickup(credential: str):
            """Drive the whole retrieval handshake through COMPLETED."""
            view = Api.pickup_wait(credential, sim={"auto_close": False})
            assert view["state"] == "PICKUP_OPEN", view
            assert Api.empty(credential).status_code == 200
            units = view["units"]
            assert httpx.post(f"{machine.base_url}/admin/doors/close",
                              json={"row_id": view["row_id"], "units": units},
                              timeout=10).status_code == 200
            Api.sync()
            final = Api.deposit_get(view["deposit_id"]).json()
            assert final["state"] == "COMPLETED", final
            return final

        @staticmethod
        def place(deposit_id: str):
            return httpx.post(f"{backend.base_url}/deposits/{deposit_id}/place",
                              timeout=10)

        @staticmethod
        def cancel(deposit_id: str):
            return httpx.post(f"{backend.base_url}/deposits/{deposit_id}/cancel",
                              timeout=10)

        @staticmethod
        def deposit_get(deposit_id: str):
            return httpx.get(f"{backend.base_url}/deposits/{deposit_id}", timeout=10)

        @staticmethod
        def pickup(credential: str, sim=None):
            payload = {"credential": credential}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(f"{backend.base_url}/pickups", json=payload, timeout=10)

        @staticmethod
        def pickup_wait(credential: str, sim=None, timeout: float = 5.0):
            """Pickup that tolerates 202 PENDING and syncs until the door opens."""
            resp = Api.pickup(credential, sim=sim)
            assert resp.status_code in (200, 202), resp.text
            view = resp.json()
            deadline = time.time() + timeout
            while view["state"] == "PICKUP_PENDING" and time.time() < deadline:
                Api.sync()
                view = httpx.get(
                    f"{backend.base_url}/deposits/{view['deposit_id']}", timeout=10
                ).json()
            return view

        @staticmethod
        def empty(credential: str):
            return httpx.post(f"{backend.base_url}/pickups/empty",
                              json={"credential": credential}, timeout=10)

        @staticmethod
        def layout(which: str = "backend"):
            base = backend.base_url if which == "backend" else machine.base_url
            return httpx.get(f"{base}/layout", timeout=10).json()

        @staticmethod
        def exceptions():
            return httpx.get(f"{backend.base_url}/exceptions", timeout=10).json()

        @staticmethod
        def machine_requests():
            return httpx.get(f"{machine.base_url}/requests", timeout=10).json()

        @staticmethod
        def machine_execute(request_id: str):
            return httpx.post(
                f"{machine.base_url}/admin/requests/{request_id}/execute", timeout=10)

        @staticmethod
        def machine_close(row_id: str, units: list[int], leave_open: bool = False):
            return httpx.post(f"{machine.base_url}/admin/doors/close",
                              json={"row_id": row_id, "units": units,
                                    "leave_open": leave_open}, timeout=10)

        @staticmethod
        def machine_inject(row_id: str, units: list[int], event_type: str):
            return httpx.post(f"{machine.base_url}/admin/events",
                              json={"row_id": row_id, "units": units,
                                    "event_type": event_type}, timeout=10)

        @staticmethod
        def machine_raw_event(row_id: str, units: list[int], event_type: str,
                              seq: int | None = None):
            payload = {"row_id": row_id, "units": units,
                       "event_type": event_type}
            if seq is not None:
                payload["seq"] = seq
            return httpx.post(f"{machine.base_url}/admin/events/raw",
                              json=payload, timeout=10)

        @staticmethod
        def machine_events(after_seq: int = 0):
            return httpx.get(f"{machine.base_url}/events",
                             params={"after_seq": after_seq}, timeout=10).json()

        # ---------------------------------------------------------- migration
        @staticmethod
        def migrate(source: str, targets: list[str], sim=None):
            payload = {"source_row_id": source, "target_row_ids": targets}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(f"{backend.base_url}/migrations", json=payload, timeout=15)

        @staticmethod
        def migration_get(migration_id: str):
            return httpx.get(f"{backend.base_url}/migrations/{migration_id}", timeout=10)

        @staticmethod
        def migration_item(migration_id: str, deposit_id: str) -> dict:
            view = Api.migration_get(migration_id).json()
            return next(i for i in view["items"] if i["deposit_id"] == deposit_id)

        @staticmethod
        def migration_action(migration_id: str, deposit_id: str, action: str,
                             sim=None):
            payload = {}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(
                f"{backend.base_url}/migrations/{migration_id}/items/{deposit_id}/{action}",
                json=payload, timeout=15)

        @staticmethod
        def migration_start(migration_id: str, deposit_id: str, sim=None):
            payload = {}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(
                f"{backend.base_url}/migrations/{migration_id}/items/{deposit_id}/start",
                json=payload, timeout=15)

        @staticmethod
        def migration_finalize(migration_id: str):
            return httpx.post(f"{backend.base_url}/migrations/{migration_id}/finalize",
                              timeout=10)

        @staticmethod
        def wait_migration_item(migration_id: str, deposit_id: str, stages,
                                timeout: float = 5.0) -> dict:
            if isinstance(stages, str):
                stages = {stages}
            deadline = time.time() + timeout
            item = None
            while time.time() < deadline:
                Api.sync()
                item = Api.migration_item(migration_id, deposit_id)
                if item["stage"] in stages:
                    return item
                time.sleep(0.05)
            raise AssertionError(f"item stuck in {item['stage'] if item else None}")

        @staticmethod
        def credential_status(credential: str):
            return httpx.get(f"{backend.base_url}/credential-status",
                             params={"credential": credential}, timeout=10)

        @staticmethod
        def reserve_target(row_id: str, size: int):
            """Leave one empty compartment of `size` in `row_id` via a throwaway deposit."""
            temp = Api.full_deposit(size, row_id=row_id)
            Api.full_pickup(temp["credential"])
            return temp["units"]

        # ---------------------------------------------------------- group reservations
        @staticmethod
        def group_reservation(rows: list[str], items: list[tuple[str, int]],
                              deadline: float = 600.0, sim=None):
            payload = {"row_ids": rows,
                       "items": [{"item_ref": ref, "size": size}
                                 for ref, size in items],
                       "deadline_seconds": deadline}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(f"{backend.base_url}/group-reservations",
                              json=payload, timeout=15)

        @staticmethod
        def group_get(reservation_id: str):
            return httpx.get(
                f"{backend.base_url}/group-reservations/{reservation_id}", timeout=10)

        @staticmethod
        def group_item(reservation_id: str, claim_code: str):
            return httpx.get(
                f"{backend.base_url}/group-reservations/{reservation_id}"
                f"/items/{claim_code}", timeout=10)

        @staticmethod
        def group_start(reservation_id: str, claim_code: str,
                        request_id: str, sim=None):
            payload = {"request_id": request_id}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(
                f"{backend.base_url}/group-reservations/{reservation_id}"
                f"/items/{claim_code}/start", json=payload, timeout=15)

        @staticmethod
        def group_cancel(reservation_id: str):
            return httpx.post(
                f"{backend.base_url}/group-reservations/{reservation_id}/cancel",
                timeout=10)

        # ---------------------------------------------------------- proxy pickup orders
        @staticmethod
        def proxy_create(request_id: str, credentials: list[str],
                         prepaid: int, sim=None):
            payload = {"request_id": request_id, "credentials": credentials,
                       "prepaid_amount": prepaid}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(f"{backend.base_url}/proxy-orders",
                              json=payload, timeout=15)

        @staticmethod
        def proxy_get(order_id: str):
            return httpx.get(f"{backend.base_url}/proxy-orders/{order_id}",
                             timeout=10)

        @staticmethod
        def proxy_list():
            return httpx.get(f"{backend.base_url}/proxy-orders", timeout=10)

        @staticmethod
        def proxy_topup(order_id: str, request_id: str, amount: int, sim=None):
            payload = {"request_id": request_id, "amount": amount}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(
                f"{backend.base_url}/proxy-orders/{order_id}/payments",
                json=payload, timeout=15)

        @staticmethod
        def proxy_start(order_id: str, deposit_id: str, request_id: str,
                        sim=None):
            payload = {"request_id": request_id}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(
                f"{backend.base_url}/proxy-orders/{order_id}"
                f"/items/{deposit_id}/start", json=payload, timeout=15)

        @staticmethod
        def proxy_confirm_empty(order_id: str, deposit_id: str):
            return httpx.post(
                f"{backend.base_url}/proxy-orders/{order_id}"
                f"/items/{deposit_id}/confirm-empty", timeout=10)

        @staticmethod
        def proxy_end(order_id: str, sim=None):
            payload = {}
            if sim is not None:
                payload["sim"] = sim
            return httpx.post(f"{backend.base_url}/proxy-orders/{order_id}/end",
                              json=payload, timeout=15)

        @staticmethod
        def proxy_item(order: dict, deposit_id: str) -> dict:
            return next(i for i in order["items"]
                        if i["deposit_id"] == deposit_id)

        @staticmethod
        def wait_proxy_item(order_id: str, deposit_id: str, states,
                            timeout: float = 5.0) -> dict:
            if isinstance(states, str):
                states = {states}
            deadline = time.time() + timeout
            item = None
            while time.time() < deadline:
                Api.sync()
                order = Api.proxy_get(order_id).json()
                item = Api.proxy_item(order, deposit_id)
                if item["state"] in states:
                    return item
                time.sleep(0.05)
            raise AssertionError(f"proxy item stuck in "
                                 f"{item['state'] if item else None}")

        @staticmethod
        def wait_order_state(order_id: str, state: str,
                             timeout: float = 5.0) -> dict:
            deadline = time.time() + timeout
            order = None
            while time.time() < deadline:
                Api.sync()
                order = Api.proxy_get(order_id).json()
                if order["state"] == state:
                    return order
                time.sleep(0.05)
            raise AssertionError(f"order stuck in "
                                 f"{order['state'] if order else None}")

        @staticmethod
        def wait_order_money(order_id: str, timeout: float = 5.0, **expected):
            """Sync until the named money fields of the order match."""
            deadline = time.time() + timeout
            order = None
            while time.time() < deadline:
                Api.sync()
                order = Api.proxy_get(order_id).json()
                if all(order[key] == value for key, value in expected.items()):
                    return order
                time.sleep(0.05)
            raise AssertionError(
                f"money not reached: want {expected}, got "
                f"{ {k: order[k] for k in expected} if order else None}")

        # ---------------------------------------------------------- settlement
        @staticmethod
        def settlement_account(order_id: str):
            return httpx.get(
                f"{settlement.base_url}/accounts/{order_id}", timeout=10).json()

        @staticmethod
        def settlement_transfers(order_id: str | None = None):
            params = {} if order_id is None else {"order_id": order_id}
            return httpx.get(f"{settlement.base_url}/transfers",
                             params=params, timeout=10).json()

        @staticmethod
        def settlement_execute(request_id: str):
            return httpx.post(
                f"{settlement.base_url}/admin/transfers/{request_id}/execute",
                timeout=10)

    api_obj = Api()
    api_obj.machine_handle = machine
    api_obj.backend_handle = backend
    api_obj.settlement_handle = settlement
    return api_obj
