"""HTTP client used by the management service to reach the cabinet simulator.

A 503 on command submission models 'executed but response lost': the command is
NOT retried blindly; callers reconcile through GET /requests/{id}. All hardware
state is obtained through durable requests and the monotonic event stream.
"""
from __future__ import annotations

import httpx

from .schemas import EventAck


class HardwareError(RuntimeError):
    pass


class HardwareClient:
    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout)

    def close(self) -> None:
        self._client.close()

    def initialize_row(self, row_id: str, unit_count: int) -> dict:
        resp = self._client.post("/admin/rows",
                                 json={"row_id": row_id, "unit_count": unit_count})
        if resp.status_code not in (200, 409):
            raise HardwareError(f"initialize_row failed: {resp.status_code} {resp.text}")
        return resp.json()

    def layout(self) -> dict:
        resp = self._client.get("/layout")
        resp.raise_for_status()
        return resp.json()

    def row_health(self, row_id: str) -> dict:
        """Physical door / pending-command facts for one row (read-only)."""
        try:
            resp = self._client.get(f"/rows/{row_id}/health")
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise HardwareError(f"row_health transport error: {exc}") from exc
        return resp.json()

    def submit_open(self, request_id: str, row_id: str, units: list[int],
                    sim: dict | None = None) -> dict:
        return self._submit({
            "request_id": request_id, "kind": "open",
            "row_id": row_id, "units": units, "sim": sim,
        })

    def submit_reshape(self, request_id: str, row_id: str,
                       partition: list[list[int]], sim: dict | None = None) -> dict:
        return self._submit({
            "request_id": request_id, "kind": "reshape",
            "row_id": row_id, "partition": partition, "sim": sim,
        })

    def _submit(self, payload: dict) -> dict:
        try:
            resp = self._client.post("/requests", json=payload)
        except httpx.HTTPError as exc:
            raise HardwareError(f"request transport error: {exc}") from exc
        if resp.status_code == 503:
            # Executed-but-response-lost: fall through to the durable query.
            return self.get_request(payload["request_id"])
        if resp.status_code >= 400:
            raise HardwareError(f"submit failed: {resp.status_code} {resp.text}")
        return resp.json()

    def get_request(self, request_id: str) -> dict:
        try:
            resp = self._client.get(f"/requests/{request_id}")
        except httpx.HTTPError as exc:
            raise HardwareError(f"get_request transport error: {exc}") from exc
        if resp.status_code == 404:
            raise HardwareError(f"unknown hardware request {request_id}")
        resp.raise_for_status()
        return resp.json()

    def pull_events(self, after_seq: int, limit: int = 100) -> list[dict]:
        try:
            resp = self._client.get("/events",
                                    params={"after_seq": after_seq, "limit": limit})
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise HardwareError(f"pull_events transport error: {exc}") from exc
        return resp.json()["events"]

    def ack_events(self, up_to_seq: int) -> dict:
        try:
            resp = self._client.post("/events/ack",
                                     json=EventAck(up_to_seq=up_to_seq).model_dump())
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise HardwareError(f"ack_events transport error: {exc}") from exc
        return resp.json()
