"""HTTP client used by the management service to reach the settlement service.

A 503 on transfer submission models 'funds moved but response lost': the
transfer is NOT retried blindly; the caller reconciles through
GET /transfers/{id}. All settlement truth is obtained through durable,
idempotent transfers addressed by client-generated request IDs.
"""
from __future__ import annotations

import httpx


class SettlementError(RuntimeError):
    pass


class SettlementClient:
    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout)

    def close(self) -> None:
        self._client.close()

    def submit_transfer(self, request_id: str, kind: str, order_id: str,
                        amount: int, sim: dict | None = None) -> dict:
        payload = {
            "request_id": request_id,
            "kind": kind,
            "order_id": order_id,
            "amount": amount,
            "sim": sim,
        }
        try:
            resp = self._client.post("/transfers", json=payload)
        except httpx.HTTPError as exc:
            raise SettlementError(f"transfer transport error: {exc}") from exc
        if resp.status_code == 503:
            # Moved-but-response-lost: fall through to the durable query.
            return self.get_transfer(request_id)
        if resp.status_code >= 400:
            raise SettlementError(f"submit failed: {resp.status_code} {resp.text}")
        return resp.json()

    def get_transfer(self, request_id: str) -> dict:
        try:
            resp = self._client.get(f"/transfers/{request_id}")
        except httpx.HTTPError as exc:
            raise SettlementError(f"get_transfer transport error: {exc}") from exc
        if resp.status_code == 404:
            raise SettlementError(f"unknown settlement transfer {request_id}")
        resp.raise_for_status()
        return resp.json()

    def account(self, order_id: str) -> dict:
        try:
            resp = self._client.get(f"/accounts/{order_id}")
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise SettlementError(f"account transport error: {exc}") from exc
        return resp.json()
