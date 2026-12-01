"""End-to-end demo: two overlapping group reservations, restart mid-claim.

    python -m locker.demo_group_reservation            # http://127.0.0.1:8000/8001
    python -m locker.demo_group_reservation --restart-backend 'pkill -f run_backend'

The demo only speaks HTTP. It shows:
  * two reservations whose named rows overlap are both accepted only while
    every piece can still fit;
  * acceptance returns ids + claim codes and issues no hardware command;
  * staff start one item from each reservation, they consume distinct exact
    size compartments;
  * a third reservation that would over-commit is refused untouched;
  * after an optional real backend restart, re-sending the same claim request
    id returns the original deposit record (no second open command);
  * the ordinary placement/close handshake then issues a pickup credential.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time
import uuid

import httpx

HAND = {"auto_close": False}


class Demo:
    def __init__(self, backend: str, machine: str):
        self.backend = backend.rstrip("/")
        self.machine = machine.rstrip("/")
        self.client = httpx.Client(timeout=20)

    def post(self, path: str, body=None, base=None) -> dict:
        resp = self.client.post(f"{base or self.backend}{path}", json=body or {})
        resp.raise_for_status()
        return resp.json()

    def sync(self) -> None:
        self.post("/admin/sync")

    def close_door(self, row_id: str, units: list[int]) -> None:
        self.post("/admin/doors/close", {"row_id": row_id, "units": units},
                  base=self.machine)
        self.sync()

    def layout(self, row_id: str) -> list[dict]:
        return self.client.get(f"{self.backend}/layout").json()[row_id]["compartments"]

    def full_deposit(self, row_id: str, size: int) -> dict:
        view = self.post("/deposits", {"row_id": row_id, "size": size,
                                       "wait_seconds": 5, "sim": HAND})
        self.post(f"/deposits/{view['deposit_id']}/place")
        self.close_door(row_id, view["units"])
        view = self.client.get(
            f"{self.backend}/deposits/{view['deposit_id']}").json()
        assert view["state"] == "ACTIVE", view
        return view

    def full_pickup(self, credential: str) -> None:
        view = self.post("/pickups", {"credential": credential, "sim": HAND})
        deadline = time.time() + 10
        while view["state"] == "PICKUP_PENDING" and time.time() < deadline:
            self.sync()
            view = self.client.get(
                f"{self.backend}/deposits/{view['deposit_id']}").json()
        assert view["state"] == "PICKUP_OPEN", view
        self.post("/pickups/empty", {"credential": credential})
        self.close_door(view["row_id"], view["units"])

    def ready_size2(self, row_id: str, count: int) -> list[list[int]]:
        fillers = [self.full_deposit(row_id, 1) for _ in range(2)]
        targets = [self.full_deposit(row_id, 2) for _ in range(count)]
        for target in targets:
            self.full_pickup(target["credential"])
        for filler in fillers:
            self.full_pickup(filler["credential"])
        return [t["units"] for t in targets]

    def reserve(self, rows, items) -> httpx.Response:
        return self.client.post(f"{self.backend}/group-reservations", json={
            "row_ids": rows,
            "items": [{"item_ref": ref, "size": size} for ref, size in items],
            "deadline_seconds": 600,
        })

    def claim(self, reservation, item_index, request_id) -> httpx.Response:
        item = reservation["items"][item_index]
        return self.client.post(
            f"{self.backend}/group-reservations/{reservation['reservation_id']}"
            f"/items/{item['claim_code']}/start",
            json={"request_id": request_id, "sim": HAND})

    def finish(self, deposit: dict) -> dict:
        deadline = time.time() + 10
        view = deposit
        while view["state"] != "OPEN" and time.time() < deadline:
            self.sync()
            view = self.client.get(
                f"{self.backend}/deposits/{deposit['deposit_id']}").json()
        assert view["state"] == "OPEN", view
        self.post(f"/deposits/{deposit['deposit_id']}/place")
        self.close_door(view["row_id"], view["units"])
        done = self.client.get(
            f"{self.backend}/deposits/{deposit['deposit_id']}").json()
        assert done["state"] == "ACTIVE" and done["credential"], done
        return done

    def run(self, restart_command: str | None) -> None:
        print("== setup ==")
        for row_id, units in (("GRP-A", 8), ("GRP-B", 8)):
            resp = self.client.post(f"{self.backend}/admin/rows",
                                    json={"row_id": row_id, "unit_count": units})
            if resp.status_code not in (200, 409):
                resp.raise_for_status()
        a_shapes = self.ready_size2("GRP-A", 2)
        b_shapes = self.ready_size2("GRP-B", 1)
        print(f"ready size-2 compartments: GRP-A {a_shapes}, GRP-B {b_shapes}")

        print("\n== two overlapping reservations ==")
        commands_before = len(self.client.get(f"{self.machine}/requests").json())
        first = self.reserve(["GRP-A", "GRP-B"], [("a1", 2), ("a2", 2)])
        assert first.status_code == 201, first.text
        second = self.reserve(["GRP-A"], [("b1", 2)])
        assert second.status_code == 201, second.text
        r1, r2 = first.json(), second.json()
        print(f"  accepted {r1['reservation_id'][:8]} ({r1['items_total']} items) "
              f"and {r2['reservation_id'][:8]}")
        commands_after = len(self.client.get(f"{self.machine}/requests").json())
        print("  hardware commands issued by acceptance:", commands_after - commands_before,
              "(0 expected)")
        over = self.reserve(["GRP-A"], [("c1", 2)])
        print("  a third size-2 promise (would over-commit):", over.status_code,
              "(409 expected)")

        print("\n== staff start one piece of each reservation ==")
        req1, req2 = uuid.uuid4().hex, uuid.uuid4().hex
        s1 = self.claim(r1, 0, req1)
        s2 = self.claim(r2, 0, req2)
        assert s1.status_code == 201 and s2.status_code == 201, (s1.text, s2.text)
        d1, d2 = s1.json(), s2.json()
        print(f"  piece 1 -> {d1['row_id']} {d1['units']}; "
              f"piece 2 -> {d2['row_id']} {d2['units']} (distinct)")
        assert d1["units"] != d2["units"]

        print("\n== backend restart, then claim re-sent with its request id ==")
        if restart_command:
            print(f"  restarting backend: {restart_command}")
            subprocess.run(restart_command, shell=True, check=False)
            deadline = time.time() + 30
            while time.time() < deadline:
                try:
                    if self.client.get(f"{self.backend}/healthz").status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.3)
        else:
            # Logical restart in-process is not possible over HTTP; this demo
            # relies on --restart-backend for the real thing.
            print("  (no restart command: skipping the real restart step)")
        replay = self.claim(r1, 0, req1)
        print("  replay status:", replay.status_code, "(200 + same deposit expected)")
        assert replay.status_code == 200, replay.text
        assert replay.json()["deposit_id"] == d1["deposit_id"]
        opens = [x for x in self.client.get(f"{self.machine}/requests").json()
                 if x["kind"] == "open"]
        print("  open commands so far:", len(opens))

        print("\n== finish both pieces normally ==")
        done1 = self.finish(d1)
        done2 = self.finish(d2)
        for label, rsv in (("reservation 1", r1), ("reservation 2", r2)):
            view = self.client.get(
                f"{self.backend}/group-reservations/{rsv['reservation_id']}").json()
            print(f"  {label}: {view['items_unclaimed']} unclaimed, "
                  f"{view['items_stored']} stored")
        print(f"  credentials: {done1['credential'][:8]}… / "
              f"{done2['credential'][:8]}…")
        print("  each credential is an ordinary pickup credential now "
              f"(state {done1['state']}); the reservation keeps only the "
              "unstarted pieces.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Group reservation demo")
    parser.add_argument("--backend", default="http://127.0.0.1:8000")
    parser.add_argument("--machine", default="http://127.0.0.1:8001")
    parser.add_argument("--restart-backend", default=None,
                        help="shell command that restarts the backend process")
    args = parser.parse_args()
    try:
        Demo(args.backend, args.machine).run(args.restart_backend)
    except httpx.HTTPError as exc:
        print(f"HTTP error: {exc}", file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
