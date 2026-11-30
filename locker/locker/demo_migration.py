"""End-to-end demo: move a whole row of two items, one across a restart.

Run against a live stack (see README), then follow the printed staff steps:

    python -m locker.demo_migration            # against http://127.0.0.1:8000/8001
    python -m locker.demo_migration --restart-backend 'pkill -f run_backend'

The script itself only speaks HTTP; the optional restart hook is a shell
command you supply, so the durable-recovery step is exercised for real.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time

import httpx

HAND = {"auto_close": False}


class Demo:
    def __init__(self, backend: str, machine: str):
        self.backend = backend.rstrip("/")
        self.machine = machine.rstrip("/")
        self.client = httpx.Client(timeout=15)

    # -------------------------------------------------------------- plumbing
    def _post(self, url, json=None):
        resp = self.client.post(url, json=json or {})
        resp.raise_for_status()
        return resp.json()

    def sync(self):
        self._post(f"{self.backend}/admin/sync")

    def close_door(self, row_id, units):
        self._post(f"{self.machine}/admin/doors/close",
                   {"row_id": row_id, "units": units})
        self.sync()

    def layout(self, row_id, which="backend"):
        base = self.backend if which == "backend" else self.machine
        return self.client.get(f"{base}/layout").json()[row_id]

    def deposit(self, row_id, size):
        view = self._post(f"{self.backend}/deposits",
                          {"row_id": row_id, "size": size, "wait_seconds": 5,
                           "sim": HAND})
        self._post(f"{self.backend}/deposits/{view['deposit_id']}/place")
        self.close_door(row_id, view["units"])
        view = self.client.get(
            f"{self.backend}/deposits/{view['deposit_id']}").json()
        assert view["state"] == "ACTIVE", view
        return view

    def pickup(self, credential):
        view = self._post(f"{self.backend}/pickups",
                          {"credential": credential, "sim": HAND})
        deadline = time.time() + 10
        while view["state"] == "PICKUP_PENDING" and time.time() < deadline:
            self.sync()
            view = self.client.get(
                f"{self.backend}/deposits/{view['deposit_id']}").json()
        assert view["state"] == "PICKUP_OPEN", view
        self._post(f"{self.backend}/pickups/empty", {"credential": credential})
        self.close_door(view["row_id"], view["units"])
        return self.client.get(
            f"{self.backend}/deposits/{view['deposit_id']}").json()

    def migration(self, migration_id):
        return self.client.get(
            f"{self.backend}/migrations/{migration_id}").json()

    def item(self, migration_id, deposit_id):
        return next(i for i in self.migration(migration_id)["items"]
                    if i["deposit_id"] == deposit_id)

    def wait_item(self, migration_id, deposit_id, stage, timeout=10.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.sync()
            item = self.item(migration_id, deposit_id)
            if item["stage"] == stage:
                return item
            time.sleep(0.1)
        raise RuntimeError(f"item {deposit_id} stuck in "
                           f"{self.item(migration_id, deposit_id)['stage']}")

    def action(self, migration_id, deposit_id, name, sim=None):
        return self._post(
            f"{self.backend}/migrations/{migration_id}/items/{deposit_id}/{name}",
            {"sim": sim or HAND})

    def start_item(self, migration_id, deposit_id):
        return self._post(
            f"{self.backend}/migrations/{migration_id}/items/{deposit_id}/start",
            {"sim": HAND})

    # -------------------------------------------------------------- scenario
    def run(self, restart_command: str | None):
        print("== setup ==")
        for row_id, units in (("DEMO-A", 4), ("DEMO-B", 4)):
            resp = self.client.post(f"{self.backend}/admin/rows",
                                    json={"row_id": row_id, "unit_count": units})
            if resp.status_code not in (200, 409):
                resp.raise_for_status()
        # Prepare two ready compartments in the target row (size 1 and 2),
        # exactly the shapes the two source items need.
        for size in (2, 1):
            temp = self.deposit("DEMO-B", size)
            self.pickup(temp["credential"])
            print(f"target compartment ready: {temp['units']}")
        first = self.deposit("DEMO-A", 1)
        second = self.deposit("DEMO-A", 2)
        print(f"source items: {first['units']} and {second['units']}")

        print("\n== accept whole-row migration DEMO-A -> DEMO-B ==")
        migration = self._post(f"{self.backend}/migrations",
                               {"source_row_id": "DEMO-A",
                                "target_row_ids": ["DEMO-B"], "sim": HAND})
        mid = migration["migration_id"]
        for item in migration["items"]:
            print(f"  item {item['source_units']} -> "
                  f"{item['target_row_id']}{item['target_units']} "
                  f"[{item['stage']}]")
        # Acceptance already stops deposits on the source and pauses pickups.
        print("  deposit into DEMO-A now:",
              self.client.post(f"{self.backend}/deposits",
                               json={"row_id": "DEMO-A", "size": 1,
                                     "wait_seconds": 0}).status_code, "(409 expected)")
        print("  pickup with original credential:",
              self.client.post(f"{self.backend}/pickups",
                               json={"credential": first["credential"]}).status_code,
              "(404 expected while moving)")

        print("\n== item 1: full handshake ==")
        self.wait_item(mid, first["deposit_id"], "SOURCE_OPEN")
        self.action(mid, first["deposit_id"], "take")
        print("  staff took item, now IN_HAND")
        self.close_door("DEMO-A", first["units"])
        self.action(mid, first["deposit_id"], "open_target")
        self.wait_item(mid, first["deposit_id"], "TARGET_OPEN")
        self.action(mid, first["deposit_id"], "place")
        self.close_door("DEMO-B", self.item(mid, first["deposit_id"])["target_units"])
        self.wait_item(mid, first["deposit_id"], "DONE")
        print("  stored at target; credential usable:",
              self.item(mid, first["deposit_id"])["credential_usable"])

        print("\n== item 2: take, then the backend restarts mid-custody ==")
        self.start_item(mid, second["deposit_id"])
        self.wait_item(mid, second["deposit_id"], "SOURCE_OPEN")
        self.action(mid, second["deposit_id"], "take")
        self.close_door("DEMO-A", second["units"])
        print("  stage before restart:",
              self.item(mid, second["deposit_id"])["stage"],
              "custody:", self.item(mid, second["deposit_id"])["custody"])
        if restart_command:
            print(f"  restarting backend: {restart_command}")
            subprocess.run(restart_command, shell=True, check=False)
            deadline = time.time() + 30
            while time.time() < deadline:
                try:
                    if self.client.get(
                            f"{self.backend}/healthz").status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.3)
            self.sync()
        after = self.migration(mid)
        print(f"  after restart: {after['state']}, items_done="
              f"{after['items_done']}, in_progress={len(after['in_progress'])}")

        self.action(mid, second["deposit_id"], "open_target")
        self.wait_item(mid, second["deposit_id"], "TARGET_OPEN")
        self.action(mid, second["deposit_id"], "place")
        self.close_door("DEMO-B", self.item(mid, second["deposit_id"])["target_units"])
        self.wait_item(mid, second["deposit_id"], "DONE")

        final = self.migration(mid)
        print(f"\n== batch {final['state']}; source row "
              f"{final['source_row_status']} ==")
        print("  source row deposit:",
              self.client.post(f"{self.backend}/deposits",
                               json={"row_id": "DEMO-A", "size": 1,
                                     "wait_seconds": 0}).status_code,
              "(409 expected)")

        for label, dep, item in (("item 1", first, self.item(mid, first["deposit_id"])),
                                 ("item 2", second, self.item(mid, second["deposit_id"]))):
            opened = self._post(f"{self.backend}/pickups",
                                {"credential": dep["credential"], "sim": HAND})
            deadline = time.time() + 10
            while opened["state"] == "PICKUP_PENDING" and time.time() < deadline:
                self.sync()
                opened = self.client.get(
                    f"{self.backend}/deposits/{opened['deposit_id']}").json()
            print(f"  {label} credential opens {opened['row_id']} "
                  f"{opened['units']} (expected {item['target_row_id']} "
                  f"{item['target_units']})")
            self._post(f"{self.backend}/pickups/empty",
                       {"credential": dep["credential"]})
            self.close_door(opened["row_id"], opened["units"])


def main() -> None:
    parser = argparse.ArgumentParser(description="Row migration demo")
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
