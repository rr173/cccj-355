"""End-to-end demo of the proxy pickup order (代取订单) acceptance scenario.

Run the three services first (see README):

    python -m locker.run_machine     --db ./data/machine.db     --port 8001
    python -m locker.run_settlement  --db ./data/settlement.db  --port 8002
    python -m locker.run_backend     --db ./data/backend.db     --port 8000

Then:

    python -m locker.demo_proxy_pickup
    python -m locker.demo_proxy_pickup --restart-backend 'pkill -f run_backend'

The scenario is the required one: two items contend for a balance that only
covers one fee; the customer ends the order while the approved door open is
still undetermined; cabinet reports (and, optionally, a real backend restart)
decide the door, the refunds and the original credentials' final outcomes.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time

import httpx

BACKEND = "http://127.0.0.1:8000"
MACHINE = "http://127.0.0.1:8001"
SETTLEMENT = "http://127.0.0.1:8002"
HAND = {"auto_close": False}


def post(client, url, json=None, allow=(200, 201, 202)):
    resp = client.post(url, json=json or {})
    if resp.status_code not in allow:
        raise SystemExit(f"POST {url} -> {resp.status_code}: {resp.text}")
    return resp.json() if resp.content else {}


def get(client, url):
    resp = client.get(url)
    resp.raise_for_status()
    return resp.json()


def sync(client):
    post(client, f"{BACKEND}/admin/sync")


def wait_for(label, fn, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        sync(client_global)
        value = fn()
        if value:
            return value
        time.sleep(0.1)
    raise SystemExit(f"timed out waiting for {label}")


def order_money(order_id, **expected):
    def check():
        order = get(client_global, f"{BACKEND}/proxy-orders/{order_id}")
        return order if all(order[k] == v for k, v in expected.items()) else None
    return check


def order_item_state(order_id, deposit_id, state):
    def check():
        order = get(client_global, f"{BACKEND}/proxy-orders/{order_id}")
        item = next(i for i in order["items"] if i["deposit_id"] == deposit_id)
        return item if item["state"] == state else None
    return check


client_global: httpx.Client


def main() -> None:
    global client_global
    parser = argparse.ArgumentParser(description="Proxy pickup order demo")
    parser.add_argument("--restart-backend", default=None,
                        help="shell command that restarts the backend process")
    args = parser.parse_args()

    client = client_global = httpx.Client(timeout=15)

    print("== setup: one row, two stored items (fee 100 cents each) ==")
    post(client, f"{BACKEND}/admin/rows", {"row_id": "A", "unit_count": 6},
         allow=(200, 409))
    deps = []
    for _ in range(2):
        view = post(client, f"{BACKEND}/deposits",
                    {"row_id": "A", "size": 1, "wait_seconds": 5, "sim": HAND})
        post(client, f"{BACKEND}/deposits/{view['deposit_id']}/place")
        post(client, f"{MACHINE}/admin/doors/close",
             {"row_id": "A", "units": view["units"]})
        sync(client)
        view = get(client, f"{BACKEND}/deposits/{view['deposit_id']}")
        assert view["state"] == "ACTIVE", view
        deps.append(view)
    first, second = deps
    print(f"   stored: {first['deposit_id'][:8]} and {second['deposit_id'][:8]}")

    print("== order: prepay 150 cents - enough for exactly one pickup ==")
    order = post(client, f"{BACKEND}/proxy-orders", {
        "request_id": "demo-order-1",
        "credentials": [first["credential"], second["credential"]],
        "prepaid_amount": 150,
    })
    order_id = order["order_id"]
    order = wait_for("payment confirmation",
                     order_money(order_id, received_amount=150))
    print(f"   order {order_id[:8]} received={order['received_amount']}")

    print("== item 1 starts, but the cabinet holds the open command ==")
    payload = {"request_id": "demo-start-1",
               "sim": {"hold": True, "auto_close": False}}
    post(client, f"{BACKEND}/proxy-orders/{order_id}"
                 f"/items/{first['deposit_id']}/start", payload)
    order = get(client, f"{BACKEND}/proxy-orders/{order_id}")
    item1 = next(i for i in order["items"]
                 if i["deposit_id"] == first["deposit_id"])
    held_command = item1["command_id"]
    print(f"   item1 {item1['state']}, reserved={order['reserved_amount']}, "
          f"available={order['available_amount']}")

    print("== item 2 contends for the same balance: refused ==")
    resp = client.post(f"{BACKEND}/proxy-orders/{order_id}"
                       f"/items/{second['deposit_id']}/start",
                       json={"request_id": "demo-start-2", "sim": HAND})
    assert resp.status_code == 409, resp.text
    print(f"   start refused as expected: {resp.json()['detail']}")

    print("== customer ends the order while item 1's open is undetermined ==")
    order = post(client, f"{BACKEND}/proxy-orders/{order_id}/end",
                 {"sim": {"hold": True}})
    item2 = next(i for i in order["items"]
                 if i["deposit_id"] == second["deposit_id"])
    print(f"   state={order['state']} item1=in-flight item2={item2['state']} "
          f"pending_refund={order['pending_refund_amount']}")
    refund_id = next(t["request_id"] for t in order["transfers"]
                     if t["kind"] == "REFUND")

    if args.restart_backend:
        print("== restarting the backend (durable recovery) ==")
        subprocess.run(args.restart_backend, shell=True, check=False)
        time.sleep(2.0)
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                if client.get(f"{BACKEND}/healthz").status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.3)
        order = get(client, f"{BACKEND}/proxy-orders/{order_id}")
        item1 = next(i for i in order["items"]
                     if i["deposit_id"] == first["deposit_id"])
        assert order["state"] == "ENDING" and item1["state"] == "OPEN_PENDING"
        print("   order and in-flight item survived the restart")

    print("== the held refund lands at the settlement ==")
    post(client, f"{SETTLEMENT}/admin/transfers/{refund_id}/execute")
    order = wait_for("refund confirmation",
                     order_money(order_id, refunded_amount=50))
    print(f"   refunded={order['refunded_amount']} (the provably unneeded part)")

    print("== the cabinet finally opens item 1's door ==")
    post(client, f"{MACHINE}/admin/requests/{held_command}/execute")
    item1 = wait_for("item1 door open",
                     order_item_state(order_id, first["deposit_id"], "OPEN"))
    post(client, f"{BACKEND}/proxy-orders/{order_id}"
                 f"/items/{first['deposit_id']}/confirm-empty")
    post(client, f"{MACHINE}/admin/doors/close",
         {"row_id": "A", "units": item1["units"]})
    wait_for("item1 taken",
             order_item_state(order_id, first["deposit_id"], "TAKEN"))
    print("   item1 TAKEN, fee 100 charged")

    order = wait_for("settlement of the order",
                     order_money(order_id, state="SETTLED"))
    account = get(client, f"{SETTLEMENT}/accounts/{order_id}")
    print(f"== settled: received={order['received_amount']} "
          f"consumed={order['consumed_amount']} "
          f"refunded={order['refunded_amount']} ==")
    assert (order["received_amount"], order["consumed_amount"],
            order["refunded_amount"]) == (150, 100, 50)
    assert account["received"] == 150 and account["refunded"] == 50

    print("== original credentials: item1 dead, item2 picks up normally ==")
    resp = client.post(f"{BACKEND}/pickups",
                       json={"credential": first["credential"]})
    assert resp.status_code == 410
    view = post(client, f"{BACKEND}/pickups",
                json={"credential": second["credential"], "sim": HAND})

    def door_open():
        dep = get(client, f"{BACKEND}/deposits/{second['deposit_id']}")
        return dep if dep["state"] == "PICKUP_OPEN" else None

    view = wait_for("ordinary pickup door open", door_open)
    post(client, f"{BACKEND}/pickups/empty",
         {"credential": second["credential"]})
    post(client, f"{MACHINE}/admin/doors/close",
         {"row_id": "A", "units": view["units"]})
    sync(client)
    final = get(client, f"{BACKEND}/deposits/{second['deposit_id']}")
    assert final["state"] == "COMPLETED", final
    print("   item2 retrieved with its original credential. Demo OK.")


if __name__ == "__main__":
    sys.exit(main())
