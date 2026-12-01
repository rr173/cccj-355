"""End-to-end tests for proxy pickup orders (代取订单) over real HTTP.

Three servers are involved: the cabinet simulator, the mock settlement
service (its own durable ledger) and the management backend. Covers the
required acceptance scenario - two items contending for a balance that only
covers one, the order ended while the approved door open is undetermined,
and the final door / refund / credential outcomes verified across a backend
restart - plus idempotency, failure, migration and concurrency rules.
"""
from __future__ import annotations

import time

from locker.schemas import ST_ACTIVE, ST_COMPLETED

HAND = {"auto_close": False}  # deterministic, staff-controlled doors

PI_QUEUED = "QUEUED"
PI_OPEN_PENDING = "OPEN_PENDING"
PI_OPEN = "OPEN"
PI_TAKEN = "TAKEN"
PI_RELEASED = "RELEASED"


def _create_order(api, request_id: str, credentials: list[str], prepaid: int,
                  sim=None) -> dict:
    resp = api.proxy_create(request_id, credentials, prepaid, sim=sim)
    assert resp.status_code == 201, resp.text
    return resp.json()


def _confirmed_order(api, request_id: str, credentials: list[str],
                     prepaid: int, sim=None) -> dict:
    """Create an order and wait for the prepayment to be confirmed."""
    order = _create_order(api, request_id, credentials, prepaid, sim=sim)
    return api.wait_order_money(order["order_id"], received_amount=prepaid)


def _proxy_take(api, order_id: str, item: dict, request_id: str) -> dict:
    """Drive one item through the whole proxy handshake to TAKEN."""
    deposit_id = item["deposit_id"]
    resp = api.proxy_start(order_id, deposit_id, request_id, sim=HAND)
    assert resp.status_code == 200, resp.text
    opened = api.wait_proxy_item(order_id, deposit_id, PI_OPEN)
    assert api.proxy_confirm_empty(order_id, deposit_id).status_code == 200
    assert api.machine_close(opened["row_id"], opened["units"]).status_code == 200
    taken = api.wait_proxy_item(order_id, deposit_id, PI_TAKEN)
    assert taken["emptied"] is True
    return taken


# --------------------------------------------------------------------------- happy path
def test_proxy_order_full_flow_charges_per_size(api):
    api.init_row("A", 6)
    small = api.full_deposit(1)          # fee 100
    big = api.full_deposit(2)            # fee 200
    order = _confirmed_order(api, "req-happy",
                             [small["credential"], big["credential"]], 400)
    order_id = order["order_id"]
    assert order["state"] == "ACTIVE"
    fees = {i["deposit_id"]: i["fee"] for i in order["items"]}
    assert fees == {small["deposit_id"]: 100, big["deposit_id"]: 200}
    assert all(i["state"] == PI_QUEUED for i in order["items"])

    # While queued, ordinary pickup is refused for both items.
    for dep in (small, big):
        assert api.pickup(dep["credential"]).status_code == 409

    order = api.proxy_get(order_id).json()
    _proxy_take(api, order_id,
                api.proxy_item(order, small["deposit_id"]), "s-happy-1")
    order = api.proxy_get(order_id).json()
    assert order["consumed_amount"] == 100
    assert order["available_amount"] == 300

    _proxy_take(api, order_id, api.proxy_item(order, big["deposit_id"]),
                "s-happy-2")
    order = api.proxy_get(order_id).json()
    assert order["consumed_amount"] == 300

    # Both deposits completed; credentials are dead.
    for dep in (small, big):
        assert api.deposit_get(dep["deposit_id"]).json()["state"] == ST_COMPLETED
        assert api.pickup(dep["credential"]).status_code == 410

    end = api.proxy_end(order_id)
    assert end.status_code == 200, end.text
    order = api.wait_order_state(order_id, "SETTLED")
    # 实退 = 实收 - 实耗 = 400 - 300
    assert order["received_amount"] == 400
    assert order["consumed_amount"] == 300
    assert order["refunded_amount"] == 100
    assert order["pending_refund_amount"] == 0
    account = api.settlement_account(order_id)
    assert account["received"] == 400
    assert account["refunded"] == 100


# --------------------------------------------------------------------------- acceptance scenario
def test_acceptance_contention_end_mid_open_and_restart(api):
    """Two items, balance for one; end the order with the approved open
    undetermined; cabinet reports and a backend restart decide the rest."""
    api.init_row("A", 6)
    first = api.full_deposit(1)    # fee 100
    second = api.full_deposit(1)   # fee 100
    # 150 covers exactly one pickup; the two items contend for it.
    order = _confirmed_order(api, "req-acc",
                             [first["credential"], second["credential"]], 150)
    order_id = order["order_id"]

    # The first item's open command is held by the cabinet: approved, but the
    # result is undetermined (响应丢失/超时期间按可能被取走处理).
    resp = api.proxy_start(order_id, first["deposit_id"], "s-acc-1",
                           sim={"hold": True, "auto_close": False})
    assert resp.status_code == 200, resp.text
    order = api.proxy_get(order_id).json()
    item1 = api.proxy_item(order, first["deposit_id"])
    assert item1["state"] == PI_OPEN_PENDING
    assert order["reserved_amount"] == 100
    assert order["available_amount"] == 50
    held_command = item1["command_id"]

    # The second item cannot start: the balance must also cover every
    # undetermined door open.
    resp = api.proxy_start(order_id, second["deposit_id"], "s-acc-2", sim=HAND)
    assert resp.status_code == 409, resp.text

    # The customer ends the order while the first open is undetermined.
    # The refund is held at the settlement (in flight) for now.
    end = api.proxy_end(order_id, sim={"hold": True})
    assert end.status_code == 200, end.text
    order = end.json()
    assert order["state"] == "ENDING"
    # The never-started item leaves the order at once.
    assert api.proxy_item(order, second["deposit_id"])["state"] == PI_RELEASED
    # The in-flight item stays; its fee stays reserved.
    assert api.proxy_item(order, first["deposit_id"])["state"] == PI_OPEN_PENDING
    # 先退还已确定用不到的预付款: 150 - 100(reserved) = 50, still unconfirmed.
    assert order["pending_refund_amount"] == 50
    assert order["refunded_amount"] == 0
    refund_id = next(t["request_id"] for t in order["transfers"]
                     if t["kind"] == "REFUND")

    # The released credential works for ordinary pickup again right away;
    # the in-flight one does not.
    view = api.pickup_wait(second["credential"], sim=HAND)
    assert view["state"] == "PICKUP_OPEN"
    # Close without taking the item: the credential stays valid for the final
    # ordinary pickup at the end.
    api.machine_close("A", view["units"])
    api.sync()
    assert api.deposit_get(second["deposit_id"]).json()["state"] == ST_ACTIVE
    assert api.pickup(first["credential"]).status_code == 409

    # --- backend restart with the open undetermined and the refund in flight.
    api.backend_handle.restart()
    api.sync()
    order = api.proxy_get(order_id).json()
    assert order["state"] == "ENDING"
    assert api.proxy_item(order, first["deposit_id"])["state"] == PI_OPEN_PENDING
    assert order["pending_refund_amount"] == 50

    # The held refund lands at the settlement; the backend reconciles it.
    assert api.settlement_execute(refund_id).status_code == 200
    order = api.wait_order_money(order_id, refunded_amount=50,
                                 pending_refund_amount=0)

    # The cabinet finally executes the held open: the door really opens.
    assert api.machine_execute(held_command).status_code == 200
    item1 = api.wait_proxy_item(order_id, first["deposit_id"], PI_OPEN)
    machine_layout = api.layout("machine")["A"]["compartments"]
    assert any(c["units"] == item1["units"] and c["door_state"] == "OPEN"
               for c in machine_layout)

    # Already approved: the pickup finishes even though the order is ending.
    assert api.proxy_confirm_empty(order_id, first["deposit_id"]).status_code == 200
    assert api.machine_close("A", item1["units"]).status_code == 200
    api.wait_proxy_item(order_id, first["deposit_id"], PI_TAKEN)

    # 结清: 实退 50 = 实收 150 - 实耗 100.
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["received_amount"] == 150
    assert order["consumed_amount"] == 100
    assert order["refunded_amount"] == 50
    assert order["available_amount"] == 0
    account = api.settlement_account(order_id)
    assert account["received"] == 150
    assert account["refunded"] == 50

    # Final credential outcomes: the taken item is completed, the released
    # one is picked up through the ordinary flow with its original credential.
    assert api.deposit_get(first["deposit_id"]).json()["state"] == ST_COMPLETED
    assert api.pickup(first["credential"]).status_code == 410
    assert api.deposit_get(second["deposit_id"]).json()["state"] == ST_ACTIVE
    final = api.full_pickup(second["credential"])
    assert final["state"] == ST_COMPLETED


# --------------------------------------------------------------------------- payment in flight
def test_payment_in_flight_at_end_is_refunded_when_confirmed(api):
    api.init_row("A", 4)
    dep = api.full_deposit(2)      # fee 200
    # The prepayment is held at the settlement: in flight, never confirmed.
    order = _create_order(api, "req-flight", [dep["credential"]], 200,
                          sim={"hold": True})
    order_id = order["order_id"]
    api.sync()
    order = api.proxy_get(order_id).json()
    assert order["received_amount"] == 0
    assert order["payment_pending_amount"] == 200
    payment_id = next(t["request_id"] for t in order["transfers"]
                      if t["kind"] == "PAYMENT")

    # No confirmed prepayment, no door open.
    assert api.proxy_start(order_id, dep["deposit_id"], "s-flight").status_code == 409

    # The customer ends the order while the payment is still in flight.
    order = api.proxy_end(order_id).json()
    assert order["state"] == "ENDING"
    assert api.proxy_item(order, dep["deposit_id"])["state"] == PI_RELEASED
    assert order["refunded_amount"] == 0

    # The payment is confirmed only now: the money must be refunded too.
    assert api.settlement_execute(payment_id).status_code == 200
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["received_amount"] == 200
    assert order["consumed_amount"] == 0
    assert order["refunded_amount"] == 200
    account = api.settlement_account(order_id)
    assert account["received"] == 200
    assert account["refunded"] == 200


# --------------------------------------------------------------------------- idempotency
def test_create_and_start_are_idempotent(api):
    api.init_row("A", 4)
    dep = api.full_deposit(1)
    first = api.proxy_create("req-idem", [dep["credential"]], 100)
    assert first.status_code == 201, first.text
    order_id = first.json()["order_id"]

    # Re-sending the create request finds the original record; no second payment.
    replay = api.proxy_create("req-idem", [dep["credential"]], 100)
    assert replay.status_code == 200
    assert replay.json()["order_id"] == order_id
    clash = api.proxy_create("req-idem", [dep["credential"]], 500)
    assert clash.status_code == 409
    api.wait_order_money(order_id, received_amount=100)
    assert api.settlement_account(order_id)["received"] == 100
    payments = [t for t in api.settlement_transfers(order_id)
                if t["kind"] == "PAYMENT"]
    assert len(payments) == 1

    # Re-sending the start request finds the recorded item; no second door open.
    start = api.proxy_start(order_id, dep["deposit_id"], "s-idem", sim=HAND)
    assert start.status_code == 200, start.text
    command_id = start.json()["item"]["command_id"]
    opens_before = [r for r in api.machine_requests() if r["kind"] == "open"]
    replay = api.proxy_start(order_id, dep["deposit_id"], "s-idem", sim=HAND)
    assert replay.status_code == 200
    assert replay.json()["item"]["command_id"] == command_id
    opens_after = [r for r in api.machine_requests() if r["kind"] == "open"]
    assert len(opens_after) == len(opens_before)
    # A different request id for an already-started item is refused.
    assert api.proxy_start(order_id, dep["deposit_id"], "s-idem-other",
                           sim=HAND).status_code == 409

    # Finish the item and the order.
    api.wait_proxy_item(order_id, dep["deposit_id"], PI_OPEN)
    assert api.proxy_confirm_empty(order_id, dep["deposit_id"]).status_code == 200
    api.machine_close("A", start.json()["item"]["units"])
    api.wait_proxy_item(order_id, dep["deposit_id"], PI_TAKEN)
    api.proxy_end(order_id)
    api.wait_order_state(order_id, "SETTLED")


# --------------------------------------------------------------------------- failures and retries
def test_in_flight_item_is_released_only_after_proven_not_taken(api):
    """仍在代取的行李要等确认未取走才恢复普通取件."""
    api.init_row("A", 4)
    dep = api.full_deposit(1)
    order = _confirmed_order(api, "req-inflight", [dep["credential"]], 100)
    order_id = order["order_id"]

    # The open command is held by the cabinet: approved but undetermined.
    assert api.proxy_start(order_id, dep["deposit_id"], "s-inflight",
                           sim={"hold": True, "auto_close": False}
                           ).status_code == 200
    item = api.proxy_item(api.proxy_get(order_id).json(), dep["deposit_id"])
    held_command = item["command_id"]

    # The customer ends the order; the in-flight item stays locked.
    order = api.proxy_end(order_id).json()
    assert api.proxy_item(order, dep["deposit_id"])["state"] == PI_OPEN_PENDING
    assert order["pending_refund_amount"] == 0  # everything is still reserved
    assert api.pickup(dep["credential"]).status_code == 409

    # The door finally opens; the desk never confirms an empty compartment and
    # the door closes again: proven not taken, never charged.
    assert api.machine_execute(held_command).status_code == 200
    item = api.wait_proxy_item(order_id, dep["deposit_id"], PI_OPEN)
    assert api.machine_close("A", item["units"]).status_code == 200
    item = api.wait_proxy_item(order_id, dep["deposit_id"], PI_RELEASED)

    # Now the whole prepayment is refunded and the credential works again.
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["consumed_amount"] == 0
    assert order["refunded_amount"] == 100
    assert api.settlement_account(order_id)["refunded"] == 100
    final = api.full_pickup(dep["credential"])
    assert final["state"] == ST_COMPLETED


def test_open_failure_is_not_charged_and_can_be_retried(api):
    api.init_row("A", 4)
    dep = api.full_deposit(1)
    order = _confirmed_order(api, "req-fail", [dep["credential"]], 100)
    order_id = order["order_id"]

    resp = api.proxy_start(order_id, dep["deposit_id"], "s-fail",
                           sim={"fail": True})
    assert resp.status_code == 200, resp.text
    # The confirmed open failure returns the item to QUEUED with the error
    # recorded; nothing is charged and the reservation is released.
    deadline = time.time() + 5
    item = {}
    while time.time() < deadline:
        api.sync()
        item = api.proxy_item(api.proxy_get(order_id).json(), dep["deposit_id"])
        if item["state"] == PI_QUEUED and item["last_error"]:
            break
        time.sleep(0.05)
    assert item["state"] == PI_QUEUED and item["last_error"], item
    order = api.proxy_get(order_id).json()
    assert order["consumed_amount"] == 0
    assert order["reserved_amount"] == 0
    assert order["available_amount"] == 100

    # The order is still active: a fresh request id retries the same item.
    _proxy_take(api, order_id, api.proxy_item(order, dep["deposit_id"]),
                "s-fail-retry")
    api.proxy_end(order_id)
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["consumed_amount"] == 100
    assert order["refunded_amount"] == 0


def test_door_closed_without_empty_confirmation_is_not_charged(api):
    api.init_row("A", 4)
    dep = api.full_deposit(1)
    order = _confirmed_order(api, "req-close", [dep["credential"]], 100)
    order_id = order["order_id"]

    # The door opens and auto-closes before the desk confirms anything.
    resp = api.proxy_start(order_id, dep["deposit_id"], "s-close",
                           sim={"auto_close": True, "close_delay_seconds": 0.4})
    assert resp.status_code == 200, resp.text
    api.wait_proxy_item(order_id, dep["deposit_id"], PI_OPEN)
    # Too late to confirm after the close fact: back to QUEUED, never charged.
    item = api.wait_proxy_item(order_id, dep["deposit_id"], PI_QUEUED)
    order = api.proxy_get(order_id).json()
    assert order["consumed_amount"] == 0
    assert order["available_amount"] == 100
    assert api.proxy_confirm_empty(order_id, dep["deposit_id"]).status_code == 409

    # Ending the order releases the item and refunds everything.
    api.proxy_end(order_id)
    order = api.wait_order_state(order_id, "SETTLED")
    assert api.proxy_item(order, dep["deposit_id"])["state"] == PI_RELEASED
    assert order["refunded_amount"] == 100
    # The original credential picks the item up through the ordinary flow.
    final = api.full_pickup(dep["credential"])
    assert final["state"] == ST_COMPLETED


def test_lost_payment_and_refund_responses_are_recovered(api):
    """资金已经变动但应答丢失: the backend reconciles through the durable query."""
    api.init_row("A", 4)
    dep = api.full_deposit(1)
    # Payment: executed at the settlement, response lost.
    order = _create_order(api, "req-lost", [dep["credential"]], 100,
                          sim={"lose_response": True})
    order_id = order["order_id"]
    order = api.wait_order_money(order_id, received_amount=100)
    assert api.settlement_account(order_id)["received"] == 100

    # Refund: executed at the settlement, response lost.
    end = api.proxy_end(order_id, sim={"lose_response": True})
    assert end.status_code == 200, end.text
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["refunded_amount"] == 100
    account = api.settlement_account(order_id)
    assert account["received"] == 100
    assert account["refunded"] == 100


# --------------------------------------------------------------------------- concurrency
def test_two_items_in_flight_balance_must_cover_both(api):
    api.init_row("A", 6)
    first = api.full_deposit(1)
    second = api.full_deposit(1)
    order = _confirmed_order(api, "req-both",
                             [first["credential"], second["credential"]], 200)
    order_id = order["order_id"]

    # Both may be in flight together while the balance covers both fees.
    assert api.proxy_start(order_id, first["deposit_id"], "s-both-1",
                           sim=HAND).status_code == 200
    assert api.proxy_start(order_id, second["deposit_id"], "s-both-2",
                           sim=HAND).status_code == 200
    item1 = api.wait_proxy_item(order_id, first["deposit_id"], PI_OPEN)
    item2 = api.wait_proxy_item(order_id, second["deposit_id"], PI_OPEN)
    order = api.proxy_get(order_id).json()
    assert order["reserved_amount"] == 200
    assert order["available_amount"] == 0

    assert api.proxy_confirm_empty(order_id, first["deposit_id"]).status_code == 200
    assert api.proxy_confirm_empty(order_id, second["deposit_id"]).status_code == 200
    api.machine_close("A", item1["units"])
    api.machine_close("A", item2["units"])
    api.wait_proxy_item(order_id, first["deposit_id"], PI_TAKEN)
    api.wait_proxy_item(order_id, second["deposit_id"], PI_TAKEN)

    api.proxy_end(order_id)
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["consumed_amount"] == 200
    assert order["refunded_amount"] == 0


# --------------------------------------------------------------------------- top-up
def test_top_up_covers_the_fee_and_is_idempotent(api):
    api.init_row("A", 4)
    dep = api.full_deposit(1)      # fee 100
    # 预付可以少于所有件的费用.
    order = _confirmed_order(api, "req-top", [dep["credential"]], 40)
    order_id = order["order_id"]
    assert api.proxy_start(order_id, dep["deposit_id"], "s-top").status_code == 409

    resp = api.proxy_topup(order_id, "req-top-2", 60)
    assert resp.status_code == 201, resp.text
    order = api.wait_order_money(order_id, received_amount=100)
    # Replays and clashes of the top-up request id.
    assert api.proxy_topup(order_id, "req-top-2", 60).status_code == 200
    assert api.proxy_topup(order_id, "req-top-2", 70).status_code == 409
    assert api.settlement_account(order_id)["received"] == 100

    _proxy_take(api, order_id, api.proxy_item(order, dep["deposit_id"]), "s-top")
    api.proxy_end(order_id)
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["received_amount"] == 100
    assert order["consumed_amount"] == 100
    assert order["refunded_amount"] == 0


# --------------------------------------------------------------------------- exclusion rules
def test_order_blocks_ordinary_pickup_and_other_orders(api):
    api.init_row("A", 4)
    dep = api.full_deposit(1)
    order = _confirmed_order(api, "req-block", [dep["credential"]], 100)
    order_id = order["order_id"]

    # 受理后不能同时走普通取件,也不能加入另一张代取订单.
    assert api.pickup(dep["credential"]).status_code == 409
    assert api.proxy_create("req-block-2", [dep["credential"]], 100).status_code == 409
    status = api.credential_status(dep["credential"]).json()
    assert status["status"] == "proxy"
    assert status["order_id"] == order_id

    # Ending the order releases the item for both flows again.
    api.proxy_end(order_id)
    order = api.wait_order_state(order_id, "SETTLED")
    assert api.proxy_item(order, dep["deposit_id"])["state"] == PI_RELEASED
    assert api.deposit_get(dep["deposit_id"]).json()["state"] == ST_ACTIVE
    final = api.full_pickup(dep["credential"])
    assert final["state"] == ST_COMPLETED


# --------------------------------------------------------------------------- migration
def _move_item(api, migration_id: str, item: dict) -> dict:
    """Drive one migration item from SOURCE_OPEN(_PENDING) to DONE."""
    deposit_id = item["deposit_id"]
    stage = api.migration_item(migration_id, deposit_id)["stage"]
    if stage == "SOURCE_OPEN_PENDING":
        stage = api.wait_migration_item(migration_id, deposit_id,
                                        "SOURCE_OPEN")["stage"]
    if stage == "SOURCE_OPEN":
        assert api.migration_action(migration_id, deposit_id,
                                    "take").status_code == 200
    api.machine_close(item["source_row_id"], item["source_units"])
    api.sync()
    assert api.migration_action(migration_id, deposit_id, "open_target",
                                sim=HAND).status_code == 200
    api.wait_migration_item(migration_id, deposit_id, "TARGET_OPEN")
    assert api.migration_action(migration_id, deposit_id,
                                "place").status_code == 200
    api.machine_close(item["target_row_id"], item["target_units"])
    api.sync()
    return api.wait_migration_item(migration_id, deposit_id, "DONE")


def test_queued_item_migrates_and_is_fetched_from_the_new_compartment(api):
    api.init_row("A", 4)
    api.init_row("B", 4)
    dep = api.full_deposit(1, row_id="A")
    order = _confirmed_order(api, "req-mig", [dep["credential"]], 100)
    order_id = order["order_id"]

    # 尚未开始代取的物品仍可随原流程迁移.
    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 201, resp.text
    migration_id = resp.json()["migration_id"]
    item = api.wait_migration_item(migration_id, dep["deposit_id"],
                                   "SOURCE_OPEN")

    # 迁移期间不能替顾客开柜.
    assert api.proxy_start(order_id, dep["deposit_id"], "s-mig").status_code == 409

    _move_item(api, migration_id, item)
    assert api.migration_finalize(migration_id).status_code == 200
    moved = api.deposit_get(dep["deposit_id"]).json()
    assert moved["row_id"] == "B"
    assert moved["state"] == ST_ACTIVE

    # 搬完后到新格代取.
    resp = api.proxy_start(order_id, dep["deposit_id"], "s-mig-2", sim=HAND)
    assert resp.status_code == 200, resp.text
    opened = api.wait_proxy_item(order_id, dep["deposit_id"], PI_OPEN)
    assert opened["row_id"] == "B"
    assert opened["units"] == moved["units"]
    machine_layout = api.layout("machine")["B"]["compartments"]
    assert any(c["units"] == moved["units"] and c["door_state"] == "OPEN"
               for c in machine_layout)

    assert api.proxy_confirm_empty(order_id, dep["deposit_id"]).status_code == 200
    api.machine_close("B", moved["units"])
    api.wait_proxy_item(order_id, dep["deposit_id"], PI_TAKEN)
    api.proxy_end(order_id)
    order = api.wait_order_state(order_id, "SETTLED")
    assert order["consumed_amount"] == 100
    assert order["refunded_amount"] == 0


def test_in_flight_proxy_item_blocks_migration(api):
    api.init_row("A", 4)
    api.init_row("B", 4)
    dep = api.full_deposit(1, row_id="A")
    order = _confirmed_order(api, "req-mig-block", [dep["credential"]], 100)
    order_id = order["order_id"]

    assert api.proxy_start(order_id, dep["deposit_id"], "s-mig-block",
                           sim=HAND).status_code == 200
    api.wait_proxy_item(order_id, dep["deposit_id"], PI_OPEN)
    # An approved, unfinished proxy pickup anchors the row.
    assert api.migrate("A", ["B"], sim=HAND).status_code == 409

    # Once the pickup completes the row can migrate (nothing left to move).
    assert api.proxy_confirm_empty(order_id, dep["deposit_id"]).status_code == 200
    api.machine_close("A", dep["units"])
    api.wait_proxy_item(order_id, dep["deposit_id"], PI_TAKEN)
    api.proxy_end(order_id)
    api.wait_order_state(order_id, "SETTLED")
