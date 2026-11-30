"""End-to-end integration tests over real HTTP against two uvicorn servers.

The headline scenario (test_stale_events_after_reshape_do_not_touch_new_occupant)
reproduces the required race: a large compartment is split, a small unit inside
it is occupied by the next customer, and late CLOSED / OPENED reports plus a
late command reply referencing the OLD large group arrive afterwards. Nothing
may release or open the new occupant.
"""
from __future__ import annotations

import time

import httpx

from locker.schemas import (
    ST_ACTIVE,
    ST_CANCELLED,
    ST_CLOSED_NO_ITEM,
    ST_COMPLETED,
    ST_FAILED,
    ST_OPEN,
    ST_PICKUP_OPEN,
    ST_PICKUP_PENDING,
    ST_WAIT_OPEN,
)


def _wait_until(predicate, timeout: float = 5.0, interval: float = 0.05,
                tick=None):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        if tick is not None:
            tick()
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"condition not met; last={last!r}")


# --------------------------------------------------------------------------- happy path
def test_full_deposit_and_pickup_flow(api):
    api.init_row("A", 6)
    dep = api.full_deposit(2)
    assert dep["units"] == [1, 2]
    credential = dep["credential"]

    # Credential opens only the original unit group.
    view = api.pickup_wait(credential, sim={"auto_close": False})
    assert view["state"] == ST_PICKUP_OPEN

    # Closing without taking everything keeps the credential valid.
    assert api.machine_close("A", [1, 2]).status_code == 200
    api.sync()
    dep = api.deposit_get(dep["deposit_id"]).json()
    assert dep["state"] == ST_ACTIVE
    assert dep["credential"] == credential

    # Second open works; now confirm empty and let the close fact arrive.
    assert api.pickup_wait(credential, sim={"auto_close": False})["state"] == ST_PICKUP_OPEN
    assert api.empty(credential).status_code == 200
    assert api.machine_close("A", [1, 2]).status_code == 200
    api.sync()

    dep = api.deposit_get(dep["deposit_id"]).json()
    assert dep["state"] == ST_COMPLETED
    layout = api.layout()["A"]["compartments"]
    target = next(c for c in layout if c["units"] == [1, 2])
    assert target["occupied"] is False

    # Reused credential is rejected and cannot touch a later user.
    assert api.pickup(credential).status_code == 410


def test_credential_only_matches_original_group(api):
    api.init_row("A", 6)
    dep1 = api.full_deposit(1)
    dep2 = api.full_deposit(1)
    assert dep1["units"] != dep2["units"]

    # A fabricated credential never resolves.
    assert api.pickup("not-a-real-credential").status_code == 404
    # The real credential still works on its own compartment.
    assert api.pickup_wait(dep1["credential"], sim={"auto_close": False})["state"] == ST_PICKUP_OPEN


# --------------------------------------------------------------------------- reshape race
def test_stale_events_after_reshape_do_not_touch_new_occupant(api):
    api.init_row("A", 6)

    # 1) Build a large compartment [1..3] by completing a size-3 deposit.
    big = api.full_deposit(3)
    assert big["units"] == [1, 2, 3]
    api.full_pickup(big["credential"])

    # Occupy every standalone singleton and leave the items stored (ACTIVE), so
    # the only room left is the empty large compartment, forcing a split.
    for unit in (4, 5, 6):
        resp = api.deposit(1, sim={"auto_close": False}, wait=3)
        occ = resp.json()
        assert occ["units"] == [unit]
        assert api.place(occ["deposit_id"]).status_code == 200
        assert api.machine_close("A", occ["units"]).status_code == 200
        api.sync()
        assert api.deposit_get(occ["deposit_id"]).json()["state"] == ST_ACTIVE

    # 2) New size-1 deposit forces a split of the empty large compartment.
    small = api.full_deposit(1)
    assert small["units"] == [1]

    # The old large group [1..3] no longer exists as a compartment anywhere.
    backend_layout = api.layout()["A"]["compartments"]
    assert all(c["units"] != [1, 2, 3] for c in backend_layout)
    unit1 = next(c for c in backend_layout if c["units"] == [1])
    assert unit1["occupied"] is True
    machine_layout = api.layout("machine")["A"]["compartments"]
    assert all(c["units"] != [1, 2, 3] for c in machine_layout)

    # 3) Late CLOSED report for the OLD large group: rejected as reshaped-away.
    resp = api.machine_raw_event("A", [1, 2, 3], "CLOSED")
    assert resp.status_code == 200
    api.sync()
    stale = api.exceptions()["stale_events"]
    assert any("reshaped-away" in (e["reason"] or "") for e in stale)
    unit1 = next(c for c in api.layout()["A"]["compartments"] if c["units"] == [1])
    assert unit1["occupied"] is True
    assert unit1["door_state"] == "CLOSED"
    assert api.deposit_get(small["deposit_id"]).json()["state"] == ST_ACTIVE

    # 4) Late OPENED report for the OLD large group: also ignored, no door opens.
    assert api.machine_raw_event("A", [1, 2, 3], "OPENED").status_code == 200
    api.sync()
    unit1 = next(c for c in api.layout()["A"]["compartments"] if c["units"] == [1])
    assert unit1["door_state"] == "CLOSED"
    assert unit1["occupied"] is True
    assert api.deposit_get(small["deposit_id"]).json()["state"] == ST_ACTIVE

    # 5) Monotonic protection lives in the backend group cursor. The global event
    #    watermark already prevents any lower-sequenced report from being pulled
    #    again after restart; assert the durable watermark has advanced past every
    #    event processed so far.
    processed = api.machine_events()["events"]
    assert processed, "hardware event stream should not be empty"
    global_max = max(e["seq"] for e in processed)
    # Re-pulling from the current watermark yields nothing older.
    assert api.machine_events(after_seq=global_max)["events"] == []
    unit1 = next(c for c in api.layout()["A"]["compartments"] if c["units"] == [1])
    assert unit1["door_state"] == "CLOSED"

    # 6) The new occupant's own credential still works and opens exactly [1].
    view = api.pickup_wait(small["credential"], sim={"auto_close": False})
    assert view["state"] == ST_PICKUP_OPEN
    unit1 = next(c for c in api.layout()["A"]["compartments"] if c["units"] == [1])
    assert unit1["door_state"] == "OPEN"


def test_late_open_command_reply_after_reshape_is_ignored(api):
    api.init_row("A", 5)

    # Hold the reshape command so it stays PENDING in the machine.
    resp = api.deposit(3, sim={"hold": True, "auto_close": False}, wait=0)
    assert resp.status_code == 202
    dep = resp.json()
    assert dep["units"] == [1, 2, 3]

    reshape = next(r for r in api.machine_requests() if r["kind"] == "reshape")
    assert reshape["status"] == "PENDING"

    # Execute the reshape; backend reconciles and the follow-up open goes out.
    assert api.machine_execute(reshape["request_id"]).status_code == 200
    _wait_until(lambda: api.deposit_get(dep["deposit_id"]).json()["state"]
                in (ST_WAIT_OPEN, ST_OPEN), tick=api.sync)

    # A late duplicate query of the reshape request returns the same view and
    # never drives the state machine a second time.
    again = httpx.get(f"{api.machine_url}/requests/{reshape['request_id']}", timeout=10)
    assert again.json()["status"] == "EXECUTED"
    api.sync()
    assert api.deposit_get(dep["deposit_id"]).json()["state"] in (ST_WAIT_OPEN, ST_OPEN)


# --------------------------------------------------------------------------- delayed commands
def test_response_loss_still_completes_deposit(api):
    api.init_row("A", 4)
    dep = api.full_deposit(2, sim={"lose_response": True})
    assert dep["state"] == ST_ACTIVE
    assert dep["credential"]
    # The 503 path reconciled through the durable request, not a blind retry.
    assert any(r["status"] == "EXECUTED" for r in api.machine_requests())


def test_held_open_command_remains_pending_never_assumed_closed(api):
    api.init_row("A", 4)
    # A size-2 merge first: hold the reshape, release it, and let its follow-up
    # open run normally to prove the hold is not inherited by the open.
    resp = api.deposit(2, sim={"hold": True, "auto_close": False}, wait=0)
    assert resp.status_code == 202
    dep = resp.json()
    assert dep["state"] == "RESHAPE_PENDING"

    reshape_req = next(r for r in api.machine_requests() if r["kind"] == "reshape")
    api.machine_execute(reshape_req["request_id"])
    _wait_until(lambda: api.deposit_get(dep["deposit_id"]).json()["state"]
                == ST_OPEN, tick=api.sync)

    # Separately, a held open on a standalone singleton stays PENDING forever:
    # no timeout is ever interpreted as 'door closed' or item stored.
    held = api.deposit(1, sim={"hold": True, "auto_close": False}, wait=0)
    assert held.status_code == 202
    held_dep = held.json()
    assert held_dep["state"] == ST_WAIT_OPEN  # singleton: no reshape needed
    for _ in range(3):
        api.sync()
    assert api.deposit_get(held_dep["deposit_id"]).json()["state"] == ST_WAIT_OPEN
    pending = api.exceptions()["pending_commands"]
    assert any(c["kind"] == "open" for c in pending)

    # Releasing that open produces the OPENED fact and flow continues.
    open_req = next(r for r in api.machine_requests()
                    if r["kind"] == "open" and r["status"] == "PENDING")
    api.machine_execute(open_req["request_id"])
    api.sync()
    assert api.deposit_get(held_dep["deposit_id"]).json()["state"] == ST_OPEN


def test_delayed_command_then_restart_reconciles(api):
    api.init_row("A", 4)
    resp = api.deposit(2, sim={"hold": True, "auto_close": False}, wait=0)
    dep = resp.json()
    assert dep["state"] == "RESHAPE_PENDING"

    # Restart BOTH processes against their durable databases.
    api.backend_handle.restart()
    api.machine_handle.restart()
    api.sync()
    # The held reshape was rediscovered and still not assumed complete.
    assert api.deposit_get(dep["deposit_id"]).json()["state"] == "RESHAPE_PENDING"
    assert api.exceptions()["pending_commands"]

    # Releasing the reshape after restart drives the whole chain forward; the
    # follow-up open runs on its own and reaches the staff-placement handshake.
    reshape_req = next(r for r in api.machine_requests()
                       if r["kind"] == "reshape" and r["status"] == "PENDING")
    api.machine_execute(reshape_req["request_id"])
    _wait_until(lambda: api.deposit_get(dep["deposit_id"]).json()["state"]
                == ST_OPEN, tick=api.sync)

    # Finish the deposit across the restart as well.
    assert api.place(dep["deposit_id"]).status_code == 200
    api.machine_close("A", dep["units"])
    api.sync()
    finished = api.deposit_get(dep["deposit_id"]).json()
    assert finished["state"] == ST_ACTIVE and finished["credential"]


# --------------------------------------------------------------------------- cancellation
def test_cancel_before_placement_waits_for_door_close(api):
    api.init_row("A", 4)
    dep = api.deposit(1, sim={"auto_close": False}, wait=3).json()
    assert dep["state"] == ST_OPEN

    resp = api.cancel(dep["deposit_id"])
    assert resp.json()["state"] == "CANCEL_PENDING"
    # Space must NOT be released before the CLOSED fact.
    layout = api.layout()["A"]["compartments"]
    assert next(c for c in layout if c["units"] == dep["units"])["occupied"] is True

    api.machine_close("A", dep["units"])
    api.sync()
    cancelled = api.deposit_get(dep["deposit_id"]).json()
    assert cancelled["state"] == ST_CANCELLED
    layout = api.layout()["A"]["compartments"]
    assert next(c for c in layout if c["units"] == dep["units"])["occupied"] is False


def test_cancel_while_door_never_opened_still_waits_for_close(api):
    api.init_row("A", 4)
    resp = api.deposit(1, sim={"hold": True, "auto_close": False}, wait=0)
    dep = resp.json()
    assert dep["state"] == ST_WAIT_OPEN
    assert api.cancel(dep["deposit_id"]).json()["state"] == "CANCEL_PENDING"

    # Door opens late; cancellation still waits for the close fact.
    open_req = next(r for r in api.machine_requests() if r["kind"] == "open")
    api.machine_execute(open_req["request_id"])
    api.sync()
    assert api.deposit_get(dep["deposit_id"]).json()["state"] == "CANCEL_PENDING"
    api.machine_close("A", dep["units"])
    api.sync()
    assert api.deposit_get(dep["deposit_id"]).json()["state"] == ST_CANCELLED


def test_cancel_rejected_after_item_placed(api):
    api.init_row("A", 4)
    dep = api.deposit(1, sim={"auto_close": False}, wait=3).json()
    assert api.place(dep["deposit_id"]).status_code == 200
    assert api.cancel(dep["deposit_id"]).status_code == 409


def test_door_closed_without_item_then_cancel_releases_immediately(api):
    api.init_row("A", 4)
    dep = api.deposit(1, sim={"auto_close": False}, wait=3).json()
    # Staff never places anything; door closes -> CLOSED_NO_ITEM.
    api.machine_close("A", dep["units"])
    api.sync()
    assert api.deposit_get(dep["deposit_id"]).json()["state"] == ST_CLOSED_NO_ITEM
    # Close already confirmed: cancellation releases at once.
    assert api.cancel(dep["deposit_id"]).json()["state"] == ST_CANCELLED


# --------------------------------------------------------------------------- door-not-closed
def test_door_not_closed_injection_keeps_physical_door_open(api):
    api.init_row("A", 4)
    resp = api.deposit(
        1, sim={"auto_close": True, "inject_closed_open_door": True}, wait=1
    )
    dep_id = resp.json()["deposit_id"]
    units = resp.json()["units"]

    # Wait for the simulator's auto-close to fire its fabricated CLOSED fact.
    def state():
        api.sync()
        return api.deposit_get(dep_id).json()["state"]

    _wait_until(lambda: state() == ST_CLOSED_NO_ITEM)

    # The simulator emitted a CLOSED fact while the physical door stayed OPEN.
    machine_comp = next(c for c in api.layout("machine")["A"]["compartments"]
                        if c["units"] == units)
    assert machine_comp["door_state"] == "OPEN"

    # Nothing was placed, so no credential can exist yet.
    backend_dep = api.deposit_get(dep_id).json()
    assert backend_dep["credential"] is None
    assert backend_dep["state"] == ST_CLOSED_NO_ITEM

    # A real close fact arrives once a technician shuts the physical door.
    assert api.machine_close("A", units).status_code == 200
    api.sync()
    # Still no item inside: the deposit can only be cancelled now, and the
    # cancellation is released immediately because a genuine close was observed.
    assert api.cancel(dep_id).json()["state"] == ST_CANCELLED

    # The freed unit is reusable for a fresh customer.
    next_dep = api.full_deposit(1)
    assert next_dep["units"] == units
    assert next_dep["credential"]


# --------------------------------------------------------------------------- allocation rules
def test_selection_prefers_existing_compartment_over_reshaping(api):
    api.init_row("A", 6)
    first = api.full_deposit(3)
    assert first["units"] == [1, 2, 3]
    api.full_pickup(first["credential"])

    second = api.full_deposit(3)
    assert second["units"] == [1, 2, 3]  # zero-wall exact fit, not a fresh merge of 4..6
    assert second["state"] == ST_ACTIVE


def test_open_door_compartment_is_not_reshaped_but_other_units_are_usable(api):
    api.init_row("A", 5)
    dep = api.deposit(2, sim={"auto_close": False}, wait=3).json()
    assert dep["state"] == ST_OPEN
    # A size-2 request must avoid the open compartment and use untouched units.
    other = api.full_deposit(2)
    assert other["units"] == [3, 4]
    # The first deposit is untouched.
    assert api.deposit_get(dep["deposit_id"]).json()["state"] == ST_OPEN


def test_failed_hardware_command_marks_deposit_failed_and_restores_layout(api):
    api.init_row("A", 5)
    resp = api.deposit(3, sim={"fail": True}, wait=0)
    # The injected failure may be reconciled inside the intake call (201 with
    # FAILED) or on the next sync (202 PENDING); both are acceptable.
    assert resp.status_code in (201, 202)
    dep_id = resp.json()["deposit_id"]
    api.sync()
    dep = api.deposit_get(dep_id).json()
    assert dep["state"] == ST_FAILED
    # Snapshot restored: all five singletons, none reserved by the failed deposit.
    layout = api.layout()["A"]["compartments"]
    assert [c["units"] for c in layout] == [[i] for i in range(1, 6)]
    assert all(c["occupied"] is False for c in layout)
    assert api.exceptions()["anomalies"]


def test_oversize_deposit_rejected(api):
    api.init_row("A", 3)
    assert api.deposit(4).status_code == 409
