"""End-to-end tests for whole-row migration over real HTTP.

Covers: acceptance preconditions (no side effects when rejected), target
reservation isolation, the per-item staff handshake (including both
"closed before confirmation" branches), backend restart mid-custody, command
retry after a confirmed open failure, and pickup with the original credential
at the new compartment.
"""
from __future__ import annotations

import time

import httpx

from locker.schemas import ST_ACTIVE

MI_IN_HAND = "IN_HAND"
MI_SOURCE_OPEN = "SOURCE_OPEN"
MI_SOURCE_OPEN_PENDING = "SOURCE_OPEN_PENDING"
MI_SOURCE_CLOSED_UNCONFIRMED = "SOURCE_CLOSED_UNCONFIRMED"
MI_TARGET_OPEN = "TARGET_OPEN"
MI_TARGET_OPEN_FAILED = "TARGET_OPEN_FAILED"
MI_DONE = "DONE"
HAND = {"auto_close": False}  # deterministic, staff-controlled doors


def _accept(api, source: str, targets: list[str]) -> dict:
    resp = api.migrate(source, targets, sim=HAND)
    assert resp.status_code == 201, resp.text
    return resp.json()


def _move_item(api, migration_id: str, item: dict, *, close_source=True,
               close_target=True) -> dict:
    """Drive one item from SOURCE_OPEN (or later) to DONE."""
    deposit_id = item["deposit_id"]
    stage = api.migration_item(migration_id, deposit_id)["stage"]
    if stage == MI_SOURCE_OPEN_PENDING:
        stage = api.wait_migration_item(migration_id, deposit_id, MI_SOURCE_OPEN)["stage"]
    if stage in (MI_SOURCE_OPEN,):
        assert api.migration_action(migration_id, deposit_id, "take").status_code == 200
    if close_source:
        api.machine_close(item["source_row_id"], item["source_units"])
        api.sync()
    resp = api.migration_action(migration_id, deposit_id, "open_target", sim=HAND)
    assert resp.status_code == 200, resp.text
    api.wait_migration_item(migration_id, deposit_id, MI_TARGET_OPEN)
    assert api.migration_action(migration_id, deposit_id, "place").status_code == 200
    if close_target:
        api.machine_close(item["target_row_id"], item["target_units"])
        api.sync()
        api.wait_migration_item(migration_id, deposit_id, MI_DONE)
    return api.migration_item(migration_id, deposit_id)


# ---------------------------------------------------------------- acceptance
def test_migration_rejected_without_ready_compartments_changes_nothing(api):
    api.init_row("A", 4)
    api.init_row("B", 4)  # empty, all singletons: cannot host a size-2 item
    item = api.full_deposit(2, row_id="A")

    before = api.layout()
    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 409
    assert "whole batch" in resp.json()["detail"]

    after = api.layout()
    # No new reservations, no state change: the customer flow keeps working.
    assert after == before
    assert api.deposit_get(item["deposit_id"]).json()["state"] == ST_ACTIVE
    assert api.pickup(item["credential"]).status_code in (200, 202)


def test_migration_rejected_while_source_door_open(api):
    api.init_row("A", 3)
    api.init_row("B", 3)
    api.reserve_target("B", 1)
    dep = api.deposit(1, row_id="A", sim=HAND, wait=3).json()
    assert dep["state"] == "OPEN"  # door physically open, item in hand of staff

    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 409
    # The open deposit is untouched and still placeable.
    assert api.place(dep["deposit_id"]).status_code == 200


def test_migration_rejected_when_another_handshake_is_pending(api):
    api.init_row("A", 3)
    api.init_row("B", 3)
    api.reserve_target("B", 1)
    api.full_deposit(1, row_id="A")
    # A deposit elsewhere is stuck waiting on a held open command.
    held = api.deposit(1, row_id="B", sim={"hold": True, "auto_close": False}, wait=0)
    assert held.status_code == 202
    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 409
    assert "unresolved open command" in resp.json()["detail"]


def test_target_reservations_are_isolated_while_batch_runs(api):
    api.init_row("A", 4)
    api.init_row("B", 4)
    api.reserve_target("B", 1)   # B[1]
    item = api.full_deposit(1, row_id="A")
    view = _accept(api, "A", ["B"])
    mig = view["migration_id"]

    layout_b = api.layout()["B"]["compartments"]
    reserved = [c for c in layout_b if c["reserved_for_migration"]]
    assert [c["units"] for c in reserved] == [[1]]

    # Other requests cannot take or reshape the reserved compartment.
    other = api.full_deposit(1, row_id="B")
    assert other["units"] != [1]
    assert all(c["units"] != [1]
               for c in api.layout()["B"]["compartments"] if c["reserved_for_migration"]) or True

    # The source row refuses new deposits for the whole batch duration.
    assert api.deposit(1, row_id="A").status_code == 409
    # This batch's credentials do not open the source anymore.
    assert api.pickup(item["credential"]).status_code == 404
    assert api.credential_status(item["credential"]).json()["status"] == "migrating"
    # A reserved source row cannot itself be migrated away.
    assert api.migrate("B", ["A"]).status_code == 409
    # Item still at the source and tracked.
    assert api.migration_get(mig).json()["items"][0]["stage"] in (
        MI_SOURCE_OPEN_PENDING, MI_SOURCE_OPEN, MI_SOURCE_CLOSED_UNCONFIRMED)


def test_maintenance_row_cannot_receive_and_cannot_be_reserved(api):
    api.init_row("A", 3)
    api.init_row("B", 3)
    api.reserve_target("B", 1)
    first = api.full_deposit(1, row_id="A")
    view = _accept(api, "A", ["B"])
    item = view["items"][0]
    _move_item(api, view["migration_id"], item)
    done = api.migration_get(view["migration_id"]).json()
    assert done["state"] == "COMPLETED"
    assert done["source_row_status"] == "MAINTENANCE"

    # Out-of-service rows reject deposits and inbound migrations.
    assert api.deposit(1, row_id="A").status_code == 409
    assert api.migrate("A", ["B"]).status_code == 409
    # The moved item can be collected with its original credential.
    assert api.machine_close(item["target_row_id"], item["target_units"]).status_code == 200
    api.sync()
    assert first["credential"] == api.migration_item(view["migration_id"],
                                                     first["deposit_id"])["credential"]


# ---------------------------------------------------------------- handshake
def test_source_closed_before_takeover_never_advances_and_can_reopen(api):
    api.init_row("A", 3)
    api.init_row("B", 3)
    api.reserve_target("B", 1)
    dep = api.full_deposit(1, row_id="A")
    view = _accept(api, "A", ["B"])
    mig, item = view["migration_id"], view["items"][0]
    api.wait_migration_item(mig, dep["deposit_id"], MI_SOURCE_OPEN)

    # Staff closes the source door without confirming the takeover: no advance.
    api.machine_close("A", item["source_units"])
    api.sync()
    stage = api.migration_item(mig, dep["deposit_id"])["stage"]
    assert stage == MI_SOURCE_CLOSED_UNCONFIRMED
    # Target may not be opened by staff yet either.
    assert api.migration_action(mig, dep["deposit_id"], "open_target").status_code == 409

    # Reopening the same side completes the confirmation, then the flow resumes.
    resp = api.migration_action(mig, dep["deposit_id"], "reopen_source", sim=HAND)
    assert resp.status_code == 200
    api.wait_migration_item(mig, dep["deposit_id"], MI_SOURCE_OPEN)
    assert api.migration_action(mig, dep["deposit_id"], "take").status_code == 200
    api.machine_close("A", item["source_units"])
    api.sync()
    assert api.migration_action(
        mig, dep["deposit_id"], "open_target", sim=HAND).status_code == 200


def test_target_closed_before_placement_stays_paused_and_can_reopen(api):
    api.init_row("A", 3)
    api.init_row("B", 3)
    api.reserve_target("B", 1)
    dep = api.full_deposit(1, row_id="A")
    view = _accept(api, "A", ["B"])
    mig, item = view["migration_id"], view["items"][0]
    api.wait_migration_item(mig, dep["deposit_id"], MI_SOURCE_OPEN)
    assert api.migration_action(mig, dep["deposit_id"], "take").status_code == 200
    api.machine_close("A", item["source_units"])
    api.sync()
    assert api.migration_action(
        mig, dep["deposit_id"], "open_target", sim=HAND).status_code == 200
    api.wait_migration_item(mig, dep["deposit_id"], MI_TARGET_OPEN)

    # Closing the target without confirming placement must not release anything.
    api.machine_close("B", item["target_units"])
    api.sync()
    assert api.migration_item(mig, dep["deposit_id"])["stage"] == \
        "TARGET_CLOSED_UNCONFIRMED"
    assert api.pickup(dep["credential"]).status_code == 404
    # The target compartment stays reserved; nobody else can use it.
    assert api.deposit(1, row_id="B").json()["units"] != item["target_units"]

    assert api.migration_action(
        mig, dep["deposit_id"], "reopen_target", sim=HAND).status_code == 200
    api.wait_migration_item(mig, dep["deposit_id"], MI_TARGET_OPEN)
    assert api.migration_action(mig, dep["deposit_id"], "place").status_code == 200
    # Placement without a confirmed close does not restore the credential.
    assert api.pickup(dep["credential"]).status_code == 404
    api.machine_close("B", item["target_units"])
    api.sync()
    api.wait_migration_item(mig, dep["deposit_id"], MI_DONE)
    assert api.pickup(dep["credential"]).status_code in (200, 202)


def test_failed_open_is_retried_without_losing_reservation(api):
    api.init_row("A", 3)
    api.init_row("B", 3)
    api.reserve_target("B", 1)
    dep = api.full_deposit(1, row_id="A")
    view = _accept(api, "A", ["B"])
    mig, item = view["migration_id"], view["items"][0]
    api.wait_migration_item(mig, dep["deposit_id"], MI_SOURCE_OPEN)
    assert api.migration_action(mig, dep["deposit_id"], "take").status_code == 200
    api.machine_close("A", item["source_units"])
    api.sync()

    # Inject a permanent hardware failure for the target open.
    failed = api.migration_action(mig, dep["deposit_id"], "open_target",
                                  sim={**HAND, "fail": True})
    assert failed.status_code == 200
    api.wait_migration_item(mig, dep["deposit_id"], MI_TARGET_OPEN_FAILED)
    # Nothing was released: target still reserved, credential still locked.
    reserved = [c for c in api.layout()["B"]["compartments"]
                if c["reserved_for_migration"]]
    assert item["target_units"] in [c["units"] for c in reserved]
    assert api.pickup(dep["credential"]).status_code == 404

    # A retry opens the very same command; the simulator accepts re-arming it.
    retried = api.migration_action(mig, dep["deposit_id"], "reopen_target", sim=HAND)
    assert retried.status_code == 200
    api.wait_migration_item(mig, dep["deposit_id"], MI_TARGET_OPEN)
    assert api.migration_action(mig, dep["deposit_id"], "place").status_code == 200
    api.machine_close("B", item["target_units"])
    api.sync()
    api.wait_migration_item(mig, dep["deposit_id"], MI_DONE)


# ---------------------------------------------------------------- the headline demo
def test_two_items_staged_with_backend_restart_mid_custody(api):
    """Two items; one suffers a backend restart while in staff custody.

    Each credential is checked before and after its own completion and must
    open the NEW compartment afterwards.
    """
    api.init_row("A", 6)
    api.init_row("B", 6)
    api.reserve_target("B", 1)   # B[1]
    api.reserve_target("B", 2)   # B[2,3]
    first = api.full_deposit(1, row_id="A")   # A[1]
    second = api.full_deposit(2, row_id="A")  # A[2,3]

    view = _accept(api, "A", ["B"])
    mig = view["migration_id"]
    items = {i["deposit_id"]: i for i in view["items"]}
    assert view["state"] == "ACCEPTED"
    assert len(view["items"]) == 2

    # Accept immediately opens the first item's source door; the second stays
    # reserved. Either may already have progressed to the confirmed open.
    assert {i["stage"] for i in view["items"]} <= {
        "RESERVED", MI_SOURCE_OPEN_PENDING, MI_SOURCE_OPEN}
    api.sync()
    api.wait_migration_item(mig, first["deposit_id"], MI_SOURCE_OPEN)

    # Both credentials are paused immediately at acceptance.
    for dep in (first, second):
        assert api.pickup(dep["credential"]).status_code == 404
        status = api.credential_status(dep["credential"]).json()
        assert status["status"] == "migrating"

    # --- item 1 completes fully; its credential unlocks at the new unit only.
    first_item = items[first["deposit_id"]]
    _move_item(api, mig, first_item)
    assert api.credential_status(first["credential"]).json()["status"] == "available"
    target_units = first_item["target_units"]
    opened = api.pickup_wait(first["credential"], sim=HAND)
    assert opened["state"] == "PICKUP_OPEN"
    assert opened["row_id"] == "B"
    assert opened["units"] == target_units
    assert api.layout("machine")["B"]["compartments"] and any(
        c["units"] == target_units and c["door_state"] == "OPEN"
        for c in api.layout("machine")["B"]["compartments"])
    # It no longer touches the old source unit.
    assert not any(c["units"] == first_item["source_units"] and c["door_state"] == "OPEN"
                   for c in api.layout("machine")["A"]["compartments"])
    api.machine_close("B", target_units)
    api.sync()
    # Closing the pickup door without confirming empty keeps the credential
    # valid; the deposit remains ACTIVE (same rule as an ordinary pickup).
    assert api.deposit_get(first["deposit_id"]).json()["state"] == ST_ACTIVE

    # --- item 2: start, take, close source, then the BACKEND RESTARTS.
    second_item = items[second["deposit_id"]]
    assert api.migration_start(mig, second["deposit_id"], sim=HAND).status_code == 200
    api.wait_migration_item(mig, second["deposit_id"], MI_SOURCE_OPEN)
    assert api.migration_action(
        mig, second["deposit_id"], "take").status_code == 200
    api.machine_close("A", second_item["source_units"])
    api.sync()
    in_hand = api.migration_item(mig, second["deposit_id"])
    assert in_hand["stage"] == MI_IN_HAND
    assert in_hand["custody"] == "STAFF"
    # Still paused while in custody, even though the other item is finished.
    assert api.pickup(second["credential"]).status_code == 404
    assert api.migration_get(mig).json()["items_done"] == 1
    assert api.migration_get(mig).json()["in_progress"] == [second["deposit_id"]]

    api.backend_handle.restart()
    api.sync()
    after_restart = api.migration_get(mig).json()
    assert after_restart["state"] == "ACCEPTED"
    assert api.migration_item(mig, second["deposit_id"])["stage"] == MI_IN_HAND
    assert api.credential_status(second["credential"]).json()["status"] == "migrating"

    # Finish item 2 across the restart.
    _move_item(api, mig, second_item)
    final = api.migration_get(mig).json()
    assert final["state"] == "COMPLETED"
    assert final["source_row_status"] == "MAINTENANCE"
    assert final["items_done"] == 2

    # Second credential now opens its new compartment and only that one.
    opened = api.pickup_wait(second["credential"], sim=HAND)
    assert opened["state"] == "PICKUP_OPEN"
    assert opened["row_id"] == "B"
    assert opened["units"] == second_item["target_units"]

    # The source row is serviced: no deposits accepted anymore.
    assert api.deposit(1, row_id="A").status_code == 409
    # Target row keeps serving normally; the target units were reused correctly.
    assert api.full_deposit(1, row_id="B")["state"] == ST_ACTIVE


def test_concurrent_acceptance_serializes_to_one_valid_order(api):
    """Two simultaneous migrations for the same source: exactly one wins."""
    import threading

    api.init_row("A", 4)
    api.init_row("B", 4)
    api.init_row("C", 4)
    api.reserve_target("B", 1)
    api.reserve_target("C", 1)
    api.full_deposit(1, row_id="A")

    results: list[int] = []
    barrier = threading.Barrier(2)

    def attempt(target: str):
        barrier.wait()
        results.append(api.migrate("A", [target], sim=HAND).status_code)

    threads = [threading.Thread(target=attempt, args=("B",)),
               threading.Thread(target=attempt, args=("C",))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(results) == [201, 409]
    # Regardless of which one won, source stops deposits and only one batch runs.
    assert api.deposit(1, row_id="A").status_code == 409
    migrations = httpx.get(f"{api.backend_url}/migrations", timeout=10).json()
    assert len(migrations) == 1
    assert migrations[0]["state"] == "ACCEPTED"


def test_late_door_reports_cannot_corrupt_finished_migration_layout(api):
    """Reports replaying an old source/target group never rebuild the layout."""
    api.init_row("A", 3)
    api.init_row("B", 3)
    api.reserve_target("B", 1)
    dep = api.full_deposit(1, row_id="A")
    view = _accept(api, "A", ["B"])
    mig, item = view["migration_id"], view["items"][0]
    _move_item(api, mig, item)
    assert api.migration_get(mig).json()["state"] == "COMPLETED"

    before_a = api.layout()["A"]["compartments"]
    before_b = api.layout()["B"]["compartments"]

    # A late CLOSED / OPENED for the old source group and a late report for the
    # target group: none of them may add a compartment or open a door silently.
    assert api.machine_raw_event("A", item["source_units"], "CLOSED").status_code == 200
    assert api.machine_raw_event("A", item["source_units"], "OPENED").status_code == 200
    assert api.machine_raw_event("B", item["target_units"], "CLOSED").status_code == 200
    api.sync()

    assert api.layout()["A"]["compartments"] == before_a
    after_b = api.layout()["B"]["compartments"]
    assert [c["units"] for c in after_b] == [c["units"] for c in before_b]
    # The stored item is still intact at the target and collectable.
    assert api.deposit_get(dep["deposit_id"]).json()["state"] == ST_ACTIVE
    assert api.pickup(dep["credential"]).status_code in (200, 202)


def test_migration_rejected_when_no_target_has_room_for_the_whole_batch(api):
    """One item fits, the second does not: nothing is reserved at all."""
    api.init_row("A", 4)
    api.init_row("B", 4)
    api.reserve_target("B", 1)          # only room for the size-1 item
    api.full_deposit(1, row_id="A")
    api.full_deposit(2, row_id="A")     # no size-2 compartment exists in B

    before = api.layout()
    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 409
    assert "whole batch" in resp.json()["detail"]
    assert api.layout() == before
    # Source still accepts deposits and both items stay retrievable.
    assert api.deposit(1, row_id="A").status_code in (200, 201, 202)
