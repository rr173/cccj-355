"""End-to-end tests for exhibition group luggage quota (寄物额度).

The organiser submits the rows they may use, a claim deadline, and one
required compartment size per piece. Acceptance must guarantee that *every*
piece can be stored simultaneously in an existing, exactly-sized, ready
compartment of the named rows - otherwise nothing is accepted. Acceptance
returns a reservation id plus a per-piece claim code and opens no door.

Ordinary deposits and maintenance migrations keep working but may never
displace committed quota. Staff start each piece with its claim code and a
request id; re-sending the same request id returns the same deposit record,
and the ordinary intake handshake then issues the pickup credential.
"""
from __future__ import annotations

import time

import httpx

from locker.schemas import ST_ACTIVE, ST_CLOSED_NO_ITEM

HAND = {"auto_close": False}


def _wait_state(api, deposit_id: str, states, timeout: float = 5.0) -> dict:
    deadline = time.time() + timeout
    view = api.deposit_get(deposit_id).json()
    while view["state"] not in states and time.time() < deadline:
        api.sync()
        view = api.deposit_get(deposit_id).json()
    return view


def _ready_size2(api, row_id: str, count: int, fillers: int = 2) -> list[list[int]]:
    """Create `count` separate exact-size-2 empty compartments reliably.

    `fillers` size-1 deposits are opened first so the size-2 targets start at
    a known offset; every deposit is retrieved at the end, leaving the size-2
    ranges as distinct ready compartments and the fillers' singletons free.
    """
    filler_deps = [api.full_deposit(1, row_id=row_id) for _ in range(fillers)]
    targets = [api.full_deposit(2, row_id=row_id) for _ in range(count)]
    for target in targets:
        api.full_pickup(target["credential"])
    for filler in filler_deps:
        api.full_pickup(filler["credential"])
    return [t["units"] for t in targets]


def _make_size2(api, row_id: str, count: int) -> list[list[int]]:
    """Leave `count` size-2 compartments on a row that already has occupants.

    On a partly occupied singleton row these land on consecutive exact-size
    pairs; all deposits are retrieved at the end.
    """
    deps = [api.full_deposit(2, row_id=row_id) for _ in range(count)]
    for dep in deps:
        api.full_pickup(dep["credential"])
    return [dep["units"] for dep in deps]


def _claim(api, reservation: dict, item_index: int, request_id: str,
           sim=None) -> tuple[int, dict]:
    item = reservation["items"][item_index]
    resp = api.group_start(reservation["reservation_id"], item["claim_code"],
                           request_id, sim=sim if sim is not None else HAND)
    return resp.status_code, resp.json()


def _finish_claim(api, deposit: dict) -> dict:
    """Complete the ordinary staff intake handshake for a started claim."""
    view = _wait_state(api, deposit["deposit_id"], {"OPEN"})
    assert view["state"] == "OPEN", view
    assert api.place(deposit["deposit_id"]).status_code == 200
    assert api.machine_close(view["row_id"], view["units"]).status_code == 200
    api.sync()
    done = api.deposit_get(deposit["deposit_id"]).json()
    assert done["state"] == ST_ACTIVE, done
    assert done["credential"]
    return done


def _open_commands(api) -> list[dict]:
    return [r for r in api.machine_requests() if r["kind"] == "open"]


# ---------------------------------------------------------------- acceptance
def test_acceptance_requires_every_item_to_fit_and_opens_no_door(api):
    api.init_row("A", 8)
    _ready_size2(api, "A", 1)                 # one ready size-2 compartment
    before = api.layout()
    commands_before = len(api.machine_requests())
    resp = api.group_reservation(["A"], [("g1", 2), ("g2", 2)], deadline=600)
    assert resp.status_code == 409, resp.text
    assert api.layout() == before
    assert len(api.machine_requests()) == commands_before

    resp = api.group_reservation(["A"], [("g1", 2)], deadline=600)
    assert resp.status_code == 201, resp.text
    assert len(api.machine_requests()) == commands_before
    view = resp.json()
    assert view["state"] == "ACTIVE"
    assert view["items_total"] == 1
    item = view["items"][0]
    assert item["item_ref"] == "g1" and item["size"] == 2
    assert item["claim_code"] and item["state"] == "UNCLAIMED"


def test_reservation_query_distinguishes_item_states(api):
    api.init_row("A", 10)
    _ready_size2(api, "A", 2)
    resp = api.group_reservation(["A"], [("a", 2), ("b", 2)], deadline=600)
    assert resp.status_code == 201, resp.text
    rsv = resp.json()
    rid = rsv["reservation_id"]

    unclaimed = api.group_get(rid).json()
    assert [i["state"] for i in unclaimed["items"]] == ["UNCLAIMED", "UNCLAIMED"]
    assert api.group_item(rid, rsv["items"][0]["claim_code"]).json()["state"] == \
        "UNCLAIMED"

    code, started = _claim(api, rsv, 0, "req-a")
    assert code == 201, started
    view = api.group_get(rid).json()
    assert view["items"][0]["state"] == "STARTING"
    assert view["items"][0]["deposit_state"] in ("WAIT_OPEN", "OPEN")
    assert view["items"][1]["state"] == "UNCLAIMED"

    stored = _finish_claim(api, started)
    view = api.group_get(rid).json()
    assert view["items"][0]["state"] == "STORED"
    assert view["items"][0]["credential"] == stored["credential"]
    assert view["items"][1]["state"] == "UNCLAIMED"

    pickup = api.pickup_wait(stored["credential"], sim=HAND)
    assert pickup["state"] == "PICKUP_OPEN"
    assert pickup["units"] == started["units"]


def test_cancelled_reservation_marks_unstarted_items_invalid(api):
    api.init_row("A", 8)
    _ready_size2(api, "A", 2)
    rsv = api.group_reservation(["A"], [("a", 2), ("b", 2)], deadline=600).json()
    assert api.group_cancel(rsv["reservation_id"]).status_code == 200
    view = api.group_get(rsv["reservation_id"]).json()
    assert view["state"] == "CANCELLED"
    assert [i["state"] for i in view["items"]] == ["INVALID", "INVALID"]
    assert api.group_start(rsv["reservation_id"], view["items"][0]["claim_code"],
                           "late").status_code == 409


def test_deadline_expiry_releases_only_unstarted_items(api):
    api.init_row("A", 8)
    _ready_size2(api, "A", 2)
    rsv = api.group_reservation(["A"], [("a", 2), ("b", 2)],
                                deadline=0.5).json()
    rid = rsv["reservation_id"]
    code, started = _claim(api, rsv, 0, "req-a")
    assert code == 201, started

    time.sleep(0.7)
    api.sync()
    view = api.group_get(rid).json()
    assert view["state"] == "EXPIRED"
    assert view["items"][0]["state"] == "STARTING"
    assert view["items"][1]["state"] == "INVALID"
    assert api.group_start(rid, view["items"][1]["claim_code"],
                           "late").status_code == 409

    done = _finish_claim(api, started)
    assert done["state"] == ST_ACTIVE


# ---------------------------------------------------------------- claims
def test_claim_is_idempotent_by_request_id_and_single_start(api):
    api.init_row("A", 6)
    _ready_size2(api, "A", 1)
    rsv = api.group_reservation(["A"], [("a", 2)], deadline=600).json()
    code, first = _claim(api, rsv, 0, "req-1")
    assert code == 201, first
    opens_before = len(_open_commands(api))
    code2, replay = _claim(api, rsv, 0, "req-1")
    assert code2 == 200 and replay["deposit_id"] == first["deposit_id"]
    assert len(_open_commands(api)) == opens_before
    assert api.group_start(rsv["reservation_id"], rsv["items"][0]["claim_code"],
                           "req-2", sim=HAND).status_code == 409


def test_claim_reusable_after_confirmed_empty_close(api):
    api.init_row("A", 6)
    _ready_size2(api, "A", 1)
    rsv = api.group_reservation(["A"], [("a", 2)], deadline=600).json()
    code, started = _claim(api, rsv, 0, "req-1")
    assert code == 201
    view = _wait_state(api, started["deposit_id"], {"OPEN"})
    assert view["state"] == "OPEN"
    api.machine_close(started["row_id"], started["units"])
    api.sync()
    assert api.deposit_get(started["deposit_id"]).json()["state"] == ST_CLOSED_NO_ITEM
    item = api.group_get(rsv["reservation_id"]).json()["items"][0]
    assert item["state"] == "UNCLAIMED"
    code2, again = _claim(api, rsv, 0, "req-2")
    assert code2 == 201, again
    assert again["deposit_id"] != started["deposit_id"]
    assert again["units"] == started["units"]


def test_reservation_end_does_not_free_started_intake(api):
    """Cancelling or expiring must not release a live claim's compartment."""
    api.init_row("A", 8)
    _ready_size2(api, "A", 2)
    rsv = api.group_reservation(["A"], [("a", 2), ("b", 2)],
                              deadline=600).json()
    rid = rsv["reservation_id"]
    code, started = _claim(api, rsv, 0, "req-1")
    assert code == 201, started
    assert api.group_cancel(rid).status_code == 200
    view = api.group_get(rid).json()
    assert view["state"] == "CANCELLED"
    assert view["items"][0]["state"] == "STARTING"
    assert view["items"][1]["state"] == "INVALID"
    # The live claim keeps its compartment and can still complete normally.
    item = api.group_item(rid, rsv["items"][0]["claim_code"]).json()
    assert item["state"] == "STARTING"
    done = _finish_claim(api, started)
    assert done["state"] == ST_ACTIVE
    assert done["credential"]


def test_claim_after_expiry_is_refused_but_stored_piece_stays(api):
    api.init_row("A", 8)
    _ready_size2(api, "A", 2)
    rsv = api.group_reservation(["A"], [("a", 2), ("b", 2)], deadline=0.4).json()
    rid = rsv["reservation_id"]
    code, started = _claim(api, rsv, 0, "req-1")
    assert code == 201, started
    _finish_claim(api, started)                       # stored before the deadline
    time.sleep(0.6)
    api.sync()
    view = api.group_get(rid).json()
    assert view["state"] == "EXPIRED"
    assert view["items"][0]["state"] == "STORED"
    assert view["items"][1]["state"] == "INVALID"
    # The stored piece is ordinary luggage despite the reservation expiring.
    assert api.deposit_get(started["deposit_id"]).json()["state"] == ST_ACTIVE
    assert api.pickup_wait(
        view["items"][0]["credential"], sim=HAND)["state"] == "PICKUP_OPEN"


def test_two_claims_overlap_and_survive_backend_restart(api):
    api.init_row("A", 14)
    # Four separate ready size-2 shapes for two two-piece reservations.
    _ready_size2(api, "A", 4)
    first = api.group_reservation(["A"], [("x", 2), ("y", 2)], deadline=600).json()
    second = api.group_reservation(["A"], [("p", 2), ("q", 2)], deadline=600).json()

    code1, d1 = _claim(api, first, 0, "r1")
    assert code1 == 201, d1
    code2, d2 = _claim(api, second, 0, "r2")
    assert code2 == 201, d2
    assert d1["units"] != d2["units"]

    third = api.group_reservation(["A"], [("z", 2)], deadline=600)
    assert third.status_code == 409, third.text

    api.backend_handle.restart()
    api.sync()
    code3, replay = _claim(api, first, 0, "r1")
    assert code3 == 200 and replay["deposit_id"] == d1["deposit_id"]
    assert replay["state"] in ("WAIT_OPEN", "OPEN")

    _finish_claim(api, replay)
    _finish_claim(api, d2)
    assert api.group_get(first["reservation_id"]).json()["items"][0]["state"] == "STORED"
    assert api.group_get(second["reservation_id"]).json()["items"][0]["state"] == "STORED"


# ---------------------------------------------------------------- public traffic
def test_public_deposit_cannot_displace_quota(api):
    api.init_row("A", 8)
    _ready_size2(api, "A", 2)                  # [3,4] and [5,6]
    rsv = api.group_reservation(["A"], [("a", 2), ("b", 2)], deadline=600).json()
    # Exactly two free size-2 fits remain: [1,2] and [7,8].
    assert api.full_deposit(2, row_id="A")["units"] == [1, 2]
    resp = api.deposit(2, row_id="A", wait=3, sim=HAND)
    assert resp.status_code in (200, 201), resp.text
    assert resp.json()["units"] == [7, 8]
    # No untouched run is left: a further size-2 would have to take one of the
    # promised compartments and is refused.
    final = api.deposit(2, row_id="A", wait=0)
    assert final.status_code == 409, final.text
    # Quota still has both promised compartments intact.
    assert sorted(_ready_units(api)) >= [[3, 4], [5, 6]]
    code, started = _claim(api, rsv, 0, "q1")
    assert code == 201, started
    assert started["size"] == 2


def _ready_units(api, row_id: str = "A") -> list[list[int]]:
    return [c["units"] for c in api.layout()[row_id]["compartments"]
            if not c["occupied"] and c["door_state"] == "CLOSED"]


def test_public_deposit_uses_original_order_among_quota_safe_plans(api):
    """Legacy order is kept, skipping only plans that would eat quota."""
    api.init_row("A", 10)
    _ready_size2(api, "A", 2)   # [3,4] and [5,6]; [1],[2] and [7..10] are free
    # Quota needs BOTH size-2 compartments, so both zero-cost existing picks
    # are unsafe. The legacy order then tries the cost-1 merge [1,2], which is
    # safe because it only touches untouched singletons.
    rsv = api.group_reservation(["A"], [("g", 2), ("h", 2)],
                                deadline=600).json()
    dep = api.full_deposit(2, row_id="A")
    assert dep["units"] == [1, 2], dep
    # Claims still find the two promised exact-size compartments.
    for index, request_id in ((0, "g1"), (1, "h1")):
        code, started = _claim(api, rsv, index, request_id)
        assert code == 201, started
        assert started["units"] in ([3, 4], [5, 6])


def test_public_deposit_refused_when_no_safe_plan_remains(api):
    """With every alternative consuming quota, the public request is refused."""
    api.init_row("A", 6)
    # Occupy [1], then leave the promised compartments [2,3] and [4,5] ready;
    # only [6] stays free, so no size-2 plan can avoid the quota pair.
    holder = api.full_deposit(1, row_id="A")
    _make_size2(api, "A", 2)          # [2,3] and [4,5]
    rsv = api.group_reservation(["A"], [("g", 2), ("h", 2)],
                                deadline=600).json()
    assert api.deposit(2, row_id="A", wait=0).status_code == 409
    # A size-1 request merely needs the free singleton [6].
    assert api.deposit(1, row_id="A", wait=3).status_code in (200, 201)
    # Quota is still intact and claimable.
    code, started = _claim(api, rsv, 0, "g1")
    assert code == 201, started
    assert holder["units"] == [1]


# ---------------------------------------------------------------- reshape interactions
def test_unconfirmed_reshape_units_do_not_count_and_untouched_ones_do(api):
    api.init_row("A", 8)                                     # all singletons
    # Hold a customer reshape that would merge [1,2] into a size-2 space.
    resp = api.deposit(2, row_id="A", sim={"hold": True, "auto_close": False},
                       wait=0)
    assert resp.status_code == 202, resp.text
    assert resp.json()["state"] == "RESHAPE_PENDING"
    # The pending reshape's target shape must not be counted; there is no
    # other size-2 compartment, so a size-2 promise is refused.
    assert api.group_reservation(["A"], [("a", 2)], deadline=600).status_code == 409
    # The untouched singletons 3..8 keep their shape and still count as
    # exact-size-1 compartments.
    ok = api.group_reservation(["A"], [("c", 1), ("d", 1)], deadline=600)
    assert ok.status_code == 201, ok.text


# ---------------------------------------------------------------- migrations
def test_migration_rejected_when_it_would_break_quota(api):
    api.init_row("A", 6)
    api.init_row("B", 4)
    # B has exactly one ready size-2 compartment, which is the only place the
    # quota can be honoured. A size-2 item would have to land there.
    target = api.full_deposit(2, row_id="B")
    api.full_pickup(target["credential"])
    api.full_deposit(1, row_id="B")                 # occupy the spare singleton
    item = api.full_deposit(2, row_id="A")
    rsv = api.group_reservation(["B"], [("g", 2)], deadline=600).json()
    before = api.layout()
    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 409, resp.text
    assert api.layout() == before
    assert api.deposit_get(item["deposit_id"]).json()["state"] == ST_ACTIVE
    assert api.group_get(rsv["reservation_id"]).json()["state"] == "ACTIVE"


def test_migration_accepted_when_alternative_slot_keeps_quota(api):
    api.init_row("A", 6)
    api.init_row("B", 10)
    _ready_size2(api, "B", 2)   # two ready size-2 shapes
    item = api.full_deposit(2, row_id="A")
    # Quota needs one size-2 space; the migration item can take the other one.
    rsv = api.group_reservation(["B"], [("g", 2)], deadline=600).json()
    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 201, resp.text
    mig = resp.json()
    target = mig["items"][0]["target_units"]
    assert len(target) == 2, target
    _move(api, mig["migration_id"], mig["items"][0])
    final = api.migration_get(mig["migration_id"]).json()
    assert final["state"] == "COMPLETED"
    assert api.group_get(rsv["reservation_id"]).json()["state"] == "ACTIVE"
    code, started = _claim(api, rsv, 0, "g1")
    assert code == 201, started
    assert started["units"] != target


def test_migration_withdraws_source_row_quota(api):
    api.init_row("A", 6)
    api.init_row("B", 8)
    _ready_size2(api, "B", 1)
    _ready_size2(api, "B", 1, fillers=1)
    # A holds one stored item to relocate; its quota names both A and B, so it
    # survives A leaving service via B's ready size-2 compartments.
    item = api.full_deposit(1, row_id="A")
    rsv = api.group_reservation(["A", "B"], [("g", 2)], deadline=600).json()
    resp = api.migrate("A", ["B"], sim=HAND)
    assert resp.status_code == 201, resp.text
    mig = resp.json()
    assert api.group_get(rsv["reservation_id"]).json()["state"] == "ACTIVE"
    _move(api, mig["migration_id"], mig["items"][0])
    assert api.migration_get(mig["migration_id"]).json()["state"] == "COMPLETED"
    # A is now MAINTENANCE and can no longer host quota; the promise lives on
    # in B, where the claim is actually placed.
    assert api.deposit(1, row_id="A").status_code == 409
    assert api.group_get(rsv["reservation_id"]).json()["state"] == "ACTIVE"
    code, started = _claim(api, rsv, 0, "g1")
    assert code == 201, started
    assert started["row_id"] == "B"


def _move(api, migration_id: str, item: dict) -> None:
    if api.migration_item(migration_id, item["deposit_id"])["stage"] == \
            "SOURCE_OPEN_PENDING":
        api.wait_migration_item(migration_id, item["deposit_id"], "SOURCE_OPEN")
    if api.migration_item(migration_id, item["deposit_id"])["stage"] == "SOURCE_OPEN":
        assert api.migration_action(migration_id, item["deposit_id"],
                                    "take").status_code == 200
    api.machine_close(item["source_row_id"], item["source_units"])
    api.sync()
    assert api.migration_action(migration_id, item["deposit_id"],
                                "open_target", sim=HAND).status_code == 200
    api.wait_migration_item(migration_id, item["deposit_id"], "TARGET_OPEN")
    assert api.migration_action(migration_id, item["deposit_id"],
                                "place").status_code == 200
    api.machine_close(item["target_row_id"], item["target_units"])
    api.sync()
    api.wait_migration_item(migration_id, item["deposit_id"], "DONE")


# ---------------------------------------------------------------- concurrency
def test_concurrent_public_deposit_and_acceptance_serialize(api):
    import threading

    api.init_row("A", 10)
    _ready_size2(api, "A", 2)
    jobs = [
        lambda: api.group_reservation(["A"], [("g", 2)], deadline=600),
        lambda: api.deposit(2, row_id="A", wait=0),
        lambda: api.group_reservation(["A"], [("h", 1)], deadline=600),
    ]
    results: list[httpx.Response] = []
    barrier = threading.Barrier(len(jobs))

    def run(job):
        barrier.wait()
        results.append(job())

    threads = [threading.Thread(target=run, args=(j,)) for j in jobs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    accepted = [r for r in results if r.status_code == 201]
    assert accepted
    for resp in results:
        assert resp.status_code in (200, 201, 202, 409), resp.text
    for resp in accepted:
        body = resp.json()
        if "reservation_id" in body:
            assert body["state"] == "ACTIVE"
