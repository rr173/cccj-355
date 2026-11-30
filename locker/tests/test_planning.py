"""Unit tests for the partition planning algorithm (no HTTP, no database)."""
from __future__ import annotations

import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from locker.planning import (
    Compartment,
    build_partition_with_targets,
    build_target_partition,
    choose_compartment,
    choose_exact_compartment,
    exact_compartment_exists,
    reshape_cost,
)  # noqa: E402


def c(start: int, end: int, empty: bool = True, reshapeable: bool = True) -> Compartment:
    return Compartment(start, end, empty, reshapeable)


def singles(n: int) -> list[Compartment]:
    return [c(i, i) for i in range(1, n + 1)]


def test_reshape_cost_merges_remove_walls():
    # Four singletons -> one size-4 compartment removes three internal walls.
    assert reshape_cost(singles(4), 1, 4) == 3


def test_reshape_cost_split_adds_walls():
    # Cutting [2,3] out of [1..4] adds back the two walls freeing units 1 and 4.
    assert reshape_cost([c(1, 4)], 2, 3) == 2
    # A genuine merge removes the shared wall between the merged compartments.
    assert reshape_cost([c(1, 1), c(2, 2)], 1, 2) == 1
    assert reshape_cost([c(i, i) for i in range(1, 5)], 1, 4) == 3
    # Carving a singleton out of a big compartment adds one freeing wall.
    assert reshape_cost([c(1, 3), c(4, 4)], 1, 1) == 1


def test_exact_fit_costs_zero_and_wins():
    compartments = [c(1, 2), c(3, 3), c(4, 4)]
    start, end, cost = choose_compartment(compartments, 2)
    assert (start, end, cost) == (1, 2, 0)
    assert exact_compartment_exists(compartments, start, end) is True


def test_minimize_changed_walls_then_smallest_start():
    compartments = [c(1, 3), c(4, 4), c(5, 5), c(6, 6)]
    # An existing singleton costs 0 and beats splitting the big compartment (1).
    assert choose_compartment(compartments, 1) == (4, 4, 0)
    # No size-2 compartment exists; every merge/split costs 1, earliest wins.
    assert choose_compartment(compartments, 2) == (1, 2, 1)
    # The big compartment is an exact size-3 match with zero adjustment.
    assert choose_compartment(compartments, 3) == (1, 3, 0)
    # Carving out of the big compartment is still a physical reshape.
    assert exact_compartment_exists(compartments, 1, 1) is False


def test_tie_prefers_smallest_start_unit():
    # All singletons: every size-2 merge costs 1, start 1 must win.
    start, end, cost = choose_compartment(singles(5), 2)
    assert (start, end, cost) == (1, 2, 1)


def test_occupied_compartments_block_reshape_but_not_unrelated_runs():
    compartments = [
        c(1, 1, empty=False, reshapeable=False),
        c(2, 2), c(3, 3), c(4, 4),
    ]
    start, end, cost = choose_compartment(compartments, 2)
    assert start == 2 and end == 3 and cost == 1


def test_open_door_marks_compartment_non_reshapeable():
    compartments = [
        c(1, 1, empty=True, reshapeable=False),  # door unconfirmed / pending open
        c(2, 2),
    ]
    assert choose_compartment(compartments, 2) is None
    assert choose_compartment(compartments, 1) == (2, 2, 0)


def test_nothing_fits_returns_none():
    assert choose_compartment(singles(3), 4) is None
    assert choose_compartment([], 1) is None


def test_build_target_partition_merges_and_splits():
    current = [c(1, 4), c(5, 5), c(6, 6)]
    partition = build_target_partition(current, 3, 5)
    # [1..4] keeps its outside portion [1,2] contiguous; [3,4,5] is the target;
    # unit 6 is untouched.
    assert partition == [[1, 2], [3, 4, 5], [6]]


def test_build_target_partition_inside_one_compartment():
    current = [c(1, 6)]
    partition = build_target_partition(current, 2, 4)
    assert partition == [[1], [2, 3, 4], [5, 6]]


def test_carving_singleton_from_big_compartment_keeps_rest_contiguous():
    current = [c(1, 3), c(4, 4), c(5, 5), c(6, 6)]
    partition = build_target_partition(current, 1, 1)
    assert partition == [[1], [2, 3], [4], [5], [6]]


def test_build_target_partition_invalid_partition_rejected():
    with pytest.raises(ValueError):
        # Gap-free cover check is delegated to validate_partition via bad input.
        from locker.schemas import validate_partition

        validate_partition([[1, 1], [3, 3]], 3)


# ---------------------------------------------------------------- migration placement
def test_exact_compartment_requires_same_size_and_ready_state():
    compartments = [c(1, 3), c(4, 4), c(5, 5, empty=True, reshapeable=False)]
    # Nothing of size 2 exists as a whole compartment: migration must not merge.
    assert choose_exact_compartment(compartments, 2) is None
    # Size 3 fits [1..3]; size 1 may only use the ready singleton 4 (5 has an
    # unconfirmed door / pending command).
    assert choose_exact_compartment(compartments, 3) == (1, 3)
    assert choose_exact_compartment(compartments, 1) == (4, 4)


def test_exact_compartment_ignores_occupied_and_picks_smallest_start():
    compartments = [
        c(1, 2, empty=False, reshapeable=False),
        c(3, 4), c(5, 6),
    ]
    # Occupied [1,2] is not available; ties go to the smallest start unit so a
    # repeated request reserves the same compartment.
    assert choose_exact_compartment(compartments, 2) == (3, 4)


def test_partition_with_multiple_targets_cuts_only_needed_walls():
    # Row of three singletons; free [1] and [3] (already singletons) -> 0 change.
    current = [c(1, 1), c(2, 2), c(3, 3)]
    partition, walls = build_partition_with_targets(current, [(1, 1), (3, 3)])
    assert partition == [[1], [2], [3]]
    assert walls == 0
    # Free [2] and [3] from one size-3 compartment: merge them into [2..3],
    # adding exactly the wall that separates unit 1 from the rest.
    current = [c(1, 3)]
    partition, walls = build_partition_with_targets(current, [(2, 3)])
    assert partition == [[1], [2, 3]]
    assert walls == 1


def test_partition_with_multiple_targets_rejects_overlaps():
    with pytest.raises(ValueError):
        build_partition_with_targets(singles(4), [(1, 2), (2, 3)])
