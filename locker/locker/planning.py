"""Pure planning logic: compartment selection and partition-wall change cost.

A row is units 1..N. A compartment is a contiguous [start, end] range. The
current layout is a partition of the row. Internal partition walls are the unit
boundaries inside a compartment; changing a wall means either removing it
(merge) or adding it back (split).
"""
from __future__ import annotations

from dataclasses import dataclass

from .schemas import validate_partition


@dataclass(frozen=True)
class Compartment:
    start: int
    end: int
    empty: bool
    reshapeable: bool  # empty AND no unconfirmed door AND no pending open command

    @property
    def units(self) -> list[int]:
        return list(range(self.start, self.end + 1))

    @property
    def size(self) -> int:
        return self.end - self.start + 1


def _wall_set(compartments: list[Compartment], unit_count: int) -> set[int]:
    """Internal boundaries b (1 <= b < unit_count) that currently hold a wall.

    A boundary is open (no wall) when one compartment spans both b and b+1;
    every other internal boundary, separating two compartments, holds a wall.
    """
    open_boundaries = {b for comp in compartments for b in range(comp.start, comp.end)}
    return {b for b in range(1, unit_count) if b not in open_boundaries}


def partition_wall_diff(current: list[Compartment],
                        target_partition: list[list[int]]) -> int:
    """Number of partition walls added or removed to reach the target partition.

    Compares wall presence at every internal boundary of the row, so both merges
    (wall removed) and splits (wall added) count toward the adjustment total.
    """
    unit_count = max(c.end for c in current)
    current_walls = _wall_set(current, unit_count)
    target_comps = [Compartment(p[0], p[-1], True, True) for p in target_partition]
    target_walls = _wall_set(target_comps, unit_count)
    return len(current_walls.symmetric_difference(target_walls))


def reshape_cost(current: list[Compartment], start: int, end: int) -> int:
    """Convenience: wall-change count for the minimal partition forming [start,end]."""
    target_partition = build_target_partition(current, start, end)
    return partition_wall_diff(current, target_partition)


def enumerate_compartment_candidates(compartments: list[Compartment],
                                     size: int) -> list[tuple[int, int, int]]:
    """All feasible target compartments, in the planner's original selection order.

    The ordering is exactly the one `choose_compartment` has always used: the
    fewest changed walls first, then the smallest start unit. Group-reservation
    support needs every candidate (not just the winner) so a constraint-aware
    caller can keep the original preference order among plans that still leave
    all committed group quota placeable.
    """
    if not compartments:
        return []
    ordered = sorted(compartments, key=lambda c: c.start)
    unit_count = ordered[-1].end
    if size > unit_count or size <= 0:
        return []

    # Maximal runs of adjacent reshapeable empty compartments.
    runs: list[tuple[int, int]] = []
    run_start: int | None = None
    prev_end: int | None = None
    for comp in ordered:
        if comp.reshapeable:
            if run_start is None or comp.start != prev_end + 1:
                if run_start is not None:
                    runs.append((run_start, prev_end))  # type: ignore[arg-type]
                run_start = comp.start
            prev_end = comp.end
        else:
            if run_start is not None:
                runs.append((run_start, prev_end))  # type: ignore[arg-type]
                run_start = None
            prev_end = comp.end
    if run_start is not None:
        runs.append((run_start, prev_end))  # type: ignore[arg-type]

    # Targets may only start at current compartment boundaries, so a reshaped
    # leftover stays expressible as whole current compartments (singletons).
    boundary_starts = {c.start for c in ordered}

    candidates: list[tuple[int, int, int]] = []
    for run_start, run_end in runs:
        if run_end - run_start + 1 < size:
            continue
        for start in range(run_start, run_end - size + 2):
            if start not in boundary_starts:
                continue
            end = start + size - 1
            cost = reshape_cost(ordered, start, end)
            candidates.append((start, end, cost))
    candidates.sort(key=lambda item: (item[2], item[0], item[1]))
    return candidates


def choose_compartment(compartments: list[Compartment], size: int) -> tuple[int, int, int] | None:
    """Pick the best target compartment of exactly `size` units.

    Eligible targets start on a current compartment boundary and lie inside a
    maximal run of empty, reshapeable compartments. Among feasible targets,
    minimize changed walls; ties go to the smallest start unit.
    Returns (start, end, cost) or None when nothing fits.
    """
    candidates = enumerate_compartment_candidates(compartments, size)
    return candidates[0] if candidates else None


def exact_compartment_exists(compartments: list[Compartment],
                             start: int, end: int) -> bool:
    """Whether [start, end] is already one whole compartment in the current layout.

    A zero wall-change cost does NOT imply an exact match: cutting a singleton
    out of a larger compartment changes walls only *outside* that singleton, so
    the cost can be zero while a reshape is still required.
    """
    return any(c.start == start and c.end == end for c in compartments)


def build_target_partition(current: list[Compartment], start: int, end: int) -> list[list[int]]:
    """Build the full-row partition after turning [start, end] into one compartment.

    Compartments fully inside the target merge into it. A compartment cut by the
    target keeps its outside portion as one contiguous compartment, so only the
    walls actually needed to free the target are touched (minimal adjustment).
    """
    return build_partition_with_targets(current, [(start, end)])[0]


def affected_units(current: list[Compartment],
                   target_partition: list[list[int]]) -> set[int]:
    """Units whose compartment shape differs between the current and target layout.

    A reshape is only confirmed once the hardware reports the command executed;
    until then the compartments covering these units must not be relied upon
    (they may still be split/merged differently if the command fails). Units
    belonging to untouched compartments keep their shape and stay usable.
    """
    old_ranges = {(c.start, c.end) for c in current}
    new_ranges = {(part[0], part[-1]) for part in target_partition}
    units: set[int] = set()
    for start, end in old_ranges.symmetric_difference(new_ranges):
        units.update(range(start, end + 1))
    return units


def choose_exact_compartment(compartments: list[Compartment],
                             size: int) -> tuple[int, int] | None:
    """Pick the best *existing* compartment that is exactly `size` units big.

    Migration never adjusts partitions, so unlike `choose_compartment` this only
    considers compartments that already exist as one whole unit range. Among
    eligible compartments (empty, door confirmed closed, no pending open command)
    the smallest start unit wins, so the result is deterministic and a repeat
    request reserves the very same compartment.
    """
    if size <= 0:
        return None
    eligible = [c for c in compartments
                if c.reshapeable and c.empty and c.size == size]
    if not eligible:
        return None
    best = min(eligible, key=lambda c: c.start)
    return best.start, best.end


def build_partition_with_targets(current: list[Compartment],
                                 targets: list[tuple[int, int]]) -> tuple[list[list[int]], int]:
    """Partition after freeing several targets that do not overlap each other.

    Returns (partition, wall_change_count) where the wall change is measured
    against the current layout. Cutting a group of adjacent units out of one
    larger compartment adds walls; merging adjacent units removes walls.
    """
    unit_count = current[-1].end
    ordered_targets = sorted(set(targets))
    for start, end in ordered_targets:
        if start < 1 or end > unit_count or end < start:
            raise ValueError("target outside the row")
    for (_, prev_end), (next_start, _) in zip(ordered_targets, ordered_targets[1:]):
        if next_start <= prev_end:
            raise ValueError("overlapping targets")

    target_units = {u for start, end in ordered_targets for u in range(start, end + 1)}
    result: list[list[int]] = []
    for comp in sorted(current, key=lambda c: c.start):
        units = comp.units
        if not (set(units) & target_units):
            result.append(units)
            continue
        # Keep the units of this compartment that are not part of a target,
        # split at every target boundary so every remaining run is contiguous.
        run: list[int] = []
        for unit in units:
            if unit in target_units:
                if run:
                    result.append(run)
                    run = []
            else:
                run.append(unit)
        if run:
            result.append(run)
    result.extend(list(range(start, end + 1)) for start, end in ordered_targets)
    partition = sorted(result, key=lambda part: part[0])
    validate_partition(partition, unit_count)
    return partition, partition_wall_diff(current, partition)
