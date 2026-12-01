"""Shared constants and Pydantic models for the locker backend and the cabinet simulator."""
from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field

# ---- Backend deposit lifecycle states ----
ST_WAIT_OPEN = "WAIT_OPEN"              # open command issued, waiting for OPENED fact
ST_OPEN = "OPEN"                        # door open, waiting for staff to place the item
ST_ACTIVE = "ACTIVE"                    # item stored, credential issued
ST_PICKUP_PENDING = "PICKUP_PENDING"    # pickup open command issued
ST_PICKUP_OPEN = "PICKUP_OPEN"          # pickup door open, waiting for EMPTY confirmation
ST_CLOSED_NO_ITEM = "CLOSED_NO_ITEM"    # door closed before staff placed anything
ST_RESHAPE_PENDING = "RESHAPE_PENDING"  # partition change command in flight
ST_CANCEL_PENDING = "CANCEL_PENDING"    # cancellation requested, waiting for door CLOSED
ST_CANCELLED = "CANCELLED"              # terminal
ST_FAILED = "FAILED"                    # terminal (hardware command permanently failed)
ST_COMPLETED = "COMPLETED"              # terminal (item retrieved)

TERMINAL_STATES = {ST_CANCELLED, ST_FAILED, ST_COMPLETED}

# ---- Machine request states ----
REQ_PENDING = "PENDING"
REQ_EXECUTED = "EXECUTED"
REQ_FAILED = "FAILED"

# ---- Machine door states ----
DOOR_CLOSED = "CLOSED"
DOOR_OPEN = "OPEN"

# ---- Hardware event types ----
EV_OPENED = "OPENED"
EV_CLOSED = "CLOSED"

# ---- Request types ----
REQ_OPEN = "open"
REQ_RESHAPE = "reshape"
REQ_AUTO_CLOSE = "auto_close"  # simulator-internal

# ---- Row lifecycle (backend-side, never trusted from the hardware) ----
ROW_ACTIVE = "ACTIVE"              # normal operation
ROW_MIGRATING = "MIGRATING"        # source row of an accepted migration; no new deposits
ROW_MAINTENANCE = "MAINTENANCE"    # out of service; no deposits, no inbound migration

# ---- Whole-row migration batch states ----
MIG_ACCEPTED = "ACCEPTED"
MIG_COMPLETED = "COMPLETED"

# ---- Per-item migration stages ----
# Each item is moved independently; the credential only becomes usable again
# when the item's stage is DONE (it then points at the target compartment).
MI_RESERVED = "RESERVED"                              # target reserved, not started
MI_SOURCE_OPEN_PENDING = "SOURCE_OPEN_PENDING"        # source open command issued
MI_SOURCE_OPEN = "SOURCE_OPEN"                        # source door confirmed open
MI_SOURCE_CLOSED_UNCONFIRMED = "SOURCE_CLOSED_UNCONFIRMED"  # closed before takeover
MI_SOURCE_REOPEN_PENDING = "SOURCE_REOPEN_PENDING"    # staff reopening source
MI_SOURCE_OPEN_FAILED = "SOURCE_OPEN_FAILED"          # open permanently failed; retryable
MI_IN_HAND = "IN_HAND"                                # taken over; staff custody
MI_TARGET_OPEN_PENDING = "TARGET_OPEN_PENDING"        # target open command issued
MI_TARGET_OPEN = "TARGET_OPEN"                        # target door confirmed open
MI_TARGET_CLOSED_UNCONFIRMED = "TARGET_CLOSED_UNCONFIRMED"  # closed before placement
MI_TARGET_REOPEN_PENDING = "TARGET_REOPEN_PENDING"    # staff reopening target
MI_TARGET_OPEN_FAILED = "TARGET_OPEN_FAILED"          # open permanently failed; retryable
MI_DONE = "DONE"                                      # item stored at target

MIGRATION_SIDES = ("source", "target")

# ---- Group reservation lifecycle (exhibition organiser quota) ----
# A reservation guarantees, for a group of items, exact-size spaces in named
# rows; only the spaces it actually consumed are frozen. Until an item is
# started it consumes nothing (it can be re-offered a different same-size
# compartment when it is handed in), so the guarantee is a whole-batch
# placement feasibility, never a per-item pinned compartment.
RSV_ACTIVE = "ACTIVE"        # accepted; some items not yet started
RSV_EXPIRED = "EXPIRED"      # past the claim deadline; unstarted quota released
RSV_CANCELLED = "CANCELLED"  # organiser cancelled; unstarted quota released
RSV_ENDED = {RSV_EXPIRED, RSV_CANCELLED}

# Per-item claim state, exposed to staff / organiser queries.
RI_UNCLAIMED = "UNCLAIMED"    # not started; no space consumed
RI_STARTED = "STARTING"      # intake handshake in progress (space held for this item)
RI_STORED = "STORED"         # item stored, ordinary credential issued
RI_INVALID = "INVALID"       # reservation ended before this item was started


# ---- Proxy pickup orders (代取订单) ----
# At exhibition closing a customer prepays and the service desk retrieves
# several stored items on their behalf. The fee per item is the compartment
# size in units times PROXY_FEE_PER_UNIT cents.
PROXY_FEE_PER_UNIT = 100

# Order lifecycle.
PO_ACTIVE = "ACTIVE"        # accepted; items may start, payments may top up
PO_ENDING = "ENDING"        # customer ended it; no new opens, refunds in flight
PO_SETTLED = "SETTLED"      # terminal; refunded == received - consumed

# Per-item lifecycle.
PI_QUEUED = "QUEUED"                # in the order, pickup not started
PI_OPEN_PENDING = "OPEN_PENDING"    # open command issued, outcome undetermined
PI_OPEN = "OPEN"                    # door confirmed open, awaiting empty confirmation
PI_TAKEN = "TAKEN"                  # emptied + door closed: fee charged (terminal)
PI_RELEASED = "RELEASED"            # left the order untaken; normal pickup restored
PI_IN_FLIGHT = {PI_OPEN_PENDING, PI_OPEN}

# Money transfer kinds and the backend-side view of their states.
TR_PAYMENT = "PAYMENT"
TR_REFUND = "REFUND"
TR_PENDING = "PENDING"        # submitted to settlement (or not even), outcome unknown
TR_CONFIRMED = "CONFIRMED"    # settlement confirms the funds moved
TR_FAILED = "FAILED"          # settlement permanently refused

# Settlement-side transfer states (its own durable ledger).
STL_PENDING = "PENDING"
STL_EXECUTED = "EXECUTED"
STL_FAILED = "FAILED"


class SimDirective(BaseModel):
    """Test injection carried alongside a normal command. Never used by real hardware."""

    delay_seconds: Optional[float] = Field(default=None, ge=0)
    hold: bool = False                       # execute only via admin /requests/{id}/execute
    lose_response: bool = False              # command executes but POST answers 503
    fail: bool = False                       # simulator-side permanent failure
    auto_close: bool = True                  # auto-close an open door (open only)
    close_delay_seconds: Optional[float] = Field(default=None, ge=0)
    inject_closed_open_door: bool = False    # auto_close stays CLOSED but reports CLOSED anyway


class OpenRequest(BaseModel):
    request_id: str
    kind: str = REQ_OPEN
    row_id: str
    units: list[int]
    sim: Optional[SimDirective] = None


class ReshapeRequest(BaseModel):
    request_id: str
    kind: str = REQ_RESHAPE
    row_id: str
    partition: list[list[int]]               # full-row partition after the change
    sim: Optional[SimDirective] = None


class RowInitRequest(BaseModel):
    row_id: str
    unit_count: int = Field(gt=0)


class EventAck(BaseModel):
    up_to_seq: int


class DepositRequest(BaseModel):
    row_id: str
    size: int = Field(gt=0)
    wait_seconds: float = Field(default=2.0, ge=0)
    sim: Optional[SimDirective] = None


class PickupRequest(BaseModel):
    credential: str
    sim: Optional[SimDirective] = None


class EmptyRequest(BaseModel):
    credential: str


class InjectEventRequest(BaseModel):
    row_id: str
    units: list[int]
    event_type: str


class RawEventRequest(BaseModel):
    """Test-only hardware report: arbitrary (possibly reshaped-away) unit group,
    and an explicit sequence number so stale-sequence rejection can be exercised."""

    row_id: str
    units: list[int]
    event_type: str
    seq: Optional[int] = Field(default=None, gt=0)


class CloseDoorRequest(BaseModel):
    row_id: str
    units: list[int]
    leave_open: bool = False                 # door-not-closed injection: persist CLOSED event only


# ---- Whole-row migration ----

class MigrateRequest(BaseModel):
    """Staff asks to move every stored item of one row into a set of other rows."""

    source_row_id: str
    target_row_ids: list[str] = Field(min_length=1)
    sim: Optional[SimDirective] = None      # optional directive for the first open command


class MigrationActionRequest(BaseModel):
    """One staff step. `sim` may carry the usual fault injection for this open."""

    sim: Optional[SimDirective] = None


# ---- Group reservation intake / staff claim ----

class GroupItemRequest(BaseModel):
    """One piece of group luggage. `item_ref` is the organiser's own identifier."""

    item_ref: str = Field(min_length=1)
    size: int = Field(gt=0)


class GroupReservationRequest(BaseModel):
    """Organiser asks for guaranteed space for every item, in named rows.

    `deadline_seconds` is relative to acceptance. `sim` is applied only to the
    staff-started intake of each item (never to acceptance itself, which issues
    no hardware command).
    """

    row_ids: list[str] = Field(min_length=1)
    items: list[GroupItemRequest] = Field(min_length=1)
    deadline_seconds: float = Field(gt=0)
    sim: Optional[SimDirective] = None


class GroupClaimRequest(BaseModel):
    """Staff start storing one specific item, idempotent by `request_id`.

    Re-sending the same request_id returns the original deposit record; a
    different request_id for an item whose intake is still live is refused.
    `sim` may carry fault injection for this open.
    """

    request_id: str = Field(min_length=1)
    sim: Optional[SimDirective] = None


# ---- Proxy pickup orders (代取订单) ----

class ProxyOrderRequest(BaseModel):
    """Customer asks the service desk to fetch several stored items.

    `request_id` makes order creation idempotent: re-sending it returns the
    original order without collecting the prepayment twice. `prepaid_amount`
    is integer cents and may be smaller than the total fee; `sim` is applied
    only to the payment transfer at the settlement service.
    """

    request_id: str = Field(min_length=1)
    credentials: list[str] = Field(min_length=1)
    prepaid_amount: int = Field(ge=0)
    sim: Optional[SimDirective] = None


class ProxyPaymentRequest(BaseModel):
    """An additional (or replacement) prepayment for an active order."""

    request_id: str = Field(min_length=1)
    amount: int = Field(gt=0)
    sim: Optional[SimDirective] = None


class ProxyItemStartRequest(BaseModel):
    """Service desk starts the proxy pickup of one item, idempotent by request_id.

    Re-sending the same request_id returns the recorded item without opening
    the door again; a genuinely new attempt uses a fresh request_id. `sim` may
    carry fault injection for the open command.
    """

    request_id: str = Field(min_length=1)
    sim: Optional[SimDirective] = None


class ProxyEndRequest(BaseModel):
    """Customer ends the order. `sim` is applied to the refund transfers."""

    sim: Optional[SimDirective] = None


class SettlementTransferRequest(BaseModel):
    """One money movement at the mock settlement service.

    `kind` is "payment" (customer -> operator) or "refund" (operator ->
    customer). Idempotent by `request_id`; `sim.lose_response` executes the
    transfer but answers 503, modelling funds moved with the response lost.
    """

    request_id: str = Field(min_length=1)
    kind: str
    order_id: str
    amount: int = Field(gt=0)
    sim: Optional[SimDirective] = None


def validate_partition(partition: list[list[int]], unit_count: int) -> None:
    """A valid partition of a row is an ordered, gap-free cover of units 1..unit_count."""
    flat = [u for part in partition for u in part]
    if flat != list(range(1, unit_count + 1)):
        raise ValueError("partition must be an ordered cover of units 1..N with no overlap or gap")
    for part in partition:
        if part != list(range(part[0], part[-1] + 1)):
            raise ValueError("every compartment must be a contiguous unit range")
