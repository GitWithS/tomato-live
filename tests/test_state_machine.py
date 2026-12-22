"""Order state machine rules, table-driven over every (from, to) pair."""

import itertools
import uuid

import pytest

from app.auth.tokens import Principal
from app.core.errors import ApiError
from app.orders.state_machine import STATUSES, TRANSITIONS, OrderFacts, check_transition

CUSTOMER, RESTAURANT, RIDER = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
ADMIN = Principal(uuid.uuid4(), "admin")

LEGAL = {
    ("PLACED", "ACCEPTED"),
    ("ACCEPTED", "READY"),
    ("READY", "PICKED_UP"),
    ("PICKED_UP", "DELIVERED"),
    ("PLACED", "CANCELLED"),
    ("ACCEPTED", "CANCELLED"),
    ("READY", "CANCELLED"),
}


def order(status: str, *, paid: bool = True, rider: bool = True) -> OrderFacts:
    return OrderFacts(
        status=status,
        customer_id=CUSTOMER,
        restaurant_id=RESTAURANT,
        rider_id=RIDER if rider else None,
        payment_status="PAID" if paid else "PENDING",
    )


def test_transition_table_is_exactly_the_legal_set():
    assert set(TRANSITIONS) == LEGAL


@pytest.mark.parametrize(("frm", "to"), list(itertools.product(STATUSES, STATUSES)))
def test_every_pair_for_admin(frm, to):
    """All 36 pairs: only the 7 legal ones pass; every other one is ILLEGAL_TRANSITION."""
    if (frm, to) in LEGAL:
        check_transition(order(frm), to, ADMIN)
    else:
        with pytest.raises(ApiError) as exc:
            check_transition(order(frm), to, ADMIN)
        assert exc.value.code == "ILLEGAL_TRANSITION"
        assert exc.value.status_code == 409


def test_terminal_states_have_no_exits():
    for frm in ("DELIVERED", "CANCELLED"):
        for to in STATUSES:
            with pytest.raises(ApiError):
                check_transition(order(frm), to, ADMIN)


def test_accept_requires_payment():
    with pytest.raises(ApiError) as exc:
        check_transition(order("PLACED", paid=False), "ACCEPTED", Principal(RESTAURANT, "restaurant"))
    assert exc.value.code == "PAYMENT_REQUIRED"


def test_pickup_requires_assigned_rider():
    with pytest.raises(ApiError) as exc:
        check_transition(order("READY", rider=False), "PICKED_UP", ADMIN)
    assert exc.value.code == "RIDER_NOT_ASSIGNED"


@pytest.mark.parametrize(
    ("frm", "to", "principal", "allowed"),
    [
        ("PLACED", "ACCEPTED", Principal(RESTAURANT, "restaurant"), True),
        ("PLACED", "ACCEPTED", Principal(uuid.uuid4(), "restaurant"), False),  # other restaurant
        ("PLACED", "ACCEPTED", Principal(CUSTOMER, "customer"), False),
        ("ACCEPTED", "READY", Principal(RESTAURANT, "restaurant"), True),
        ("READY", "PICKED_UP", Principal(RIDER, "rider"), True),
        ("READY", "PICKED_UP", Principal(uuid.uuid4(), "rider"), False),  # not the assigned rider
        ("PICKED_UP", "DELIVERED", Principal(RIDER, "rider"), True),
        ("PLACED", "CANCELLED", Principal(CUSTOMER, "customer"), True),
        ("PLACED", "CANCELLED", Principal(uuid.uuid4(), "customer"), False),  # someone else's order
        ("ACCEPTED", "CANCELLED", Principal(CUSTOMER, "customer"), False),  # too late for the customer
        ("ACCEPTED", "CANCELLED", Principal(RESTAURANT, "restaurant"), True),
        ("READY", "CANCELLED", Principal(RESTAURANT, "restaurant"), False),  # admin only
    ],
)
def test_roles_and_ownership(frm, to, principal, allowed):
    if allowed:
        check_transition(order(frm), to, principal)
    else:
        with pytest.raises(ApiError) as exc:
            check_transition(order(frm), to, principal)
        assert exc.value.status_code == 403
