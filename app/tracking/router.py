"""GET /api/orders/{order_id}/track: live order events as Server-Sent Events (ADR-0011)."""

from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, Request

from app.auth.deps import current_principal
from app.auth.tokens import Principal
from app.core.errors import ApiError
from app.eta.service import order_eta
from app.orders.service import load_order
from app.orders.state_machine import OrderFacts, is_party
from app.tracking.stream import SSEResponse, event_stream

router = APIRouter(prefix="/api/orders", tags=["tracking"])

MAX_SEQ = 2**31 - 1  # order_events.seq is an integer column
INCLUDABLE = ("eta", "location")
DEFAULT_INCLUDE = frozenset(INCLUDABLE)  # ADR-0016: customers get rider location and ETA without asking
NONE = "none"


def parse_include(value: str | None) -> set[str]:
    """Extra frames besides the order events: both by default; `?include=eta`, `?include=location` or
    `?include=eta,location` to choose; `?include=none` for the order events only."""
    if value is None or value.strip() == "":
        return set(DEFAULT_INCLUDE)
    wanted = {part.strip() for part in value.split(",")}
    if wanted == {NONE}:
        return set()
    unknown = sorted(wanted - set(INCLUDABLE))
    if unknown:
        raise ApiError(
            400,
            "INVALID_INCLUDE",
            "include may only list: " + ", ".join(INCLUDABLE) + " (or be exactly: none)",
            {"unknown": [u[:32] for u in unknown[:5]]},
        )
    return wanted


def parse_last_event_id(value: str | None) -> int:
    if value is None or value == "":
        return 0  # no cursor: replay the order's full history first
    if not value.isascii() or not value.isdigit() or int(value) > MAX_SEQ:
        raise ApiError(
            400,
            "INVALID_LAST_EVENT_ID",
            "Last-Event-ID must be the id (a whole number) of an event from this stream",
            {"received": value[:32]},
        )
    return int(value)


@router.get(
    "/{order_id}/track",
    response_model=None,  # the handler returns its own SSEResponse
    responses={
        200: {"content": {"text/event-stream": {}}, "description": "Server-Sent Events stream"},
        400: {"description": "Last-Event-ID is not a valid event id, or include is not valid"},
        404: {"description": "No such order, or the caller is not a party to it"},
        503: {"description": "Too many streams on this server, or it is restarting (see Retry-After)"},
    },
)
async def track_order(
    order_id: UUID,
    request: Request,
    principal: Principal = Depends(current_principal),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    include: str | None = Query(
        default=None,
        description=(
            "Extra frames (no `id:`), both by default: `location` (the assigned rider's position) and `eta` "
            "(see GET /api/orders/{id}/eta). `none` sends the order events only."
        ),
    ),
) -> SSEResponse:
    """Stream this order's events. Each event's SSE `id` is its sequence number.

    Send `Last-Event-ID: <seq>` to resume after that event (browsers do this on reconnect). Without it the
    stream starts with the order's full history. After the order is DELIVERED or CANCELLED and every event
    has been sent, the server sends `event: end` and closes. Comments (`: ping`) are heartbeats.

    By default the stream also carries two kinds of extra frames, neither with an `id:` (they are not order
    events, are never stored, and never affect Last-Event-ID); `?include=none` turns both off:

    - `event: location`: the assigned rider's latest stored position,
      `{"type": "rider_location", "order_id", "lat", "lng", "position_at", "age_seconds"}` (coordinates
      rounded to 4 decimals). Only to the order's customer and admins, only while the order is READY or
      PICKED_UP with a rider assigned, and only while the position is fresh (at most 60 s old); sent as soon
      as the order becomes eligible, then whenever the rider has a newer position (checked about every 5 s).
      Restaurants and riders never receive rider coordinates. No frame is sent for a stale position, so a
      client must stop showing a position as live once its `position_at` is more than 60 s old (the absence
      of newer frames does not mean the last one is still current).
    - `event: eta`: `{"type": "eta", ...}` plus the same fields as GET /api/orders/{id}/eta. One comes after
      the replay, then whenever new events or a newer rider position change the estimate materially; none
      after the order has finished.

    Authentication is the usual `Authorization: Bearer <token>` header; tokens in the URL are not accepted.
    The browser's native `EventSource` cannot set that header, so browser clients should read the stream
    with `fetch()` (or a fetch-based SSE client) and parse it; curl and server-side clients work as is.
    """
    after = parse_last_event_id(last_event_id)
    wanted = parse_include(include)
    engine = request.app.state.engine
    async with engine.connect() as conn:  # access check; the connection is returned before streaming
        order = await load_order(conn, order_id)
    facts = (
        None
        if order is None
        else OrderFacts(
            status=order["status"],
            customer_id=order["customer_id"],
            restaurant_id=order["restaurant_id"],
            rider_id=order["rider_id"],
            payment_status=order["payment_status"],
        )
    )
    if facts is None or not is_party(facts, principal):
        raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")  # same rule as GET /api/orders/{id}

    hub = request.app.state.tracking
    settings = request.app.state.settings
    if hub.closing.is_set():
        raise ApiError(
            503, "SHUTTING_DOWN", "Server is restarting; reconnect shortly", headers={"Retry-After": "3"}
        )
    if not hub.try_acquire_stream():
        raise ApiError(
            503,
            "TOO_MANY_STREAMS",
            "Too many live tracking connections on this server; retry shortly",
            {"max_streams": hub.max_streams},
            headers={"Retry-After": "5"},
        )
    try:
        eta_source = (lambda: order_eta(engine, order_id, principal, settings)) if "eta" in wanted else None
        stream = event_stream(
            engine, hub, settings, order_id, principal, after, eta=eta_source, location="location" in wanted
        )
        return SSEResponse(
            stream, send_timeout=settings.tracking_send_timeout_seconds, on_close=hub.release_stream
        )
    except BaseException:
        hub.release_stream()
        raise
