"""Request and response shapes for orders. Money is Decimal end to end (CLAUDE.md section 6)."""

from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, PlainSerializer, model_validator

# Serialised as a JSON number. Exact: every allowed value has at most 12 significant digits,
# well inside the 15 digits a float round-trips exactly.
Money = Annotated[Decimal, PlainSerializer(lambda v: float(v), return_type=float, when_used="json")]


class Location(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "longitude"))


class OrderItemIn(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    qty: int = Field(ge=1, le=100, validation_alias=AliasChoices("qty", "quantity"))
    unit_price: Decimal = Field(
        gt=0, le=Decimal("1000000.00"), decimal_places=2, validation_alias=AliasChoices("unit_price", "price")
    )


class CreateOrderRequest(BaseModel):
    """Lenient in (aliases, top-level lat/lng), strict on values (DECISIONS ADR-0005 #2)."""

    model_config = ConfigDict(extra="ignore")

    restaurant_id: UUID
    items: list[OrderItemIn] = Field(min_length=1, max_length=50)
    delivery: Location

    @model_validator(mode="before")
    @classmethod
    def accept_top_level_location(cls, data: Any) -> Any:
        if isinstance(data, dict) and "delivery" not in data and "lat" in data:
            data = {**data, "delivery": {"lat": data.get("lat"), "lng": data.get("lng", data.get("lon"))}}
        return data

    def total(self) -> Decimal:
        return sum((i.unit_price * i.qty for i in self.items), Decimal("0.00"))


class StatusChangeRequest(BaseModel):
    status: str = Field(min_length=1, max_length=20)
    reason: str | None = Field(default=None, max_length=500)


class OrderItemOut(BaseModel):
    name: str
    qty: int
    unit_price: Money


class CurrentOfferOut(BaseModel):
    offer_id: UUID
    rider_id: UUID
    expires_at: datetime


class DispatchOut(BaseModel):
    """Derived from dispatch_offers: NOT_STARTED, SEARCHING, OFFERED, ASSIGNED or CANCELLED."""

    state: str
    rider_id: UUID | None
    assigned_at: datetime | None
    attempts: int
    current_offer: CurrentOfferOut | None


class OrderOut(BaseModel):
    id: UUID
    status: str
    total: Money
    currency: str
    payment_status: str
    customer_id: UUID
    restaurant_id: UUID
    rider_id: UUID | None
    items: list[OrderItemOut]
    delivery: Location
    cancel_reason: str | None
    created_at: datetime
    updated_at: datetime
    dispatch: DispatchOut | None = None
