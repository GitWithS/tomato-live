"""Request and response shapes for rider endpoints."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, model_validator

from app.orders.schemas import Money

# Redis GEO accepts latitudes only up to +-85.05112878 (Web Mercator); reject anything it would refuse.
MAX_GEO_LAT = 85.05112878


class LocationIn(BaseModel):
    """Lenient field names (lat/latitude, lng/lon/longitude, optional "location" wrapper), strict values."""

    model_config = ConfigDict(extra="ignore")

    lat: float = Field(ge=-MAX_GEO_LAT, le=MAX_GEO_LAT, validation_alias=AliasChoices("lat", "latitude"))
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "longitude"))

    @model_validator(mode="before")
    @classmethod
    def unwrap_location(cls, data: Any) -> Any:
        if isinstance(data, dict) and isinstance(data.get("location"), dict) and "lat" not in data:
            return data["location"]
        return data


class LocationOut(BaseModel):
    rider_id: UUID
    status: str
    last_seen_at: datetime


class Point(BaseModel):
    lat: float
    lng: float


class Pickup(Point):
    restaurant_id: UUID
    name: str


class OfferOut(BaseModel):
    offer_id: UUID
    order_id: UUID
    status: str
    attempt: int
    distance_m: float | None
    created_at: datetime
    expires_at: datetime
    expires_in_seconds: float
    total: Money
    currency: str
    pickup: Pickup
    dropoff: Point


class OffersOut(BaseModel):
    offers: list[OfferOut]


class RejectIn(BaseModel):
    model_config = ConfigDict(extra="ignore")

    reason: str | None = Field(default=None, max_length=200)


class OfferDecisionOut(BaseModel):
    offer_id: UUID
    order_id: UUID
    rider_id: UUID
    status: str
    responded_at: datetime
    expires_at: datetime
