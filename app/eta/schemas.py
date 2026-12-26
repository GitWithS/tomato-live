"""Response shape of GET /api/orders/{id}/eta and of the SSE `eta` frame (ADR-0014). No coordinates."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

NOTES = {
    "estimate": (
        "An estimate based on the assigned rider's latest recorded position and the configured speed; "
        "not a guaranteed delivery time."
    ),
    "earliest": (
        "An optimistic lower bound that assumes pickup can happen as soon as possible; the delivery "
        "cannot be earlier, and may well be later. Not a guaranteed delivery time."
    ),
    "none": "No estimate is available; `reason` says why.",
}


class LegOut(BaseModel):
    leg: Literal["rider_to_restaurant", "restaurant_to_customer", "rider_to_customer"]
    straight_line_m: float = Field(description="Great-circle (haversine) distance")
    road_m: float = Field(description="straight_line_m x the configured road factor (an assumption)")
    seconds: int = Field(description="road_m at the configured speed, rounded UP to whole seconds")


class PrepOut(BaseModel):
    basis: Literal["restaurant_history", "restaurant_default"]
    seconds: int
    samples: int = Field(description="Valid recent orders of this restaurant used for the median")
    overdue: bool = Field(description="The estimated ready time has already passed")


class AssumptionsOut(BaseModel):
    speed_kmh: float
    road_factor: float
    position_max_age_seconds: float
    traffic: Literal["not considered"] = "not considered"


class EtaOut(BaseModel):
    order_id: UUID
    order_status: str
    kind: Literal["estimate", "earliest", "none"]
    estimated_arrival_at: datetime | None
    remaining_seconds: int | None
    reason: str | None
    computed_at: datetime
    rider_position_at: datetime | None = Field(description="When the assigned rider's position was recorded")
    rider_position_age_seconds: int | None
    estimated_ready_at: datetime | None
    prep: PrepOut | None
    legs: list[LegOut]
    finished_at: datetime | None
    assumptions: AssumptionsOut
    note: str
