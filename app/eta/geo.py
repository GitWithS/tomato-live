"""Great-circle distance (haversine) and coordinate validation for ETA estimates (ADR-0014).

Straight-line distance only: the road factor that turns it into an assumed road distance is applied by the
model, so both numbers stay visible. No routing, no traffic.
"""

import math
from numbers import Real

EARTH_RADIUS_M = 6_371_008.8  # mean Earth radius (IUGG)


def valid_point(lat: object, lng: object) -> bool:
    """A real, finite latitude in [-90, 90] and longitude in [-180, 180]. Never raises."""
    for value, limit in ((lat, 90.0), (lng, 180.0)):
        if isinstance(value, bool) or not isinstance(value, Real):
            return False
        number = float(value)
        if not math.isfinite(number) or not -limit <= number <= limit:
            return False
    return True


def haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Distance in metres along the Earth's surface between two VALID points (see valid_point)."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = phi2 - phi1
    dlmb = math.radians(lng2 - lng1)
    h = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlmb / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(h)))  # min(): rounding can push h past 1
