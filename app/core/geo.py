from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0
ROAD_FACTOR = 1.3
AVG_CITY_SPEED_KMH = 25.0
PICKUP_BUFFER_SECONDS = 120
PREP_BASELINE_SECONDS = 600


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute great-circle distance in kilometers between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = math.sin(d_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return EARTH_RADIUS_KM * c


def travel_seconds(distance_km: float) -> int:
    """Estimate road travel duration in seconds from straight-line distance."""
    road_km = max(0.0, distance_km) * ROAD_FACTOR
    return int(round((road_km / AVG_CITY_SPEED_KMH) * 3600.0))


def estimate_eta_seconds(
    *,
    status: str,
    rest_lat: float,
    rest_lng: float,
    deliv_lat: float,
    deliv_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
) -> int | None:
    """Calculate live ETA in seconds based on order lifecycle stage and coordinates."""
    if status == "DELIVERED":
        return 0
    if status == "CANCELLED":
        return None

    if status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            dist = haversine_km(rider_lat, rider_lng, deliv_lat, deliv_lng)
        else:
            dist = haversine_km(rest_lat, rest_lng, deliv_lat, deliv_lng)
        return max(30, travel_seconds(dist))

    rest_to_cust = haversine_km(rest_lat, rest_lng, deliv_lat, deliv_lng)
    if rider_lat is not None and rider_lng is not None:
        rider_to_rest = haversine_km(rider_lat, rider_lng, rest_lat, rest_lng)
        return max(60, travel_seconds(rider_to_rest + rest_to_cust) + PICKUP_BUFFER_SECONDS)

    return max(120, travel_seconds(rest_to_cust) + PREP_BASELINE_SECONDS)


def eta_minutes_from_seconds(eta_seconds: int | None) -> float | None:
    """Convert ETA seconds to rounded minutes (1 decimal place)."""
    if eta_seconds is None:
        return None
    if eta_seconds <= 0:
        return 0.0
    return round(eta_seconds / 60.0, 1)


def surge_cell_id(lat: float, lng: float, grid_deg: float = 0.02) -> str:
    """Map coordinates to an approximate ~2.2 km geo-grid cell key."""
    cell_lat = round(lat / grid_deg) * grid_deg
    cell_lng = round(lng / grid_deg) * grid_deg
    return f"{cell_lat:.2f}:{cell_lng:.2f}"
