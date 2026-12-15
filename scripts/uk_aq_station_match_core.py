"""Authoritative Core reads shared by station match review and application."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from collections import defaultdict
from contextlib import closing, contextmanager

REVIEW_VERSION = 1
AUDIT_PREFIX = "uk_aq.cross_network_matching_review.v1:"
OFFICIAL_CONNECTORS = frozenset(("sos", "waqn", "saqn", "ni"))
UK_AIR_ID = re.compile(r"\bUKA[0-9]{5}\b", re.IGNORECASE)
AURN_NETWORK = "Automatic Urban and Rural Monitoring Network (AURN)"


class ReviewError(Exception):
    """A safe operator-facing failure."""


def digest(payload):
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=True, separators=(",", ":"),
                         allow_nan=False).encode("ascii")
    return hashlib.sha256(encoded).hexdigest()


def text_key(value):
    return " ".join(re.findall(r"[^\W_]+", (value or "").casefold()))


def unit_key(value):
    return "".join((value or "").casefold().replace("μ", "u").replace("µ", "u")
                   .replace("³", "3").split())


def valid_coordinates(lat, lon):
    return (lat is not None and lon is not None and math.isfinite(lat) and math.isfinite(lon)
            and -90 <= lat <= 90 and -180 <= lon <= 180)


def distance(left, right):
    """Haversine distance retained from the legacy duplicate discovery tool."""
    if left["latitude"] is None or right["latitude"] is None:
        return None
    lat1, lon1, lat2, lon2 = map(math.radians, (
        left["latitude"], left["longitude"], right["latitude"], right["longitude"],
    ))
    a = (math.sin((lat2 - lat1) / 2) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2)
    return 6_371_000 * 2 * math.asin(min(1.0, math.sqrt(a)))


@contextmanager
def transaction(*, readonly):
    try:
        import psycopg2
        from psycopg2.extras import RealDictCursor
    except ImportError:
        raise ReviewError("Install psycopg2 from the existing requirements-dev.txt.") from None
    dsn = os.environ.get("SUPABASE_DB_URL", "").strip()
    if not dsn:
        raise ReviewError("Set SUPABASE_DB_URL through the existing IngestDB configuration.")
    try:
        with closing(psycopg2.connect(dsn, connect_timeout=10)) as connection:
            isolation = "REPEATABLE READ" if readonly else "SERIALIZABLE"
            connection.set_session(isolation_level=isolation, readonly=readonly)
            with connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute("SET LOCAL search_path = pg_catalog, extensions, public")
                cursor.execute("SET LOCAL TIME ZONE 'UTC'")
                cursor.execute("SET LOCAL statement_timeout = '45s'")
                cursor.execute("SET LOCAL lock_timeout = '5s'")
                yield cursor
    except psycopg2.Error as error:
        # Provider diagnostics can contain connection configuration or data.
        sqlstate = error.pgcode or "connection unavailable"
        if sqlstate in {"42P01", "42703", "42883"}:
            raise ReviewError(
                f"IngestDB Core, reference schema or PostGIS prerequisite unavailable ({sqlstate})."
            ) from None
        if sqlstate in {"40001", "40P01", "55P03"}:
            raise ReviewError(f"Concurrent Core access ({sqlstate}). Retry the exact approved batch.") from None
        raise ReviewError(f"IngestDB transaction failed ({sqlstate}).") from None


def rows(cursor, sql, parameters=()):
    cursor.execute(sql, parameters)
    return [dict(row) for row in cursor.fetchall()]


def read_catalog(cursor):
    networks = rows(cursor, """
        SELECT id, network_code, display_name, public_display_enabled
        FROM uk_aq_core.networks WHERE live_map_enabled IS TRUE ORDER BY id
    """)
    stations = rows(cursor, """
        SELECT s.id, s.connector_id, c.connector_code, s.service_ref, s.station_ref,
               s.station_device_ref, s.network_id, n.network_code, s.match_id,
               n.display_name AS network_name, n.public_display_enabled,
               s.station_name, s.label, s.station_type, s.is_indoor, s.first_seen_at::text AS first_seen_at,
               s.latitude, s.longitude, ST_Y(s.geometry::geometry) AS geometry_latitude,
               ST_X(s.geometry::geometry) AS geometry_longitude,
               m.attributes ->> 'openaq_owner' AS openaq_owner,
               b.uk_air_ref AS sos_uk_air_ref, b.match_method AS sos_match_method,
               b.source_snapshot_at::text AS sos_source_snapshot
        FROM uk_aq_core.stations s
        JOIN uk_aq_core.networks n ON n.id = s.network_id
        JOIN uk_aq_core.connectors c ON c.id = s.connector_id
        LEFT JOIN uk_aq_core.station_metadata m ON m.station_id = s.id AND c.connector_code = 'openaq'
        LEFT JOIN uk_aq_raw.sos_station_uk_air_refs b ON b.station_id = s.id AND c.connector_code = 'sos'
        WHERE s.removed_at IS NULL AND n.live_map_enabled IS TRUE
        ORDER BY s.id
    """)
    matches = rows(cursor, """
        SELECT id, uk_air_ref, match_name, latitude, longitude
        FROM uk_aq_core.station_matches ORDER BY id
    """)
    membership = defaultdict(list)
    for member in rows(cursor, """
        SELECT id, match_id, (removed_at IS NULL) AS current
        FROM uk_aq_core.stations WHERE match_id IS NOT NULL ORDER BY id
    """):
        membership[member["match_id"]].append({"station_id": member["id"], "current": member["current"]})
    matches_by_id = {}
    for match in matches:
        if not valid_coordinates(match["latitude"], match["longitude"]):
            match["latitude"] = match["longitude"] = None
        match["members"] = membership[match["id"]]
        matches_by_id[match["id"]] = match

    # Reuse the official resolver's pure decision logic, with its existing register rules.
    from scripts.official_networks.canonical_site_resolver import choose_regional_match

    aurn_sites = rows(cursor, """
        SELECT upper(uk_air_ref) AS uk_air_ref, upper(site_ref) AS site_ref, site_name,
               latitude, longitude, snapshot_at::text AS snapshot_at,
               ((start_date IS NULL OR start_date <= snapshot_at::date) AND
                (end_date IS NULL OR end_date >= snapshot_at::date)) AS _current_at_snapshot
        FROM uk_aq_raw.sos_site_register
        WHERE snapshot_at = (SELECT max(snapshot_at) FROM uk_aq_raw.sos_site_register)
          AND to_jsonb(networks) ? %s AND upper(uk_air_ref) ~ '^UKA[0-9]{5}$'
          AND nullif(btrim(site_ref), '') IS NOT NULL AND nullif(btrim(site_name), '') IS NOT NULL
          AND latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180
        ORDER BY id
    """, (AURN_NETWORK,))
    aurn_refs = {site["uk_air_ref"] for site in aurn_sites}
    for station in stations:
        lat = station.pop("geometry_latitude")
        lon = station.pop("geometry_longitude")
        station["coordinate_source"] = "geometry"
        if not valid_coordinates(lat, lon):
            lat, lon = station["latitude"], station["longitude"]
            station["coordinate_source"] = "latitude_longitude"
        if not valid_coordinates(lat, lon):
            lat = lon = None
            station["coordinate_source"] = None
        station["latitude"], station["longitude"] = lat, lon

        match = matches_by_id.get(station["match_id"])
        station["canonical_uk_air_ref"] = match["uk_air_ref"] if match else None
        station["official_evidence"] = None
        code = station["connector_code"]
        if code == "sos" and station["sos_uk_air_ref"] in aurn_refs:
            station["official_evidence"] = {
                "uk_air_ref": station["sos_uk_air_ref"],
                "method": station["sos_match_method"] or "sos_station_uk_air_refs",
                "reference": "uk_aq_raw.sos_station_uk_air_refs",
                "snapshot": station["sos_source_snapshot"],
            }
        if code in {"waqn", "saqn", "ni"}:
            decision = choose_regional_match(station, aurn_sites)
            if decision.status in {"matched", "ambiguous"}:
                station["official_evidence"] = {
                    "uk_air_ref": decision.uk_air_ref,
                    "method": decision.method or decision.status,
                    "reference": "uk_aq_raw.sos_site_register",
                    "details": decision.evidence,
                }
    return networks, {station["id"]: station for station in stations}, matches_by_id


def read_timeseries(cursor):
    coverage = defaultdict(list)
    for serie in rows(cursor, """
        SELECT t.id, t.station_id, t.connector_id, t.timeseries_ref, t.uom,
               op.code AS property_code, op.domain,
               coalesce(op.code, p.notation, p.pollutant_label, p.label) AS pollutant
        FROM uk_aq_core.timeseries t
        JOIN uk_aq_core.stations s ON s.id = t.station_id AND s.connector_id = t.connector_id
        JOIN uk_aq_core.networks n ON n.id = s.network_id
        LEFT JOIN uk_aq_core.phenomena p ON p.id = t.phenomenon_id
        LEFT JOIN uk_aq_core.observed_properties op
            ON op.id = coalesce(t.observed_property_id, p.observed_property_id)
        WHERE s.removed_at IS NULL AND n.live_map_enabled IS TRUE AND t.ended_at IS NULL
        ORDER BY t.id
    """):
        coverage[serie["station_id"]].append(serie)
    return coverage
