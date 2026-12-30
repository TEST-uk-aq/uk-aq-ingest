"""Observed-property polling policy for WAQN, SAQN and Northern Ireland Air.

Snapshot validation, canonical identity resolution and eligibility. The caller
performs every database read; nothing here does I/O.

Authority: system_docs/ingest/waqn_saqn_ni_observed_property_polling_contract.md
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from scripts.official_networks.profiles import PROPERTY_TO_SPEC


POLICY_FIELDS = frozenset({"id", "code", "poll_enabled", "public_display_enabled"})


def validate_policy_snapshot(
    rows: object, catalogue: Sequence[Mapping[str, Any]]
) -> Dict[int, Mapping[str, Any]]:
    """Return the snapshot keyed by property ID, or raise if it is unusable."""
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("Observed-property policy is empty or unreadable")

    previous_id = 0
    codes = set()
    for row in rows:
        if not isinstance(row, dict) or set(row) != POLICY_FIELDS:
            raise RuntimeError("Malformed observed-property policy row")
        property_id, code = row["id"], row["code"]
        if (
            type(property_id) is not int
            or not previous_id < property_id <= 2**63 - 1
            or not isinstance(code, str)
            or not code
            or code != code.strip()
            or code in codes
            or type(row["poll_enabled"]) is not bool
            or type(row["public_display_enabled"]) is not bool
        ):
            raise RuntimeError("Invalid or duplicate observed-property policy identity")
        previous_id = property_id
        codes.add(code)

    # Completeness is checked on identity columns only; flags are not re-read.
    if [(row.get("id"), row.get("code")) for row in catalogue] != [
        (row["id"], row["code"]) for row in rows
    ]:
        raise RuntimeError("Observed-property policy differs from the catalogue")
    return {row["id"]: row for row in rows}


@dataclass(frozen=True)
class Eligibility:
    stations: List[Dict[str, Any]]
    series_by_station: Dict[int, Dict[str, Dict[str, Any]]]
    identity_failures: Tuple[str, ...]
    summary_counts: Dict[str, int]


def evaluate_eligibility(
    connector_id: int,
    stations: Sequence[Dict[str, Any]],
    series: Sequence[Dict[str, Any]],
    phenomena: Sequence[Mapping[str, Any]],
    policy: Mapping[int, Mapping[str, Any]],
) -> Eligibility:
    """Classify each active series once and keep the stations with eligible work.

    `series` must hold every active series of `stations`, and `policy` must come
    from validate_policy_snapshot.
    """
    owned_phenomena = {
        int(row["id"]): row.get("observed_property_id")
        for row in phenomena
        if row.get("connector_id") == connector_id
    }

    failures: Dict[int, str] = {}
    resolved: List[Tuple[Dict[str, Any], int, int]] = []
    for row in series:
        series_id = int(row["id"])
        direct = row.get("observed_property_id")
        phenomenon_id = row.get("phenomenon_id")
        inherited = None
        if phenomenon_id is not None:
            if int(phenomenon_id) not in owned_phenomena:
                failures[series_id] = "phenomenon is not owned by the connector"
                continue
            inherited = owned_phenomena[int(phenomenon_id)]
        if direct is not None and inherited is not None and int(direct) != int(inherited):
            failures[series_id] = "direct and phenomenon properties conflict"
            continue
        property_id = direct if direct is not None else inherited
        if property_id is None:
            failures[series_id] = "no canonical property identity"
        elif int(property_id) not in policy:
            failures[series_id] = "property is not in the policy snapshot"
        else:
            resolved.append((row, int(row["station_id"]), int(property_id)))

    station_properties = Counter(
        (station_id, property_id) for _, station_id, property_id in resolved
    )
    series_by_station: Dict[int, Dict[str, Dict[str, Any]]] = {}
    eligible = excluded = unsupported = 0
    for row, station_id, property_id in resolved:
        if station_properties[(station_id, property_id)] > 1:
            failures[int(row["id"])] = "duplicate series for one station and property"
            continue
        code = policy[property_id]["code"]
        if code not in PROPERTY_TO_SPEC:
            unsupported += 1
        elif not policy[property_id]["poll_enabled"]:
            excluded += 1
        else:
            eligible += 1
            series_by_station.setdefault(station_id, {})[code] = row

    eligible_stations = [
        station for station in stations if int(station["id"]) in series_by_station
    ]
    return Eligibility(
        stations=eligible_stations,
        series_by_station=series_by_station,
        identity_failures=tuple(
            f"timeseries {series_id}: identity failure: {reason}"
            for series_id, reason in sorted(failures.items())
        ),
        summary_counts={
            "series_eligible": eligible,
            "series_excluded_by_policy": excluded,
            "series_unsupported": unsupported,
            "series_identity_failed": len(failures),
            "stations_skipped_no_eligible_series": len(stations) - len(eligible_stations),
        },
    )
