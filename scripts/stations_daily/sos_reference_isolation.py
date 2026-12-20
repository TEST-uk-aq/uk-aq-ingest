"""Read-only SOS retained-reference verification for Daily Stations source failures."""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List

from scripts.sos.sos_failure_classification import _source_url, _origin
from scripts.stations_daily.reference_source import SourceUnavailable
from scripts.uk_aq_supabase import SupabaseSchemas, create_supabase_client


class RetainedReferenceError(RuntimeError):
    """A bounded, locally defined retained-integrity failure."""


def _rows(response: Any) -> List[Dict[str, Any]]:
    data = response.data if hasattr(response, "data") else response.get("data")
    if not isinstance(data, list) or any(not isinstance(row, dict) for row in data):
        raise RetainedReferenceError("Invalid retained SOS database response")
    return data


def _read_all(
    core: Any,
    table: str,
    columns: str,
    connector_id: int | None = None,
    order_by: tuple[str, ...] = ("id",),
) -> List[Dict[str, Any]]:
    result: List[Dict[str, Any]] = []
    while True:
        query = core.table(table).select(columns)
        if connector_id is not None:
            query = query.eq("connector_id", connector_id)
        for column in order_by:
            query = query.order(column)
        try:
            batch = _rows(query.range(len(result), len(result) + 499).execute())
        except Exception as exc:
            raise RetainedReferenceError(
                f"Retained SOS {table} read failed ({type(exc).__name__})"
            ) from None
        if not batch:
            return result
        result.extend(batch)


def verify_retained_references(core: Any = None, *, raw: Any = None) -> Dict[str, int]:
    """Verify stored SOS reference identities and links without changing rows."""
    if core is None:
        schemas = SupabaseSchemas.from_client(create_supabase_client())
        core, raw = schemas.core, schemas.raw
    if raw is None:
        raise RetainedReferenceError("Missing retained SOS routing schema")
    connectors = _rows(
        core.table("connectors").select("id,connector_code,default_network_id,service_url")
        .eq("connector_code", "sos").execute()
    )
    if len(connectors) != 1:
        raise RetainedReferenceError("Missing or ambiguous retained SOS connector")
    connector_id = int(connectors[0]["id"])
    network_id = int(connectors[0].get("default_network_id") or 0)
    networks = _rows(
        core.table("networks").select("id,network_code").eq("id", network_id).execute()
    ) if network_id else []
    if (
        network_id <= 0 or len(networks) != 1
        or int(networks[0].get("id") or 0) != network_id
        or not isinstance(networks[0].get("network_code"), str)
        or not networks[0]["network_code"].strip()
    ):
        raise RetainedReferenceError("Invalid retained SOS network identity")
    configured_base = (
        os.getenv("SOS_BASE_URL")
        or os.getenv("UK_AIR_BASE_URL")
        or os.getenv("UKAIR_BASE_URL")
        or "https://uk-air.defra.gov.uk/sos-ukair/api/v1"
    ).rstrip("/")
    expected_origin = _source_url(configured_base)
    retained_route = _source_url(str(connectors[0].get("service_url") or ""))
    if (
        connectors[0].get("connector_code") != "sos"
        or expected_origin is None or retained_route is None
        or _origin(expected_origin) != _origin(retained_route)
        or "?" in str(connectors[0].get("service_url") or "")
    ):
        raise RetainedReferenceError("Invalid retained SOS connector identity")

    stations = _read_all(
        core, "stations", "id,connector_id,network_id,service_ref,station_ref,category_id,removed_at", connector_id
    )
    by_station_id: Dict[int, tuple] = {}
    station_refs = set()
    for row in stations:
        row_id = int(row.get("id") or 0)
        service_ref, station_ref = row.get("service_ref"), row.get("station_ref")
        identity = (service_ref, station_ref)
        if (
            row_id <= 0
            or int(row.get("connector_id") or 0) != connector_id
            or int(row.get("network_id") or 0) != network_id
            or not isinstance(service_ref, str)
            or not service_ref or service_ref != service_ref.strip()
            or not isinstance(station_ref, str)
            or not station_ref or station_ref != station_ref.strip()
            or len(service_ref) > 512 or len(station_ref) > 512
            or re.search(r"[\s\x00-\x1f\x7f]", service_ref)
            or re.search(r"[\x00-\x1f\x7f]", station_ref)
            or identity in station_refs or row_id in by_station_id
        ):
            raise RetainedReferenceError("Unsafe retained SOS station identity")
        station_refs.add(identity)
        by_station_id[row_id] = identity
    if not by_station_id:
        raise RetainedReferenceError("Uninitialised retained SOS station references")

    station_services = {service_ref for service_ref, _ in station_refs}
    related_tables = {
        "procedures": "procedure_ref",
        "offerings": "offering_ref",
        "features": "feature_ref",
        "categories": "category_ref",
    }
    related_ids: Dict[str, Dict[int, Any]] = {}
    for table, ref_column in related_tables.items():
        service_scoped = table != "categories"
        columns = f"id,connector_id,{ref_column}"
        if service_scoped:
            columns += ",service_ref"
        rows = _read_all(core, table, columns, connector_id)
        ids: Dict[int, Any] = {}
        identities = set()
        for row in rows:
            row_id = int(row.get("id") or 0)
            service_ref = row.get("service_ref") if service_scoped else None
            ref = row.get(ref_column)
            identity = (service_ref, ref)
            if (
                row_id <= 0 or int(row.get("connector_id") or 0) != connector_id
                or row_id in ids
                or not isinstance(ref, str) or not ref.strip() or ref != ref.strip()
                or re.search(r"[\x00-\x1f\x7f]", ref)
                or identity in identities
                or (service_scoped and service_ref not in station_services)
            ):
                raise RetainedReferenceError(f"Unsafe retained SOS {table} identity")
            identities.add(identity)
            ids[row_id] = service_ref
        related_ids[table] = ids
    for row in stations:
        if row.get("category_id") is not None and row["category_id"] not in related_ids["categories"]:
            raise RetainedReferenceError("Unsafe retained SOS station category link")

    properties = _read_all(
        core, "observed_properties", "id,code,domain,canonical_uom"
    )
    properties_by_id: Dict[int, Dict[str, Any]] = {}
    properties_by_code = set()
    for row in properties:
        row_id = int(row.get("id") or 0)
        code = row.get("code")
        if (
            row_id <= 0
            or row_id in properties_by_id
            or not isinstance(code, str)
            or not code.strip()
            or code != code.strip()
            or code in properties_by_code
            or row.get("domain") not in {"aq", "met", "index"}
        ):
            raise RetainedReferenceError("Invalid canonical observed-property identity")
        properties_by_id[row_id] = row
        properties_by_code.add(code)

    mappings = _read_all(
        core,
        "observed_property_mappings",
        "id,connector_id,source_label,observed_property_id,observed_property_code,"
        "mapping_kind,is_active,is_aqi_eligible,source_uom",
        connector_id,
    )
    mappings_by_source: Dict[str, Dict[str, Any]] = {}
    allowed_mapping_kinds = {
        "raw_observed_property", "meteorological", "derived_index",
        "derived_statistic", "unknown", "ignored",
    }
    property_domains = {
        "raw_observed_property": "aq",
        "meteorological": "met",
        "derived_index": "index",
    }
    for row in mappings:
        source_label = row.get("source_label")
        mapping_kind = row.get("mapping_kind")
        raw_property_id = row.get("observed_property_id")
        property_id = int(raw_property_id) if raw_property_id is not None else None
        property_code = row.get("observed_property_code")
        if (
            int(row.get("connector_id") or 0) != connector_id
            or not isinstance(source_label, str)
            or not source_label
            or source_label != source_label.strip()
            or re.search(r"[\x00-\x1f\x7f]", source_label)
            or source_label in mappings_by_source
            or mapping_kind not in allowed_mapping_kinds
            or not isinstance(row.get("is_active"), bool)
            or not isinstance(row.get("is_aqi_eligible"), bool)
            or (property_id is None) != (property_code is None)
        ):
            raise RetainedReferenceError("Invalid retained SOS observed-property mapping")
        if property_id is not None:
            property_row = properties_by_id.get(property_id)
            if (
                not property_row
                or property_row.get("code") != property_code
                or property_row.get("domain") != property_domains.get(mapping_kind)
            ):
                raise RetainedReferenceError("Invalid retained SOS canonical property mapping")
        elif mapping_kind in {"raw_observed_property", "meteorological"} or (
            mapping_kind == "derived_index" and row.get("is_active") is True
        ):
            raise RetainedReferenceError("Incomplete retained SOS canonical property mapping")
        mappings_by_source[source_label] = row

    phenomena = _read_all(
        core,
        "phenomena",
        "id,connector_id,source_label,observed_property_id",
        connector_id,
    )
    phenomena_by_id: Dict[int, Dict[str, Any]] = {}
    phenomenon_sources = set()
    for row in phenomena:
        row_id = int(row.get("id") or 0)
        source_label = row.get("source_label")
        mapping = mappings_by_source.get(source_label)
        raw_property_id = row.get("observed_property_id")
        property_id = int(raw_property_id) if raw_property_id is not None else None
        mapping_property_id = (
            int(mapping["observed_property_id"])
            if mapping is not None and mapping.get("is_active")
            and mapping.get("observed_property_id") is not None else None
        )
        if (
            int(row.get("connector_id") or 0) != connector_id
            or row_id <= 0 or row_id in phenomena_by_id
            or not isinstance(source_label, str)
            or source_label in phenomenon_sources
            or mapping is None
            or property_id != mapping_property_id
        ):
            raise RetainedReferenceError("Invalid retained SOS phenomenon/property identity")
        phenomena_by_id[row_id] = row
        phenomenon_sources.add(source_label)
    if not phenomena_by_id:
        raise RetainedReferenceError("Uninitialised retained SOS phenomena")

    timeseries = _read_all(
        core,
        "timeseries",
        "id,connector_id,service_ref,timeseries_ref,station_id,phenomenon_id,"
        "observed_property_id,procedure_id,offering_id,feature_id,category_id,ended_at",
        connector_id,
    )
    series_ids, series_refs = set(), set()
    series_by_id: Dict[int, Dict[str, Any]] = {}
    active_station_ids = {row["id"] for row in stations if row["removed_at"] is None}
    active_linked = 0
    unlinked = 0
    for row in timeseries:
        row_id = int(row.get("id") or 0)
        service_ref, timeseries_ref = row.get("service_ref"), row.get("timeseries_ref")
        station_id = int(row["station_id"]) if row.get("station_id") is not None else None
        phenomenon_id = int(row.get("phenomenon_id") or 0)
        phenomenon = phenomena_by_id.get(phenomenon_id)
        raw_property_id = row.get("observed_property_id")
        property_id = int(raw_property_id) if raw_property_id is not None else None
        if (
            int(row.get("connector_id") or 0) != connector_id
            or row_id <= 0 or row_id in series_ids
            or not isinstance(service_ref, str) or not service_ref.strip() or service_ref != service_ref.strip()
            or not isinstance(timeseries_ref, str) or not timeseries_ref.strip() or timeseries_ref != timeseries_ref.strip()
            or len(timeseries_ref) > 512 or re.search(r"[\x00-\x1f\x7f]", timeseries_ref)
            or (service_ref, timeseries_ref) in series_refs
            or service_ref not in station_services
            or (station_id is not None and (
                station_id not in by_station_id
                or by_station_id[station_id][0] != service_ref
            ))
            or phenomenon is None
            or property_id != (
                int(phenomenon["observed_property_id"])
                if phenomenon.get("observed_property_id") is not None else None
            )
        ):
            raise RetainedReferenceError("Unsafe retained SOS timeseries identity or station link")
        for field, table in (
            ("procedure_id", "procedures"),
            ("offering_id", "offerings"), ("feature_id", "features"),
            ("category_id", "categories"),
        ):
            value = row.get(field)
            if value is not None:
                related_service_ref = related_ids[table].get(int(value))
                if int(value) not in related_ids[table] or (
                    related_service_ref is not None and related_service_ref != service_ref
                ):
                    raise RetainedReferenceError("Unsafe retained SOS timeseries reference link")
        series_ids.add(row_id)
        series_refs.add((service_ref, timeseries_ref))
        series_by_id[row_id] = row
        if station_id is None:
            unlinked += 1
        elif station_id in active_station_ids and row["ended_at"] is None:
            active_linked += 1
    if not timeseries or not active_linked:
        raise RetainedReferenceError("Uninitialised retained SOS active timeseries references")

    # The normal SOS selector joins timeseries through station_id. A nullable
    # station link is valid for catalogue metadata, but never for a current
    # station-specific HTML fallback bridge.
    bridges = _read_all(
        raw, "sos_station_timeseries_site_refs",
        "site_ref,pollutant_code,station_id,timeseries_id,station_ref,timeseries_ref,"
        "valid_from_day_utc,valid_to_day_utc",
        order_by=("site_ref", "pollutant_code", "timeseries_id"),
    )
    today = datetime.now(timezone.utc).date().isoformat()
    current_bridges = 0
    for bridge in bridges:
        start, end = bridge["valid_from_day_utc"], bridge["valid_to_day_utc"]
        if start is None or start > today or (end is not None and end < today):
            continue
        series = series_by_id.get(bridge["timeseries_id"])
        station = by_station_id.get(bridge["station_id"])
        property_row = properties_by_id.get(series["observed_property_id"]) if series else None
        if (
            series is None or station is None or property_row is None
            or not isinstance(bridge["pollutant_code"], str)
            or bridge["pollutant_code"].strip().lower() != property_row["code"]
            or series["station_id"] != bridge["station_id"]
            or (bridge["station_ref"] is not None and bridge["station_ref"] != station[1])
            or (bridge["timeseries_ref"] is not None and bridge["timeseries_ref"] != series["timeseries_ref"])
        ):
            raise RetainedReferenceError("Unsafe retained SOS active fallback routing link")
        current_bridges += 1
    return {
        "stations": len(stations),
        "phenomena": len(phenomena),
        "timeseries": len(timeseries),
        "unlinked_timeseries": unlinked,
        "active_linked_timeseries": active_linked,
        "current_fallback_bridges": current_bridges,
    }


def retained_source_failure_exit(source_error: SourceUnavailable, *, core: Any = None, raw: Any = None) -> int:
    """Return the Daily isolation exit only when persisted SOS authority verifies."""
    try:
        counts = verify_retained_references(core, raw=raw)
    except Exception as exc:
        print(
            f"SOS retained-reference verification failed "
            f"({exc if isinstance(exc, RetainedReferenceError) else type(exc).__name__}); isolation denied.",
            flush=True,
        )
        return 2
    deferred_station_refs = [
        str(ref) for ref in getattr(source_error, "deferred_station_refs", [])
        if isinstance(ref, str) and ref and len(ref) <= 256
        and not re.search(r"[\s\x00-\x1f\x7f]", ref)
    ][:20]
    deferred_timeseries_refs = [
        str(ref) for ref in getattr(source_error, "deferred_timeseries_refs", [])
        if isinstance(ref, str) and ref and len(ref) <= 256
        and not re.search(r"[\s\x00-\x1f\x7f]", ref)
    ][:20]
    deferred_station_count = max(
        len(deferred_station_refs), int(getattr(source_error, "deferred_station_count", 0) or 0)
    )
    deferred_timeseries_count = max(
        len(deferred_timeseries_refs), int(getattr(source_error, "deferred_timeseries_count", 0) or 0)
    )
    print(
        "REFERENCE_SUMMARY_JSON "
        + json.dumps(
            {
                "connector_code": "sos", "ok": False,
                "reference_state_retained": True,
                "failure_class": source_error.failure_class,
                "attempts": source_error.attempts,
                "reason": "SOS source refresh failed; verified existing reference identities were retained.",
                "deferred_station_count": deferred_station_count,
                "deferred_station_refs": deferred_station_refs,
                "deferred_timeseries_count": deferred_timeseries_count,
                "deferred_timeseries_refs": deferred_timeseries_refs,
                **counts,
            },
            sort_keys=True,
        ),
        flush=True,
    )
    if os.getenv("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as handle:
            handle.write(
                f"failure_class={source_error.failure_class}\n"
                "isolated_source_failure=true\nretained_references_verified=true\n"
                f"deferred_station_count={deferred_station_count}\n"
                f"deferred_station_refs={','.join(deferred_station_refs)}\n"
                f"deferred_timeseries_count={deferred_timeseries_count}\n"
                f"deferred_timeseries_refs={','.join(deferred_timeseries_refs)}\n"
            )
    return 75
