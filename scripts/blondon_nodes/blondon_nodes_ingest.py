#!/usr/bin/env python3
"""Ingest Breathe London Nodes /SensorData observations.

Examples:
  python3 scripts/blondon_nodes/blondon_nodes_ingest.py --dry-run --max-stations 1 --max-api-calls 4
  python3 scripts/blondon_nodes/blondon_nodes_ingest.py --site-code BL0001 --species PM25 --start-time 2026-06-27T10:00:00Z --end-time 2026-06-28T10:00:00Z --dry-run
"""

import argparse
import base64
import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import requests
from dotenv import load_dotenv
from supabase import Client

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if PROJECT_ROOT.name == "scripts":
    PROJECT_ROOT = PROJECT_ROOT.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.uk_aq_retention import load_retention, eligible_observation, bounded_start, assert_eligible_rows
from scripts.uk_aq_supabase import SupabaseSchemas, create_supabase_client
from scripts.uk_aq_retention import eligible_timestamp, retention_days, retention_start
from scripts.uk_aq_service_egress_metrics import (
    configure_service_egress_metrics,
    flush_service_egress_metrics,
)

configure_service_egress_metrics("ingest.blondon_nodes")
from scripts.blondon_nodes.blondon_nodes_database import BlondonNodesDatabase
from scripts.blondon_nodes.blondon_nodes_reference_data import (
    DEFAULT_SPECIES,
    SPECIES_CONFIG,
    build_nodes_timeseries_rows,
    upsert_nodes_phenomena,
)
from scripts.blondon_nodes.blondon_nodes_raw_capture import NodesRawCapture
from scripts.blondon_nodes.blondon_nodes_recovery import run_recent_recovery
from scripts.uk_aq_ingestdb_observation_writer import (
    DEFAULT_POSTGREST_ATTEMPT_RUNTIME_MS,
    IngestDbObservationWriteError,
    build_compact_observation_rpc_args,
    empty_stats,
    merge_stats,
    serialized_json_utf8_bytes,
    write_observations,
)
load_dotenv()

LOG = logging.getLogger("blondon_nodes_ingest")
DEFAULT_LOG_LEVEL = os.getenv("BLONDON_NODES_LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=getattr(logging, DEFAULT_LOG_LEVEL, logging.INFO), format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(getattr(logging, DEFAULT_LOG_LEVEL, logging.INFO))
logging.getLogger("postgrest").setLevel(getattr(logging, DEFAULT_LOG_LEVEL, logging.INFO))

CONNECTOR_CODE = "blondon_nodes"
SERVICE_REF = os.getenv("BLONDON_NODES_SERVICE_REF", "breathelondon")
# Provider-owned upstream shared by TEST and LIVE, independent of our deployed
# service URLs. Change this invariant here if Breathe London moves its API.
SHARED_BLONDON_NODES_API_BASE_URL = "https://breathe-london-7x54d7qf.ew.gateway.dev"
DEFAULT_BATCH_SIZE = 500
DEFAULT_OVERLAP_MINUTES = 10
DEFAULT_SLEEP_SECONDS = 0.1
TIMESERIES_REFERENCE_FIELDS = (
    "id",
    "connector_id",
    "station_id",
    "timeseries_ref",
    "label",
    "uom",
    "service_ref",
    "phenomenon_id",
    "observed_property_id",
    "extras",
)

def chunked(values: Sequence[Any], size: int) -> List[Sequence[Any]]:
    return [values[index:index + size] for index in range(0, len(values), size)]


def timeseries_reference_matches(
    existing: Mapping[str, Any], expected: Mapping[str, Any]
) -> bool:
    if "ended_at" not in existing or existing["ended_at"] is not None:
        return False
    for field in TIMESERIES_REFERENCE_FIELDS:
        if field in {"id", "extras"}:
            continue
        if existing.get(field) != expected.get(field):
            return False
    existing_extras = existing.get("extras")
    expected_extras = expected.get("extras")
    if not isinstance(existing_extras, dict) or not isinstance(expected_extras, dict):
        return False
    return all(
        existing_extras.get(key) == value
        for key, value in expected_extras.items()
    )


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def parse_iso(value: str | datetime | None) -> Optional[datetime]:
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str) and value.strip():
        text = value.strip().replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def floor_to_minute(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(second=0, microsecond=0)


def coerce_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def parse_species(value: Optional[str]) -> List[str]:
    if not value:
        return list(DEFAULT_SPECIES)
    wanted = []
    allowed = {item.upper(): item for item in DEFAULT_SPECIES}
    for raw in value.split(","):
        key = raw.strip().upper()
        if key in allowed:
            wanted.append(allowed[key])
    return wanted


class BreatheLondonNodesClient:
    def __init__(
        self,
        api_key: str,
        base_url: str = SHARED_BLONDON_NODES_API_BASE_URL,
        timeout: int | tuple[float, float] = 60,
        retries: int = 3,
        raw_capture: Optional[NodesRawCapture] = None,
        strict_single_attempt: bool = False,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        if not self.base_url:
            raise RuntimeError("Nodes API base URL must not be empty.")
        self.timeout = timeout
        self.retries = retries
        self.raw_capture = raw_capture
        self.strict_single_attempt = strict_single_attempt
        self.session = requests.Session()
        self.session.headers.update({"X-API-KEY": api_key, "Content-Type": "application/json", "Accept": "application/json", "User-Agent": "uk-air-quality-networks"})

    def sensor_data(self, site_code: str, species: str, start_time: datetime, end_time: datetime) -> List[Dict[str, Any]]:
        start_time = bounded_start(start_time)
        if start_time >= end_time:
            return []
        params = {"SiteCode": site_code, "Species": species, "startTime": iso_z(start_time), "endTime": iso_z(end_time)}
        raw_params = {
            "SiteCode": site_code,
            "Species": species,
            "StartTime": params["startTime"],
            "EndTime": params["endTime"],
        }
        url = f"{self.base_url}/SensorData"
        for attempt in range(1, self.retries + 1):
            try:
                resp = self.session.get(
                    url, params=params, timeout=self.timeout,
                    allow_redirects=not self.strict_single_attempt,
                )
                if (
                    resp.status_code in (429, 500, 502, 503, 504)
                    and not self.strict_single_attempt
                    and attempt < self.retries
                ):
                    time.sleep(min(30, 2 ** attempt))
                    continue
                resp.raise_for_status()
                payload = resp.json()
                if payload is None:
                    if self.raw_capture:
                        self.raw_capture.record_response(
                            "/SensorData",
                            raw_params,
                            resp.status_code,
                            payload,
                        )
                    return []
                if not isinstance(payload, list):
                    raise RuntimeError(f"Unexpected /SensorData payload type: {type(payload).__name__}")
                if self.raw_capture:
                    self.raw_capture.record_response(
                        "/SensorData",
                        raw_params,
                        resp.status_code,
                        payload,
                    )
                return [row for row in payload if isinstance(row, dict)]
            except requests.RequestException as exc:
                LOG.warning("Nodes request failed (attempt %s/%s): %s", attempt, self.retries, exc)
                if attempt == self.retries:
                    raise
                time.sleep(min(30, 2 ** attempt))
        raise ValueError("Nodes request retry limit must be positive.")


class PubSubPublisher:
    def __init__(self) -> None:
        self.project_id = (os.getenv("GCP_PROJECT_ID") or os.getenv("GOOGLE_CLOUD_PROJECT") or "").strip()
        self.observs_topic = (os.getenv("GCP_OBSERVS_PUBSUB_TOPIC") or "").strip()
        if not self.observs_topic:
            raise RuntimeError("GCP_OBSERVS_PUBSUB_TOPIC is required for Pub/Sub delivery.")
        self.batch_size = int(os.getenv("OBSERVS_PUBSUB_PUBLISH_BATCH_SIZE") or "500")

    def _topic_path(self, topic: str) -> str:
        if topic.startswith("projects/"):
            return topic
        if not self.project_id:
            return ""
        return f"projects/{self.project_id}/topics/{topic}"

    def _token(self) -> str:
        resp = requests.get("http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token", headers={"Metadata-Flavor": "Google"}, timeout=10)
        resp.raise_for_status()
        token = resp.json().get("access_token")
        if not token:
            raise RuntimeError("Metadata token response missing access_token")
        return str(token)

    def publish(self, topic: str, rows: Sequence[Dict[str, Any]], attr_keys: Sequence[str]) -> int:
        path = self._topic_path(topic)
        if not rows or not path:
            return 0
        token = self._token()
        count = 0
        for rows_chunk in [rows[i:i+self.batch_size] for i in range(0, len(rows), self.batch_size)]:
            messages = []
            for row in rows_chunk:
                attrs = {key: str(row[key]) for key in attr_keys if row.get(key) is not None}
                messages.append({"data": base64.b64encode(json.dumps(row, separators=(",", ":")).encode()).decode(), "attributes": attrs})
            resp = requests.post(f"https://pubsub.googleapis.com/v1/{path}:publish", headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"}, json={"messages": messages}, timeout=30)
            if not resp.ok:
                raise RuntimeError(f"Pub/Sub publish failed for {path}: HTTP {resp.status_code} {resp.text[:500]}")
            payload = resp.json()
            count += len(payload.get("messageIds") or messages)
        return count

    def publish_observations(self, rows: Sequence[Dict[str, Any]]) -> int:
        return self.publish(self.observs_topic, rows, ("connector_id", "timeseries_id", "observed_at"))

class ObservsWriter:
    def __init__(self, main_client: Client) -> None:
        requested_mode = (os.getenv("OBSERVS_WRITE_MODE") or "").strip().lower()
        self.mode = requested_mode if requested_mode in {"direct", "outbox_only", "pubsub_only"} else "outbox_only"
        self.main_public = main_client.schema(os.getenv("UK_AQ_PUBLIC_SCHEMA") or "uk_aq_public")
        self.publisher = PubSubPublisher() if self.mode == "pubsub_only" else None
        self.direct = None
        if self.mode == "direct":
            url = (os.getenv("OBS_AQIDB_SUPABASE_URL") or "").strip()
            key = (os.getenv("OBS_AQIDB_SECRET_KEY") or "").strip()
            if not url or not key:
                raise RuntimeError(
                    "OBSERVS_WRITE_MODE=direct requires OBS_AQIDB_SUPABASE_URL and OBS_AQIDB_SECRET_KEY"
                )
            self.direct = create_supabase_client(url, key).schema(
                os.getenv("OBS_AQIDB_RPC_SCHEMA") or "uk_aq_public"
            )

    @staticmethod
    def _rows(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
        return [
            {
                "connector_id": row["connector_id"],
                "timeseries_id": row["timeseries_id"],
                "observed_at": row["observed_at"],
                "value": row["value"],
                "status": row["status"],
            }
            for row in rows
        ]

    def write(self, rows: Sequence[Dict[str, Any]]) -> Dict[str, int]:
        payload = self._rows(rows)
        if not payload:
            return {"written": 0, "enqueued": 0, "pubsub_observs": 0}
        if self.mode == "pubsub_only":
            assert self.publisher is not None
            return {
                "written": 0,
                "enqueued": 0,
                "pubsub_observs": self.publisher.publish_observations(payload),
            }
        if self.mode == "direct":
            assert self.direct is not None
            self.direct.rpc(
                "uk_aq_rpc_observs_observations_compact_upsert_v1",
                {
                    "timeseries_ids": [row["timeseries_id"] for row in payload],
                    "observed_ats": [row["observed_at"] for row in payload],
                    "values": [row["value"] for row in payload],
                },
            ).execute()
            return {
                "written": len(payload),
                "enqueued": 0,
                "pubsub_observs": 0,
            }
        self.main_public.rpc(
            "uk_aq_rpc_observs_outbox_enqueue",
            {"entries": [{"payload": payload}]},
        ).execute()
        return {
            "written": 0,
            "enqueued": len(payload),
            "pubsub_observs": 0,
        }


class SupabaseWriter:
    def __init__(self) -> None:
        requested_transport = os.getenv("BLONDON_NODES_INGESTDB_WRITE_TRANSPORT")
        self.ingestdb_write_transport = (
            "postgrest" if requested_transport is None else requested_transport
        )
        if self.ingestdb_write_transport not in {"postgrest", "database"}:
            raise RuntimeError(
                "BLONDON_NODES_INGESTDB_WRITE_TRANSPORT must be exactly "
                "postgrest or database."
            )
        read_transport = os.getenv(
            "BLONDON_NODES_TIMESERIES_READ_TRANSPORT", "postgrest"
        )
        if read_transport not in {"postgrest", "database"}:
            raise RuntimeError(
                "BLONDON_NODES_TIMESERIES_READ_TRANSPORT must be exactly "
                "postgrest or database."
            )
        database = (
            BlondonNodesDatabase.from_environment()
            if "database" in (self.ingestdb_write_transport, read_transport)
            else None
        )
        self.observation_database = (
            database if self.ingestdb_write_transport == "database" else None
        )
        self.timeseries_read_database = database if read_transport == "database" else None
        self.client: Client = create_supabase_client()
        schemas = SupabaseSchemas.from_client(self.client)
        self.core = schemas.core
        self.raw = schemas.raw
        self.public = self.client.schema(
            os.getenv("UK_AQ_PUBLIC_SCHEMA") or "uk_aq_public"
        )
        self.observation_write_stats = empty_stats()
        self.reference_repair_attempts = 0
        self.missing_refs_repaired = 0
        self.unresolved_timeseries_refs: List[str] = []
        self.reference_repair_errors: List[str] = []

    def fetch_connector(self) -> Dict[str, Any]:
        resp = self.core.table("connectors").select("id,connector_code,poll_enabled,poll_window_hours,poll_interval_minutes,poll_timeseries_batch_size").eq("connector_code", CONNECTOR_CODE).limit(1).execute()
        rows = resp.data if hasattr(resp, "data") else resp.get("data")
        if not rows or rows[0].get("connector_code") != CONNECTOR_CODE:
            raise RuntimeError("Connector not found for blondon_nodes. Run the station import first.")
        return dict(rows[0])

    def load_property_policy(self) -> Tuple[Mapping[str, Any], ...]:
        try:
            rows = self.public.rpc("uk_aq_rpc_observed_property_policy_v1", {}).execute().data
        except Exception:
            raise RuntimeError("Nodes could not read the IngestDB observed-property policy") from None
        if not isinstance(rows, list) or not rows:
            raise RuntimeError("Nodes observed-property policy is empty or unreadable")

        previous_id = 0
        codes = set()
        for row in rows:
            if not isinstance(row, dict) or set(row) != {
                "id", "code", "poll_enabled", "public_display_enabled"
            }:
                raise RuntimeError("Malformed Nodes observed-property policy row")
            property_id, code = row["id"], row["code"]
            if (
                type(property_id) is not int or not previous_id < property_id <= 2**63 - 1
                or not isinstance(code, str) or not code or code != code.strip() or code in codes
                or type(row["poll_enabled"]) is not bool
                or type(row["public_display_enabled"]) is not bool
            ):
                raise RuntimeError("Invalid or duplicate Nodes observed-property policy identity")
            previous_id = property_id
            codes.add(code)
        if not {config["observed_property_code"] for config in SPECIES_CONFIG.values()} <= codes:
            raise RuntimeError("Nodes observed-property policy is missing a required species")

        # Confirm completeness against non-flag metadata, without rereading policy.
        for batch in chunked(rows, 200):
            ids = [row["id"] for row in batch]
            try:
                catalogue = (
                    self.core.table("observed_properties").select("id,code")
                    .in_("id", ids).order("id").execute().data
                )
            except Exception:
                raise RuntimeError("Nodes could not verify the policy catalogue identities") from None
            if catalogue != [{"id": row["id"], "code": row["code"]} for row in batch]:
                raise RuntimeError("Nodes observed-property policy catalogue identities differ")
        try:
            count = self.core.table("observed_properties").select(
                "id", count="exact", head=True
            ).execute().count
        except Exception:
            raise RuntimeError("Nodes could not verify completeness of the policy catalogue") from None
        if count != len(rows):
            raise RuntimeError("Nodes observed-property policy catalogue count differs")
        return tuple(MappingProxyType(dict(row)) for row in rows)

    def fetch_active_stations(self, connector_id: int, site_code: Optional[str]) -> List[Dict[str, Any]]:
        query = self.core.table("stations").select("id,station_ref,station_name,label").eq("connector_id", connector_id).eq("service_ref", SERVICE_REF).filter("removed_at", "is", "null").order("station_ref")
        if site_code:
            query = query.eq("station_ref", site_code)
        resp = query.execute()
        rows = (resp.data if hasattr(resp, "data") else resp.get("data")) or []
        ids, refs = set(), set()
        for row in rows:
            station_id, ref = row.get("id"), row.get("station_ref")
            if (
                type(station_id) is not int or station_id <= 0 or station_id in ids
                or not isinstance(ref, str) or not ref or ref != ref.strip() or ref in refs
                or (site_code is not None and ref != site_code)
            ):
                raise RuntimeError("Invalid or duplicate active Nodes station identity")
            ids.add(station_id)
            refs.add(ref)
        return rows

    def fetch_station_checkpoints(self, station_ids: Sequence[int]) -> Dict[int, Dict[str, Any]]:
        out: Dict[int, Dict[str, Any]] = {}
        for ids in chunked([str(value) for value in station_ids], 200):
            resp = self.raw.table("blondon_nodes_station_checkpoints").select(
                "station_id,next_due_at,last_observed_at,ingest_lag_samples,"
                "last_polled_at,last_error,species_last_observed_at,species_last_error"
            ).in_("station_id", ids).execute()
            for row in resp.data or []:
                out[int(row["station_id"])] = dict(row)
        return out

    def upsert_phenomena(
        self, connector_id: int, species: Sequence[str]
    ) -> Tuple[Dict[str, int], Dict[str, int]]:
        return upsert_nodes_phenomena(self.public, connector_id, species)

    def resolve_phenomena(
        self, connector_id: int, species: Sequence[str],
        policy_by_code: Mapping[str, Mapping[str, Any]], *, repair: bool,
    ) -> Tuple[Dict[str, int], Dict[str, int]]:
        definitions = {SPECIES_CONFIG[sp]["source_label"]: SPECIES_CONFIG[sp] for sp in species}
        property_ids = {
            label: policy_by_code[config["observed_property_code"]]["id"]
            for label, config in definitions.items()
        }
        mappings = self.core.table("observed_property_mappings").select(
            "source_label,observed_property_id,observed_property_code,mapping_kind,is_aqi_eligible"
        ).eq("connector_id", connector_id).eq("is_active", True).in_(
            "source_label", list(definitions)
        ).execute().data
        expected = [
            {
                "source_label": label,
                "observed_property_id": property_ids[label],
                "observed_property_code": config["observed_property_code"],
                "mapping_kind": config["mapping_kind"],
                "is_aqi_eligible": config["is_aqi_eligible"],
            }
            for label, config in definitions.items()
        ]
        if sorted(mappings or [], key=lambda row: row["source_label"]) != sorted(
            expected, key=lambda row: row["source_label"]
        ):
            raise RuntimeError("Nodes canonical phenomenon mappings conflict with the run policy")

        def read_ids() -> Dict[str, int]:
            rows = self.core.table("phenomena").select(
                "id,source_label,observed_property_id"
            ).eq("connector_id", connector_id).in_("source_label", list(definitions)).execute().data
            ids = {}
            for row in rows or []:
                label = row["source_label"]
                if (
                    label not in property_ids or label in ids
                    or row["observed_property_id"] != property_ids[label]
                    or type(row["id"]) is not int or row["id"] <= 0
                ):
                    raise RuntimeError("Nodes persisted phenomenon identity conflicts with the run policy")
                ids[label] = row["id"]
            return ids

        ids = read_ids()
        missing = [sp for sp in species if SPECIES_CONFIG[sp]["source_label"] not in ids]
        if missing and repair:
            created, properties = self.upsert_phenomena(connector_id, missing)
            if properties != {label: property_ids[label] for label in created}:
                raise RuntimeError("Nodes phenomenon repair returned conflicting canonical identities")
            expected_ids = ids | created
            ids = read_ids()
            if ids != expected_ids:
                raise RuntimeError("Nodes phenomenon repair did not preserve persisted identities")
        if ids.keys() != property_ids.keys():
            raise RuntimeError("Nodes persisted phenomenon identity is missing")
        return ids, property_ids

    def _read_timeseries_references(
        self, connector_id: int, refs: Sequence[str]
    ) -> Dict[str, Dict[str, Any]]:
        result: Dict[str, Dict[str, Any]] = {}
        for refs_chunk in chunked(refs, 200):
            if self.timeseries_read_database is not None:
                stored_rows = self.timeseries_read_database.read_timeseries_references(
                    connector_id, refs_chunk
                )
                lifecycle = self.core.table("timeseries").select("id,ended_at").eq(
                    "connector_id", connector_id
                ).in_("timeseries_ref", refs_chunk).execute().data
                ended_by_id = {row["id"]: row["ended_at"] for row in lifecycle or []}
                if len(ended_by_id) != len(stored_rows) or any(
                    row["id"] not in ended_by_id for row in stored_rows
                ):
                    raise RuntimeError("Nodes timeseries lifecycle read disagrees with persisted references")
                stored_rows = [
                    {**row, "ended_at": ended_by_id[row["id"]]} for row in stored_rows
                ]
            else:
                resp = self.core.table("timeseries").select(
                    ",".join((*TIMESERIES_REFERENCE_FIELDS, "ended_at"))
                ).eq("connector_id", connector_id).in_("timeseries_ref", refs_chunk).execute()
                stored_rows = resp.data or []
            for row in stored_rows:
                ref = str(row["timeseries_ref"])
                if ref not in refs_chunk or ref in result:
                    raise RuntimeError("Unexpected or duplicate stored Nodes timeseries identity")
                result[ref] = dict(row)
        return result

    def upsert_timeseries(self, rows: Sequence[Dict[str, Any]], *, repair: bool = True) -> Dict[str, int]:
        if not rows:
            return {}
        expected_by_ref = {str(row["timeseries_ref"]): row for row in rows}
        refs = list(expected_by_ref)
        if len(refs) != len(rows):
            raise RuntimeError("Duplicate generated Nodes timeseries identities")
        connector_id = rows[0]["connector_id"]
        before = self._read_timeseries_references(connector_id, refs)
        missing_rows = [row for row in rows if repair and row["timeseries_ref"] not in before]
        missing_by_station: Dict[str, List[Dict[str, Any]]] = {}
        for row in missing_rows:
            extras = row.get("extras") or {}
            station_ref = str(extras.get("site_code") or "")
            missing_by_station.setdefault(station_ref, []).append(row)
        for station_ref, station_rows in missing_by_station.items():
            self.reference_repair_attempts += 1
            try:
                self.core.table("timeseries").upsert(
                    station_rows, on_conflict="connector_id,timeseries_ref"
                ).execute()
            except Exception as exc:
                message = f"{station_ref}:{exc}"
                self.reference_repair_errors.append(message)
                LOG.error("Nodes reference repair failed for %s: %s", station_ref, exc)

        # Reuse the initial database rows only when the whole set is already valid.
        reuse_initial_references = (
            self.timeseries_read_database is not None
            and not missing_by_station
            and before.keys() == expected_by_ref.keys()
            and all(
                type(actual.get("id")) is int
                and actual["id"] > 0
                and timeseries_reference_matches(actual, expected_by_ref[ref])
                for ref, actual in before.items()
            )
            and len({actual["id"] for actual in before.values()}) == len(refs)
        )
        final = before if not repair or reuse_initial_references else self._read_timeseries_references(
            connector_id, refs
        )

        out: Dict[str, int] = {}
        unresolved: List[str] = []
        for ref, expected in expected_by_ref.items():
            actual = final.get(ref)
            if (
                actual is None or type(actual.get("id")) is not int or actual["id"] <= 0
                or not timeseries_reference_matches(actual, expected)
            ):
                unresolved.append(ref)
                continue
            if ref in before and int(actual["id"]) != int(before[ref]["id"]):
                unresolved.append(ref)
                continue
            out[ref] = int(actual["id"])
        if len(set(out.values())) != len(out):
            raise RuntimeError("Duplicate numeric Nodes timeseries identity")
        self.unresolved_timeseries_refs = unresolved
        unresolved_set = set(unresolved)
        self.missing_refs_repaired = sum(
            1 for row in missing_rows if row["timeseries_ref"] not in unresolved_set
        )
        return out

    def upsert_observations(self, rows: Sequence[Dict[str, Any]]) -> int:
        payload = [
            {
                "connector_id": row["connector_id"],
                "timeseries_id": row["timeseries_id"],
                "observed_at": row["observed_at"],
                "value": row["value"],
                "status": row["status"],
            }
            for row in rows
        ]

        def write_chunk(chunk: Sequence[Dict[str, Any]]) -> None:
            assert_eligible_rows(chunk)
            arguments = build_compact_observation_rpc_args(chunk)
            if self.observation_database is not None:
                self.observation_database.upsert_compact_observations_v1(arguments)
            else:
                self.public.rpc(
                    "uk_aq_rpc_observations_compact_upsert_v1",
                    arguments,
                ).execute()

        try:
            stats = write_observations(
                payload,
                chunk_size=max(1, len(payload)),
                connector_code=CONNECTOR_CODE,
                write_chunk=write_chunk,
                logger=LOG,
                config={
                    "minimum_attempt_runtime_ms": DEFAULT_POSTGREST_ATTEMPT_RUNTIME_MS,
                },
                request_body_bytes=lambda chunk: serialized_json_utf8_bytes(
                    build_compact_observation_rpc_args(chunk)
                ),
            )
        except IngestDbObservationWriteError as exc:
            merge_stats(self.observation_write_stats, exc.stats)
            raise
        merge_stats(self.observation_write_stats, stats)
        return int(stats["committed_rows"])

    def update_timeseries_value_bounds(self, rows: Sequence[Dict[str, Any]]) -> int:
        rows = [r for r in rows if eligible_observation(r["observed_at"])]
        grouped: Dict[int, List[Dict[str, Any]]] = {}
        for row in rows:
            grouped.setdefault(int(row["timeseries_id"]), []).append(dict(row))
        if not grouped:
            return 0

        existing: Dict[int, Dict[str, Any]] = {}
        for ids in chunked(list(grouped), 200):
            if self.timeseries_read_database is not None:
                stored_rows = self.timeseries_read_database.read_timeseries_value_bounds(ids)
            else:
                resp = self.core.table("timeseries").select(
                    "id,first_value_at,last_value_at,last_value"
                ).in_("id", [str(value) for value in ids]).execute()
                stored_rows = resp.data or []
            for row in stored_rows:
                existing[int(row["id"])] = dict(row)

        updated_ids: set[int] = set()
        latest_rows: List[Dict[str, Any]] = []
        for timeseries_id, timeseries_rows in grouped.items():
            ordered = sorted(
                timeseries_rows,
                key=lambda row: parse_iso(row.get("observed_at"))
                or datetime.min.replace(tzinfo=timezone.utc),
            )
            earliest = ordered[0]
            latest = ordered[-1]
            earliest_at = parse_iso(earliest.get("observed_at"))
            latest_at = parse_iso(latest.get("observed_at"))
            current = existing.get(timeseries_id, {})
            current_first = parse_iso(current.get("first_value_at"))
            current_last = parse_iso(current.get("last_value_at"))
            if earliest_at and (current_first is None or earliest_at < current_first):
                self.core.table("timeseries").update(
                    {"first_value_at": earliest_at.isoformat()}
                ).eq("id", timeseries_id).execute()
                updated_ids.add(timeseries_id)
            if latest_at and (current_last is None or latest_at > current_last):
                latest_rows.append({
                    "id": timeseries_id,
                    "last_value_at": latest_at.isoformat(),
                    "last_value": latest["value"],
                })
            elif (
                latest_at
                and current_last
                and latest_at == current_last
                and current.get("last_value") != latest["value"]
            ):
                latest_rows.append({
                    "id": timeseries_id,
                    "last_value_at": latest_at.isoformat(),
                    "last_value": latest["value"],
                })
        if latest_rows:
            latest_args = {
                "timeseries_ids": [row["id"] for row in latest_rows],
                "last_values": [row["last_value"] for row in latest_rows],
                "last_value_ats": [row["last_value_at"] for row in latest_rows],
            }
            LOG.info(
                "postgrest_request_metric %s",
                json.dumps(
                    {
                        "metric": "uk_aq_endpoint_egress",
                        "endpoint": "postgrest:rpc/uk_aq_rpc_timeseries_last_values_compact_update_v1",
                        "caller": "uk_aq_blondon_nodes_cloud_run",
                        "request_count": 1,
                        "request_body_bytes": serialized_json_utf8_bytes(latest_args),
                    },
                    separators=(",", ":"),
                ),
            )
            self.public.rpc(
                "uk_aq_rpc_timeseries_last_values_compact_update_v1",
                latest_args,
            ).execute()
            updated_ids.update(row["id"] for row in latest_rows)
        return len(updated_ids)

    def upsert_station_checkpoints(self, rows: Sequence[Dict[str, Any]]) -> None:
        if rows:
            self.raw.table("blondon_nodes_station_checkpoints").upsert(
                list(rows), on_conflict="station_id"
            ).execute()


def write_secondary_rows(
    observs_writer: Optional[ObservsWriter],
    rows_chunks: Sequence[Sequence[Dict[str, Any]]],
    station_ref: str,
    species: str,
) -> Dict[str, Any]:
    stats: Dict[str, Any] = {
        "written": 0,
        "enqueued": 0,
        "pubsub_observs": 0,
        "errors": [],
    }
    if observs_writer is None:
        return stats
    for rows_chunk in rows_chunks:
        try:
            chunk_stats = observs_writer.write([r for r in rows_chunk if eligible_observation(r["observed_at"])])
            stats["written"] += chunk_stats["written"]
            stats["enqueued"] += chunk_stats["enqueued"]
            stats["pubsub_observs"] += chunk_stats["pubsub_observs"]
        except Exception as exc:
            message = f"{station_ref}/{species}: {exc}"
            stats["errors"].append(message)
            LOG.warning(
                "Secondary Observs write failed for %s %s: %s",
                station_ref,
                species,
                exc,
            )
    return stats


def deduplicate_source_rows(
    rows: Sequence[Dict[str, Any]],
    station_ref: str,
    species: str,
) -> Tuple[List[Dict[str, Any]], int, int]:
    grouped: Dict[Tuple[int, str], List[Tuple[int, Dict[str, Any]]]] = {}
    for source_index, row in enumerate(rows):
        identity = (int(row["timeseries_id"]), str(row["observed_at"]))
        grouped.setdefault(identity, []).append((source_index, row))

    winners: List[Tuple[int, Dict[str, Any]]] = []
    duplicate_rows_deduplicated = 0
    conflicting_duplicate_timestamps = 0
    for (_timeseries_id, observed_at), candidates in grouped.items():
        winner_index, winner = candidates[-1]
        winners.append((winner_index, winner))
        duplicate_rows_deduplicated += len(candidates) - 1
        if len(candidates) < 2:
            continue

        first = candidates[0][1]
        value_differed = any(
            candidate[1]["value"] != first["value"] for candidate in candidates[1:]
        )
        status_differed = any(
            candidate[1]["status"] != first["status"] for candidate in candidates[1:]
        )
        if value_differed or status_differed:
            conflicting_duplicate_timestamps += 1
            LOG.warning(
                "Nodes source conflicting duplicate timestamp "
                "station_ref=%s species=%s observed_at=%s "
                "value_differed=%s status_differed=%s candidate_count=%s",
                station_ref[:100],
                species[:50],
                observed_at[:40],
                value_differed,
                status_differed,
                len(candidates),
            )

    winners.sort(key=lambda item: item[0])
    return (
        [winner for _source_index, winner in winners],
        duplicate_rows_deduplicated,
        conflicting_duplicate_timestamps,
    )


def build_rows(
    payload: Sequence[Dict[str, Any]],
    timeseries_id: int,
    connector_id: int,
    station_id: int,
    station_ref: str,
    species: str,
) -> Tuple[List[Dict[str, Any]], int, Optional[str], Optional[float], int, int]:
    candidate_rows = []
    nulls = 0
    for entry in payload:
        value = coerce_float(entry.get("ScaledValue"))
        if value is None:
            nulls += 1; continue
        observed = parse_iso(entry.get("DateTime"))
        if observed is None or not eligible_observation(observed):
            continue
        meta = {k: entry.get(k) for k in ("Units", "RatificationStatus", "Source", "Duration", "SensorContract") if entry.get(k) is not None}
        status = entry.get("RatificationStatus")
        if status is not None:
            status = str(status).strip() or None
        candidate_rows.append({"connector_id": connector_id, "station_id": station_id, "timeseries_id": timeseries_id, "observed_at": observed.isoformat(), "value": value, "status": status, "metadata": meta, "species": species})

    rows, duplicate_rows_deduplicated, conflicting_duplicate_timestamps = (
        deduplicate_source_rows(candidate_rows, station_ref, species)
    )
    last_at: Optional[datetime] = None
    last_value: Optional[float] = None
    for row in rows:
        observed = parse_iso(row["observed_at"])
        if observed is None or not eligible_observation(observed):
            continue
        if last_at is None or observed > last_at:
            last_at = observed
            last_value = row["value"]
    return (
        rows,
        nulls,
        (last_at.isoformat() if last_at else None),
        last_value,
        duplicate_rows_deduplicated,
        conflicting_duplicate_timestamps,
    )


def select_due_stations(
    stations: Sequence[Dict[str, Any]],
    checkpoints: Dict[int, Dict[str, Any]],
    now: datetime,
    bypass_due: bool,
    limit: Optional[int],
    use_pooled_schedule: bool = True,
) -> List[Dict[str, Any]]:
    due = []
    for station in stations:
        checkpoint = checkpoints.get(int(station["id"]), {})
        last_polled = parse_iso(checkpoint.get("last_polled_at"))
        next_due = parse_iso(checkpoint.get("next_due_at"))
        if not use_pooled_schedule:
            # A prior due time may include an excluded species and pooled lag.
            prompt_due = last_polled + timedelta(minutes=5) if last_polled else None
            next_due = min(next_due, prompt_due) if next_due and prompt_due else prompt_due
        if not bypass_due and next_due is not None and next_due > now:
            continue
        order = (
            last_polled is not None,
            last_polled or datetime.min.replace(tzinfo=timezone.utc),
            next_due is not None,
            next_due or datetime.min.replace(tzinfo=timezone.utc),
            str(station.get("station_ref") or ""),
        )
        due.append((order, station))

    due.sort(key=lambda entry: entry[0])
    return [station for _, station in due[:limit]]


def json_object(value: Any) -> Dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def lag_samples(value: Any) -> List[int]:
    if not isinstance(value, list):
        return []
    samples = []
    for item in value:
        if isinstance(item, bool):
            continue
        try:
            sample = int(item)
        except (TypeError, ValueError):
            continue
        if sample >= 0:
            samples.append(sample)
    return samples[-10:]


def emit_run_summary(summary: Dict[str, Any]) -> None:
    print(
        "RUN_SUMMARY_JSON "
        + json.dumps(summary, separators=(",", ":"), sort_keys=True),
        flush=True,
    )


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Ingest Breathe London Nodes observations.")
    p.add_argument("--api-key", help="API key override; defaults to BLONDON_NODES_API_KEY.")
    p.add_argument("--start-time", help="Manual UTC start time; normal runs use checkpoints and connector poll_window_hours.")
    p.add_argument("--end-time", help="Manual UTC end time; default now UTC.")
    p.add_argument("--site-code", help="Limit to one SiteCode/station_ref.")
    p.add_argument("--species", help="Comma-separated species (default: PM25,NO2,PM25Index,NO2Index).")
    p.add_argument("--dry-run", action="store_true", help="Fetch/build rows without Supabase writes or Pub/Sub publishes.")
    p.add_argument("--max-stations", type=int, help="Safety limit for station count.")
    p.add_argument("--max-api-calls", type=int, help="Safety limit for /SensorData calls.")
    p.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    p.add_argument("--sleep-seconds", type=float, default=DEFAULT_SLEEP_SECONDS)
    p.add_argument("--overlap-minutes", type=int, default=DEFAULT_OVERLAP_MINUTES)
    return p.parse_args()


def run_ingest(
    args: argparse.Namespace, raw_capture: NodesRawCapture, *, scheduled: bool = False
) -> int:
    load_retention("blondon_nodes")
    run_started = time.monotonic()
    days = retention_days()
    requested_species = parse_species(args.species)
    if not requested_species:
        raise SystemExit("No valid species selected.")
    api_key = (args.api_key or os.getenv("BLONDON_NODES_API_KEY") or "").strip()
    if not api_key:
        raise SystemExit("BLONDON_NODES_API_KEY is required; no sensible default exists for an API credential.")
    writer = SupabaseWriter()
    connector = writer.fetch_connector()
    connector_id = int(connector["id"])
    connector_disabled = connector.get("poll_enabled") is False and not (args.start_time or args.site_code)
    policy = () if connector_disabled else writer.load_property_policy()
    policy_by_code = {row["code"]: row for row in policy}
    enabled_species = {
        sp for sp, config in SPECIES_CONFIG.items()
        if policy_by_code and policy_by_code[config["observed_property_code"]]["poll_enabled"]
    }
    species = [sp for sp in requested_species if sp in enabled_species]
    use_pooled_schedule = len(enabled_species) == len(DEFAULT_SPECIES)

    def recent_recovery(skip_reason: Optional[str] = None) -> Dict[str, Any]:
        if skip_reason is None and (
            not scheduled or args.dry_run or any((args.site_code, args.start_time, args.end_time,
                                                 args.species, args.max_stations, args.max_api_calls))
        ):
            skip_reason = "manual_or_dry_run"
        return run_recent_recovery(
            writer=writer, api_key=api_key, raw_capture=raw_capture,
            client_factory=BreatheLondonNodesClient, build_rows=build_rows,
            observs_factory=ObservsWriter, run_started=run_started,
            skip_reason=skip_reason, policy=policy, connector_id=connector_id, service_ref=SERVICE_REF,
        )

    def skip(reason: str) -> int:
        recovery = recent_recovery(None if reason == "no_due_stations" else reason)
        raw_capture.finalize_safely()
        emit_run_summary(
            {
                "ok": True,
                "connector_id": connector_id,
                "connector_code": CONNECTOR_CODE,
                "run_status": "skipped",
                "run_message": reason,
                "last_observed_at": None,
                "stations_selected": 0,
                "stations_processed": 0,
                "stations_updated": 0,
                "series_polled": 0,
                "api_calls": 0,
                "timeseries_updated": 0,
                "observations_upserted": 0,
                "cross_database_transaction": False,
                "observations_rows_input": 0,
                "observations_rows_prepared": 0,
                "observs_rows_prepared": 0,
                "observs_written": 0,
                "observs_enqueued": 0,
                "observs_receipts_upserted": 0,
                "pubsub_observs": 0,
                "secondary_errors": [],
                "secondary_error_count": 0,
                "secondary_error_message": None,
                "observs_error_count": 0,
                "observs_error_message": None,
                "null_values_skipped": 0,
                "source_duplicate_rows_deduplicated": 0,
                "source_conflicting_duplicate_timestamps": 0,
                "empty_series": 0,
                "checkpoints": 0,
                "partial": False,
                "stopped_reason": reason,
                "dry_run": args.dry_run,
                "recovery": recovery,
                **raw_capture.summary_fields(),
            }
        )
        return 0

    if connector_disabled:
        LOG.info("Connector blondon_nodes poll_enabled=false; exiting normal scheduled run.")
        return skip("poll_disabled")
    if not species:
        return skip("no_eligible_species")
    all_stations = writer.fetch_active_stations(connector_id, args.site_code)
    checkpoints = writer.fetch_station_checkpoints(
        [int(station["id"]) for station in all_stations]
    )
    selection_time = utcnow()
    stations = select_due_stations(
        all_stations,
        checkpoints,
        selection_time,
        bypass_due=bool(args.site_code or args.start_time),
        limit=args.max_stations,
        use_pooled_schedule=use_pooled_schedule,
    )
    LOG.info(
        "Selected %s of %s active blondon_nodes stations.",
        len(stations),
        len(all_stations),
    )
    if not stations:
        return skip("no_due_stations")
    stations_selected = len(stations)
    phenomenon_ids, observed_property_ids = writer.resolve_phenomena(
        connector_id, species, policy_by_code, repair=not args.dry_run
    )
    ts_rows = build_nodes_timeseries_rows(
        stations,
        connector_id=connector_id,
        phenomenon_ids=phenomenon_ids,
        observed_property_ids=observed_property_ids,
        service_ref=SERVICE_REF,
        species=species,
    )
    ts_ids = writer.upsert_timeseries(ts_rows, repair=not args.dry_run)
    unresolved_timeseries_refs = writer.unresolved_timeseries_refs
    isolated_station_refs = sorted({ref.rsplit(":", 1)[0] for ref in unresolved_timeseries_refs})
    if isolated_station_refs and len(isolated_station_refs) >= stations_selected:
        raise RuntimeError(
            "All selected Nodes stations have unresolved timeseries identities: "
            + ",".join(unresolved_timeseries_refs[:10])
        )
    if isolated_station_refs:
        LOG.error("Isolating Nodes stations with unresolved references: %s", isolated_station_refs)
        stations = [row for row in stations if str(row["station_ref"]) not in set(isolated_station_refs)]
    client = BreatheLondonNodesClient(api_key, raw_capture=raw_capture)
    secondary_errors: List[str] = []
    secondary_error_count = 0
    try:
        observs_writer: Optional[ObservsWriter] = ObservsWriter(writer.client)
    except Exception as exc:
        observs_writer = None
        secondary_error_count += 1
        secondary_errors.append(f"observs_writer_init: {exc}")
        LOG.warning("Secondary Observs writer initialization failed: %s", exc)
    if args.end_time and parse_iso(args.end_time) is None:
        raise ValueError("Invalid --end-time")
    if args.start_time and parse_iso(args.start_time) is None:
        raise ValueError("Invalid --start-time")
    end_time = floor_to_minute(min(parse_iso(args.end_time) or utcnow(), utcnow()))
    poll_hours = float(connector.get("poll_window_hours") or 6)
    earliest = retention_start(utcnow(), days)
    if end_time <= earliest:
        raise ValueError("Requested Nodes end time is outside IngestDB retention")
    default_start = max(earliest, floor_to_minute(utcnow()) - timedelta(
        hours=max(poll_hours, 0.1)
    ))
    explicit_start = parse_iso(args.start_time)
    if args.start_time and explicit_start is None:
        raise ValueError("Invalid --start-time")
    raw_capture.record_context(
        {
            "connector_code": CONNECTOR_CODE,
            "connector_id": connector_id,
            "selected_species": species,
            "selected_station_count": stations_selected,
            "run_end_time": end_time.isoformat(),
            "explicit_start_time": (
                explicit_start.isoformat() if explicit_start is not None else None
            ),
            "poll_window_hours": poll_hours,
            "overlap_minutes": args.overlap_minutes,
            "dry_run": args.dry_run,
        }
    )
    api_calls = observations_input = observations_upserted = 0
    null_values_skipped = empty_series = pub_obs = 0
    source_duplicate_rows_deduplicated = 0
    source_conflicting_duplicate_timestamps = 0
    observs_rows_prepared = observs_written = observs_enqueued = 0
    stations_processed = 0
    stopped_reason: Optional[str] = None
    had_species_errors = False
    checkpoint_rows: List[Dict[str, Any]] = []
    written_observation_rows: List[Dict[str, Any]] = []
    for st in stations:
        if args.max_api_calls is not None and api_calls >= args.max_api_calls:
            LOG.warning("Stopping at --max-api-calls=%s", args.max_api_calls)
            stopped_reason = "max_api_calls"
            break
        station_ref = str(st["station_ref"]); station_id = int(st["id"])
        checkpoint = checkpoints.get(station_id, {})
        species_last_observed = json_object(checkpoint.get("species_last_observed_at"))
        species_last_error = json_object(checkpoint.get("species_last_error"))
        station_errors: Dict[str, str] = {}
        successful_last_observed: List[datetime] = []
        station_incomplete = False
        station_polled_at = utcnow()
        station_start_calls = api_calls
        for sp in species:
            if args.max_api_calls is not None and api_calls >= args.max_api_calls:
                LOG.warning("Stopping at --max-api-calls=%s", args.max_api_calls)
                station_incomplete = True
                stopped_reason = "max_api_calls"
                break
            ts_ref = f"{station_ref}:{sp}"
            ts_id = ts_ids[ts_ref]
            species_checkpoint = parse_iso(species_last_observed.get(sp))
            station_checkpoint = parse_iso(checkpoint.get("last_observed_at"))
            checkpoint_start = species_checkpoint or (station_checkpoint if use_pooled_schedule else None)
            start_time = explicit_start or max(
                (
                    checkpoint_start - timedelta(minutes=max(args.overlap_minutes, 0))
                    if checkpoint_start
                    else default_start
                ),
                default_start,
            )
            start_time = bounded_start(floor_to_minute(start_time))
            if start_time >= end_time:
                continue
            last_at = None
            last_value = None
            try:
                api_calls += 1
                payload = client.sensor_data(station_ref, sp, start_time, end_time)
                if not payload:
                    empty_series += 1
                (
                    rows,
                    nulls,
                    last_at,
                    last_value,
                    duplicate_rows_deduplicated,
                    conflicting_duplicate_timestamps,
                ) = build_rows(
                    payload,
                    int(ts_id),
                    connector_id,
                    station_id,
                    station_ref,
                    sp,
                )
                rows = [row for row in rows if eligible_timestamp(
                    parse_iso(row["observed_at"]), utcnow(), days
                )]
                if rows:
                    newest = max(rows, key=lambda row: row["observed_at"])
                    last_at = newest["observed_at"]
                    last_value = newest["value"]
                else:
                    last_at = last_value = None
                null_values_skipped += nulls
                source_duplicate_rows_deduplicated += duplicate_rows_deduplicated
                source_conflicting_duplicate_timestamps += conflicting_duplicate_timestamps
                observations_input += len(rows)
                if rows and not args.dry_run:
                    rows_chunks = [
                        rows[index:index + args.batch_size]
                        for index in range(0, len(rows), args.batch_size)
                    ]
                    committed_chunks = []
                    for rows_chunk in rows_chunks:
                        assert_eligible_rows(rows_chunk)
                        writer.upsert_observations(rows_chunk)
                        committed_chunks.append(rows_chunk)
                        observations_upserted += len(rows_chunk)
                        written_observation_rows.extend(rows_chunk)
                    if last_at and eligible_observation(last_at) and last_value is not None:
                        parsed_last_at = parse_iso(last_at)
                        if use_pooled_schedule or species_checkpoint is None or (
                            parsed_last_at is not None and parsed_last_at >= species_checkpoint
                        ):
                            species_last_observed[sp] = last_at
                        if parsed_last_at:
                            successful_last_observed.append(parsed_last_at)
                    observs_rows_prepared += sum(len(chunk) for chunk in committed_chunks)
                    observs_stats = write_secondary_rows(
                        observs_writer,
                        committed_chunks,
                        station_ref,
                        sp,
                    )
                    observs_written += observs_stats["written"]
                    observs_enqueued += observs_stats["enqueued"]
                    pub_obs += observs_stats["pubsub_observs"]
                    chunk_errors = observs_stats["errors"]
                    secondary_error_count += len(chunk_errors)
                    remaining_error_slots = max(0, 50 - len(secondary_errors))
                    secondary_errors.extend(
                        chunk_errors[:remaining_error_slots]
                    )
                species_last_error.pop(sp, None)
            except Exception as exc:
                error = str(exc)
                had_species_errors = True
                station_errors[sp] = error
                species_last_error[sp] = error
                LOG.warning("Failed %s %s: %s", station_ref, sp, exc)
                if isinstance(exc, IngestDbObservationWriteError):
                    raise
            if args.sleep_seconds:
                time.sleep(args.sleep_seconds)

        if api_calls == station_start_calls:
            continue
        previous_last_observed = parse_iso(checkpoint.get("last_observed_at"))
        successful_last_observed = [at for at in successful_last_observed if eligible_observation(at)]
        latest_success = max(successful_last_observed) if successful_last_observed else None
        station_last_observed = max(
            [value for value in (previous_last_observed, latest_success) if value is not None],
            default=None,
        )
        if use_pooled_schedule:
            samples = lag_samples(checkpoint.get("ingest_lag_samples"))
        else:
            # The ten retained samples have no per-species provenance.
            samples = checkpoint.get("ingest_lag_samples", [])
        if use_pooled_schedule and latest_success is not None:
            samples.append(max(0, round((station_polled_at - latest_success).total_seconds())))
            samples = samples[-10:]

        if station_errors or station_incomplete:
            next_due_at = station_polled_at + timedelta(minutes=5)
        elif not use_pooled_schedule or len(samples) < 10 or station_last_observed is None:
            next_due_at = station_polled_at + timedelta(minutes=5)
        else:
            next_due_at = station_last_observed + timedelta(
                seconds=3600 + min(samples)
            )

        checkpoint_rows.append(
            {
                "station_id": station_id,
                "next_due_at": next_due_at.isoformat(),
                "last_observed_at": (
                    station_last_observed.isoformat()
                    if station_last_observed is not None
                    else None
                ),
                "ingest_lag_samples": samples,
                "last_polled_at": station_polled_at.isoformat(),
                "last_error": (
                    "; ".join(f"{sp}: {error}" for sp, error in station_errors.items())
                    if station_errors
                    else None
                ),
                "species_last_observed_at": species_last_observed,
                "species_last_error": species_last_error,
                "updated_at": station_polled_at.isoformat(),
            }
        )
        stations_processed += 1
    timeseries_updated = 0
    if not args.dry_run:
        timeseries_updated = writer.update_timeseries_value_bounds(
            written_observation_rows
        )
        writer.upsert_station_checkpoints(checkpoint_rows)
    last_observed_at = None
    if written_observation_rows:
        last_observed_at = max(
            str(row["observed_at"]) for row in written_observation_rows
        )
    partial = had_species_errors or stopped_reason is not None or bool(isolated_station_refs)
    if partial:
        run_status = "partial"
        if isolated_station_refs:
            run_message = "reference_station_isolation"
            if stopped_reason:
                run_message += f":{stopped_reason}"
        else:
            run_message = stopped_reason or "species_errors"
    elif args.dry_run:
        run_status = "dry_run"
        run_message = "ok"
    elif secondary_error_count:
        run_status = "succeeded"
        run_message = "secondary_errors"
    else:
        run_status = "succeeded"
        run_message = "ok"
    secondary_error_message = (
        "; ".join(secondary_errors)[:4000] if secondary_errors else None
    )
    recovery = recent_recovery("normal_ingest_incomplete" if partial else None)
    raw_capture.finalize_safely()
    summary = {
        "ok": True,
        "connector_id": connector_id,
        "connector_code": CONNECTOR_CODE,
        "run_status": run_status,
        "run_message": run_message,
        "last_observed_at": last_observed_at,
        "stations_selected": stations_selected,
        "stations_processed": stations_processed,
        "stations_updated": len(checkpoint_rows) if not args.dry_run else 0,
        "series_polled": api_calls,
        "timeseries_updated": timeseries_updated,
        "observations_upserted": writer.observation_write_stats["committed_rows"],
        "ingestdb_observation_write": writer.observation_write_stats,
        "cross_database_transaction": False,
        "observations_rows_input": observations_input,
        "observations_rows_prepared": observations_input,
        "observs_rows_prepared": observs_rows_prepared,
        "observs_written": observs_written,
        "observs_enqueued": observs_enqueued,
        "observs_receipts_upserted": 0,
        "pubsub_observs": pub_obs,
        "secondary_errors": secondary_errors,
        "secondary_error_count": secondary_error_count,
        "secondary_error_message": secondary_error_message,
        "observs_error_count": secondary_error_count,
        "observs_error_message": secondary_error_message,
        "null_values_skipped": null_values_skipped,
        "source_duplicate_rows_deduplicated": source_duplicate_rows_deduplicated,
        "source_conflicting_duplicate_timestamps": source_conflicting_duplicate_timestamps,
        "empty_series": empty_series,
        "checkpoints": len(checkpoint_rows) if not args.dry_run else 0,
        "partial": partial,
        "reference_repair_attempts": writer.reference_repair_attempts,
        "missing_refs_repaired": writer.missing_refs_repaired,
        "isolated_station_count": len(isolated_station_refs),
        "isolated_station_refs": isolated_station_refs[:100],
        "unresolved_timeseries_refs": unresolved_timeseries_refs[:200],
        "reference_repair_errors": writer.reference_repair_errors[:100],
        "stopped_reason": stopped_reason,
        "dry_run": args.dry_run,
        "recovery": recovery,
        **raw_capture.summary_fields(),
    }
    LOG.info(
        "Nodes ingest complete stations=%s species=%s api_calls=%s observations=%s "
        "null_values_skipped=%s empty_series=%s checkpoints=%s "
        "pubsub_observs=%s secondary_errors=%s dry_run=%s",
        len(stations), len(species), api_calls,
        writer.observation_write_stats["committed_rows"],
        null_values_skipped, empty_series, len(checkpoint_rows),
        pub_obs, secondary_error_count, args.dry_run,
    )
    emit_run_summary(summary)
    return 0


def main(*, scheduled: bool = False) -> int:
    args = parse_args()
    raw_capture = NodesRawCapture.from_environment()
    try:
        return run_ingest(args, raw_capture, scheduled=scheduled)
    finally:
        raw_capture.finalize_safely()


if __name__ == "__main__":
    try:
        raise SystemExit(main(scheduled=globals().get("_scheduled_cloud_run_child") is True))
    finally:
        flush_service_egress_metrics()
