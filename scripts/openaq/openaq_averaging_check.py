#!/usr/bin/env python3
"""
Check how long a period each OpenAQ value covers and store it in IngestDB.

Some OpenAQ series publish a rolling average (for example a 24-hour mean) as a
new value every hour. This stores OpenAQ's coverage.observedInterval under
timeseries.metadata.openaq_averaging. The database derives eligibility from it.

Run after openaq_list_stations.py, using its JSON output:
  python3 scripts/openaq/openaq_averaging_check.py --catalogue openaq_stations.json
"""

import argparse
import json
import logging
import os
import random
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

import requests

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.openaq import openaq_list_stations as openaq  # noqa: E402

LOG = logging.getLogger("openaq_averaging_check")

POLLUTANTS = ["pm25", "pm10", "no2", "o3", "so2"]
CALLER = "openaq_averaging_check"
DEFAULT_MAX_REQUESTS = 300
MIN_REQUEST_INTERVAL_SECONDS = 60.0 / 20
REQUEST_TIMEOUT_SECONDS = 30
# Leaves the 90-minute Daily Stations job time for its other stages.
MAX_RUNTIME_SECONDS = 35 * 60
ACTIVE_WITHIN = timedelta(hours=48)
RECHECK_AFTER = timedelta(days=7)
LOOKBACK = timedelta(hours=48)

# Keep in step with uk_aq_core.openaq_policy_catalogue_v1.
INTERVAL_PATTERN = re.compile(r"([0-9]{1,6}):([0-5][0-9]):([0-5][0-9](?:\.[0-9]{1,6})?)")


class SourceCheckFailed(Exception):
    """One request gave no usable answer. Nothing is stored for it."""


class SourceStopped(Exception):
    """OpenAQ refused the key or the request rate, so stop asking."""


def interval_seconds(value: Any) -> Optional[float]:
    match = INTERVAL_PATTERN.fullmatch(value) if isinstance(value, str) else None
    if not match:
        return None
    return int(match[1]) * 3600 + int(match[2]) * 60 + float(match[3])


def is_excluded(value: Any) -> bool:
    seconds = interval_seconds(value)
    return seconds is not None and seconds > 3600


def is_unreadable(value: Any) -> bool:
    return value is not None and interval_seconds(value) is None


def parse_time(value: Any, now: datetime) -> Optional[datetime]:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return min(parsed, now)


def iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def max_requests() -> int:
    raw = (os.getenv("OPENAQ_AVERAGING_CHECK_MAX_REQUESTS") or "").strip()
    if not raw:
        return DEFAULT_MAX_REQUESTS
    if not re.fullmatch(r"[0-9]{1,6}", raw):
        raise RuntimeError("OPENAQ_AVERAGING_CHECK_MAX_REQUESTS must be a whole number")
    return int(raw)


def load_location_times(path: str, now: datetime) -> Dict[str, Optional[datetime]]:
    # stations.last_seen_at falls back to the run time, so it cannot show activity.
    with open(path, encoding="utf-8") as handle:
        stations = json.load(handle)["stations"]
    if not stations:
        raise RuntimeError("The OpenAQ catalogue file has no stations")
    return {
        str(station["station_ref"]): parse_time(station.get("datetime_last_utc"), now)
        for station in stations
    }


def load_series(writer: openaq.DbWriter) -> List[Dict[str, Any]]:
    with writer.conn, writer.conn.cursor() as cursor:
        cursor.execute(
            """
            select t.id, t.timeseries_ref, s.station_ref, op.code, t.last_value_at,
                   t.metadata->'openaq_averaging'
            from uk_aq_core.timeseries t
            join uk_aq_core.connectors c on c.id = t.connector_id
            join uk_aq_core.stations s
              on s.id = t.station_id and s.connector_id = c.id and s.service_ref = t.service_ref
            left join uk_aq_core.phenomena ph on ph.id = t.phenomenon_id
            join uk_aq_core.observed_properties op
              on op.id = coalesce(t.observed_property_id, ph.observed_property_id)
            where c.connector_code = %s
              and t.service_ref = %s
              and s.removed_at is null
              and op.code = any(%s)
            """,
            (openaq.OPENAQ_CONNECTOR_CODE, openaq.OPENAQ_SERVICE_REF, POLLUTANTS),
        )
        rows = cursor.fetchall()
    series = []
    for timeseries_id, ref, station_ref, code, last_value_at, stored in rows:
        stored = stored if isinstance(stored, dict) else {}
        series.append(
            {
                "id": timeseries_id,
                "ref": str(ref),
                "station_ref": str(station_ref),
                "code": code,
                "last_value_at": last_value_at,
                "interval": stored.get("observed_interval"),
                "checked_at": stored.get("checked_at"),
            }
        )
    return series


def due_priority(row: Dict[str, Any], active: bool, now: datetime) -> Optional[int]:
    checked_at = parse_time(row["checked_at"], now)
    stale = checked_at is None or now - checked_at > RECHECK_AFTER
    if is_excluded(row["interval"]):
        if active:
            return 1
        return 4 if stale else None
    if checked_at is None:
        return 2 if active else 5
    return 3 if active and stale else None


def start_time(
    row: Dict[str, Any], location_last: Optional[datetime], now: datetime
) -> Optional[datetime]:
    own_last = row["last_value_at"]
    if row["interval"] is None and own_last:
        # A quiet sensor on an active location has nothing near the location's
        # latest time, so look for its first period near its own last reading.
        latest = own_last
    else:
        # An excluded series stops receiving readings here, so its own last
        # reading alone would keep returning an old period.
        latest = max((value for value in (own_last, location_last) if value), default=None)
    return min(latest, now) - LOOKBACK if latest else None


def reserve_token(writer: openaq.DbWriter) -> bool:
    # Always enforced: this optional check never uses the fail-open settings.
    for attempt in range(4):
        budget = writer.reserve_openaq_token_budget(
            tokens=1,
            budget_key=openaq.OPENAQ_SHARED_BUDGET_KEY,
            caller=CALLER,
            minute_limit=openaq.OPENAQ_SHARED_BUDGET_MINUTE_LIMIT,
            hour_limit=openaq.OPENAQ_SHARED_BUDGET_HOUR_LIMIT,
        )
        if budget.get("granted") is True:
            return True
        # Ingest polls while this runs, so a full minute is normal.
        if budget.get("reason") != "minute_limit" or attempt == 3:
            break
        time.sleep((budget.get("retry_after_seconds") or 60) + 1)
    LOG.warning(
        "OpenAQ shared token budget denied (reason=%s); stopping checks for this run.",
        budget.get("reason"),
    )
    return False


def fetch_interval(
    session: requests.Session, ref: str, since: Optional[datetime]
) -> Optional[str]:
    """Return coverage.observedInterval as received, or None if there is no value."""
    params: Dict[str, Any] = {"limit": 1}
    if since:
        params["datetime_from"] = iso(since)
    try:
        # A redirect would be a second request without its own token.
        response = session.get(
            f"{openaq.OPENAQ_BASE_URL}/sensors/{quote(ref, safe='')}/measurements",
            params=params,
            timeout=REQUEST_TIMEOUT_SECONDS,
            allow_redirects=False,
        )
        if response.status_code in (401, 403, 429):
            raise SourceStopped(f"HTTP {response.status_code}")
        if response.status_code != 200:
            raise SourceCheckFailed(f"HTTP {response.status_code}")
        payload = response.json()
    except (requests.RequestException, ValueError) as exc:
        raise SourceCheckFailed(type(exc).__name__) from None
    results = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(results, list):
        raise SourceCheckFailed("invalid response")
    if not results:
        return None
    coverage = results[0].get("coverage") if isinstance(results[0], dict) else None
    interval = coverage.get("observedInterval") if isinstance(coverage, dict) else None
    if interval is None:
        return None
    if not isinstance(interval, str) or len(interval) > 64 or not interval.isprintable():
        raise SourceCheckFailed("invalid observedInterval")
    return interval


def store_result(
    writer: openaq.DbWriter, timeseries_id: int, interval: Optional[str], checked_at: str
) -> None:
    result = {"checked_at": checked_at}
    if interval is not None:
        result["observed_interval"] = interval
    with writer.conn, writer.conn.cursor() as cursor:
        # Merge inside the key too, so an empty check keeps the stored interval.
        cursor.execute(
            """
            update uk_aq_core.timeseries
            set metadata = metadata || jsonb_build_object(
              'openaq_averaging',
              '{"observed_interval": null}'::jsonb
              || case when jsonb_typeof(metadata->'openaq_averaging') = 'object'
                   then metadata->'openaq_averaging' else '{}'::jsonb end
              || %s::jsonb
            )
            where id = %s
            """,
            (json.dumps(result), timeseries_id),
        )
        if cursor.rowcount != 1:
            raise RuntimeError("OpenAQ timeseries row was not updated")


def describe(row: Dict[str, Any]) -> str:
    return (
        f"timeseries_id={row['id']} sensor={row['ref']} station_ref={row['station_ref']} "
        f"pollutant={row['code']} observed_interval={row['interval']!r}"
    )


def run_checks(
    writer: openaq.DbWriter,
    session: requests.Session,
    due: List[Dict[str, Any]],
    location_times: Dict[str, Optional[datetime]],
    request_limit: int,
    counts: Dict[str, int],
) -> None:
    started = time.monotonic()
    next_request_at = started
    for row in due[:request_limit]:
        delay = max(0.0, next_request_at - time.monotonic())
        if time.monotonic() + delay - started >= MAX_RUNTIME_SECONDS:
            LOG.warning("Run time limit reached; leaving the rest for later runs.")
            return
        time.sleep(delay)
        if not reserve_token(writer):
            return
        next_request_at = time.monotonic() + MIN_REQUEST_INTERVAL_SECONDS
        counts["requests"] += 1
        now = openaq.utcnow()
        since = start_time(row, location_times.get(row["station_ref"]), now)
        try:
            interval = fetch_interval(session, row["ref"], since)
        except SourceStopped as exc:
            counts["failed"] += 1
            LOG.warning("OpenAQ refused a request (%s); stopping checks for this run.", exc)
            return
        except SourceCheckFailed as exc:
            counts["failed"] += 1
            LOG.warning("Check failed (%s): %s", exc, describe(row))
            continue

        store_result(writer, row["id"], interval, iso(now))
        counts["checked"] += 1
        row["checked"] = True
        if interval is None:
            counts["empty"] += 1
            continue
        was_excluded = is_excluded(row["interval"])
        row["interval"] = interval
        if is_excluded(interval) and not was_excluded:
            counts["newly_excluded"] += 1
            LOG.info("Newly excluded, for operator review: %s", describe(row))
        elif was_excluded and not is_excluded(interval):
            counts["restored"] += 1
            LOG.info("Restored: %s", describe(row))


def due_series(
    series: List[Dict[str, Any]],
    location_times: Dict[str, Optional[datetime]],
    now: datetime,
) -> List[Dict[str, Any]]:
    ranked: List[Tuple[int, str, float, Dict[str, Any]]] = []
    for row in series:
        # OpenAQ's location time can be months behind its sensors (DEFRA),
        # so our own last reading also counts.
        seen = [t for t in (location_times.get(row["station_ref"]), row["last_value_at"]) if t]
        active = bool(seen) and now - max(seen) <= ACTIVE_WITHIN
        priority = due_priority(row, active, now)
        if priority is not None:
            checked_at = parse_time(row["checked_at"], now)
            # Oldest check first. The random part stops series that always fail
            # from holding the front of the queue every day.
            ranked.append((priority, iso(checked_at) if checked_at else "", random.random(), row))
    ranked.sort(key=lambda item: item[:3])
    LOG.info(
        "Due by priority: %s",
        {level: sum(item[0] == level for item in ranked) for level in range(1, 6)},
    )
    return [item[3] for item in ranked]


def main() -> int:
    parser = argparse.ArgumentParser(description="Check OpenAQ averaging periods.")
    parser.add_argument(
        "--catalogue",
        required=True,
        help="JSON output of openaq_list_stations.py from the same run.",
    )
    args = parser.parse_args()
    request_limit = max_requests()
    if not openaq.OPENAQ_API_KEY:
        raise RuntimeError("OPENAQ_API_KEY is required.")
    if not openaq.SUPABASE_DB_URL:
        raise RuntimeError("SUPABASE_DB_URL (or DATABASE_URL) is required.")
    now = openaq.utcnow()
    location_times = load_location_times(args.catalogue, now)

    writer = openaq.DbWriter(openaq.SUPABASE_DB_URL)
    try:
        series = load_series(writer)
        due = due_series(series, location_times, now)
        counts = dict.fromkeys(
            ("requests", "checked", "empty", "failed", "newly_excluded", "restored"), 0
        )
        with requests.Session() as session:
            session.headers.update(
                {
                    "User-Agent": openaq.OPENAQ_USER_AGENT,
                    "Accept": "application/json",
                    "X-API-Key": openaq.OPENAQ_API_KEY,
                }
            )
            try:
                run_checks(writer, session, due, location_times, request_limit, counts)
            finally:
                for row in series:
                    if is_unreadable(row["interval"]):
                        LOG.warning("Unreadable period, treated as eligible: %s", describe(row))
                LOG.info(
                    "Averaging check: series=%s request_limit=%s requests=%s checked=%s empty=%s "
                    "failed=%s excluded=%s newly_excluded=%s restored=%s unreadable=%s still_due=%s",
                    len(series),
                    request_limit,
                    counts["requests"],
                    counts["checked"],
                    counts["empty"],
                    counts["failed"],
                    sum(is_excluded(row["interval"]) for row in series),
                    counts["newly_excluded"],
                    counts["restored"],
                    sum(is_unreadable(row["interval"]) for row in series),
                    sum(not row.get("checked") for row in due),
                )
    finally:
        writer.close()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        LOG.error("OpenAQ averaging check failed (%s).", type(exc).__name__)
        raise SystemExit(1)
