#!/usr/bin/env python3
"""Review possible duplicate physical stations using current IngestDB Core metadata."""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from itertools import combinations, product
from pathlib import Path
from time import monotonic

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.uk_aq_station_match_core import (
    OFFICIAL_CONNECTORS, REVIEW_VERSION, UK_AIR_ID, ReviewError, digest, distance,
    read_catalog, read_timeseries, rows, text_key, transaction, unit_key,
)

EARTH_RADIUS_M = 6_371_000
DEFAULT_DISTANCE_M = 30
MAX_OBSERVATION_PAIRS = 50
MAX_SERIES_PAIRS = 4
MAX_OBSERVATIONS = 1500
BREATHE_CONNECTORS = {"blondon_nodes", "blondon_communities"}
REVIEW_STATUSES = (
    "high confidence", "needs review", "rejected/not a match", "ambiguous", "existing confirmed",
)


def source_names(station):
    names = {text_key(station[key]) for key in ("label", "station_name")}
    if station["connector_code"] == "openaq":
        owner = station["openaq_owner"]
        name = station["station_name"] or ""
        if owner and name.casefold().endswith(f" - {owner.casefold()}"):
            name = name[:-(len(owner) + 3)]
        core_name = text_key(name)
        for prefix in ("breathe london", "gov uk aurn", "aurn",
                       "automatic urban and rural monitoring network", "laqn"):
            if core_name.startswith(prefix + " "):
                names.add(core_name.removeprefix(prefix + " "))
    return names - {""}


def openaq_provider_context(station):
    if station["connector_code"] != "openaq":
        return None
    name = text_key(station["station_name"])
    owner = text_key(station["openaq_owner"])
    # OpenAQ ingestion prefixes station_name with the provider when available.
    if name.startswith("breathe london ") or owner == "breathe london":
        return "Breathe London"
    if (name.startswith(("aurn ", "gov uk aurn ", "automatic urban and rural monitoring network "))
            or owner in {"aurn", "automatic urban and rural monitoring network"}):
        return "AURN"
    return None


def explicit_openaq_uk_air_id(station):
    if openaq_provider_context(station) != "AURN":
        return None
    refs = {ref.upper() for key in ("station_name", "label")
            for ref in UK_AIR_ID.findall(station[key] or "")}
    return next(iter(refs)) if len(refs) == 1 else None


def authoritative_ref(station):
    official = station["official_evidence"] or {}
    return official.get("uk_air_ref") or station["canonical_uk_air_ref"]


def source_keys(station):
    for name in sorted(source_names(station)):
        yield "label", name
    # Identical local references across providers are leads only. Avoid joining unrelated
    # numerical IDs from different providers while still comparing them in one namespace.
    ref = station["station_ref"].strip().casefold()
    if ref:
        yield "local_ref", station["connector_id"], station["service_ref"], ref
        if len(ref) >= 3 and re.search(r"[a-z]", ref):
            yield "ref_text", ref
    if station["station_device_ref"] and station["connector_code"] != "openaq":
        yield "device", station["connector_id"], station["service_ref"], station["station_device_ref"]
    for ref in {authoritative_ref(station), explicit_openaq_uk_air_id(station)} - {None}:
        yield "uk_air_id", ref
    if station["match_id"] is not None:
        yield "match_id", station["match_id"]


def nearby_pairs(stations, threshold):
    # Grid the unit sphere in metres. Adjacent cells suffice at every latitude,
    # including the antimeridian, because chord length never exceeds arc length.
    buckets = defaultdict(list)
    for station_id, station in sorted(stations.items()):
        if station["latitude"] is None:
            continue
        lat, lon = map(math.radians, (station["latitude"], station["longitude"]))
        xyz = (math.cos(lat) * math.cos(lon), math.cos(lat) * math.sin(lon), math.sin(lat))
        cell = tuple(math.floor(axis * EARTH_RADIUS_M / threshold) for axis in xyz)
        for offsets in product((-1, 0, 1), repeat=3):
            neighbor = tuple(axis + offset for axis, offset in zip(cell, offsets))
            for other_id in buckets.get(neighbor, ()):
                if distance(stations[other_id], station) <= threshold:
                    yield other_id, station_id
        buckets[cell].append(station_id)


def classify_pair(left, right, threshold):
    metres = distance(left, right)
    same_names = source_names(left) & source_names(right)
    same_ref = left["station_ref"].strip().casefold() == right["station_ref"].strip().casefold()
    same_namespace = (left["connector_id"], left["service_ref"]) == (right["connector_id"], right["service_ref"])
    devices = left["station_device_ref"], right["station_device_ref"]
    left_ref, right_ref = authoritative_ref(left), authoritative_ref(right)
    assignments = {s["match_id"] for s in (left, right)} - {None}
    confirmed = left["match_id"] is not None and left["match_id"] == right["match_id"]
    evidence = []
    missing = []
    conflicts = []
    authority = None
    if same_names:
        evidence.append("normalised names or labels coincide")
    if same_ref:
        evidence.append("station references coincide" if same_namespace
                        else "station reference text coincides across namespaces")
    if metres is None:
        missing.append("coordinates unavailable on one or both sides")
    elif metres <= threshold:
        evidence.append("within discovery distance")
    if confirmed:
        evidence.append("existing Core canonical assignment")
    if len(assignments) > 1:
        conflicts.append("different existing canonical assignments")
    if left_ref and right_ref and left_ref != right_ref:
        conflicts.append("different authoritative UK-AIR IDs")
    for station in (left, right):
        reported = (station["official_evidence"] or {}).get("uk_air_ref")
        canonical = station["canonical_uk_air_ref"]
        if reported and canonical and reported != canonical:
            conflicts.append("source evidence conflicts with canonical UK-AIR ID")
        if (station["official_evidence"] or {}).get("method") == "ambiguous" and canonical is None:
            conflicts.append("official UK-AIR evidence is ambiguous")
    if same_namespace and all(devices) and devices[0] != devices[1] and not confirmed:
        conflicts.append("distinct instrument references in one source namespace")
    if (left["is_indoor"] is not None and right["is_indoor"] is not None
            and left["is_indoor"] != right["is_indoor"] and not confirmed):
        conflicts.append("indoor and outdoor monitoring are distinct")
    if left_ref and left_ref == right_ref:
        authority = f"UK-AIR:{left_ref}"
        evidence.append("both sides have the same authoritative UK-AIR ID")
    for mirror, direct in ((left, right), (right, left)):
        provider = openaq_provider_context(mirror)
        if provider == "Breathe London" and direct["connector_code"] in BREATHE_CONNECTORS:
            evidence.append("OpenAQ Core provider/owner label points to Breathe London")
            if same_names and metres is not None and metres <= 5:
                evidence.append("Breathe London source and OpenAQ share a label within five metres")
            direct_ref = text_key(direct["station_ref"])
            if direct_ref and direct_ref in source_names(mirror) and metres is not None and metres <= 5:
                authority = f"source:{direct['connector_id']}:{direct['service_ref']}:{direct['station_ref']}"
                evidence.append("Breathe London provider, exact direct site code and coordinates corroborate")
        if provider == "AURN" and authoritative_ref(direct):
            explicit_ref = explicit_openaq_uk_air_id(mirror)
            if explicit_ref and explicit_ref != authoritative_ref(direct):
                conflicts.append("OpenAQ UK-AIR ID conflicts with official identity")
            elif explicit_ref and (metres is None or metres <= threshold):
                authority = f"UK-AIR:{explicit_ref}"
                evidence.append("OpenAQ AURN label contains the authoritative UK-AIR ID")
    if same_namespace and all(devices) and devices[0] == devices[1]:
        evidence.append("same source instrument reference")
        # A device may move or be shared by several source rows.
        if (same_names or same_ref) and (metres is None or metres <= threshold):
            authority = f"device:{left['connector_id']}:{left['service_ref']}:{devices[0]}"

    claimed_refs = {ref for station in (left, right)
                    if (ref := explicit_openaq_uk_air_id(station))}
    if len(claimed_refs) > 1:
        conflicts.append("sources claim different OpenAQ UK-AIR IDs")
    if claimed_refs and not confirmed:
        anchored = {station["canonical_uk_air_ref"] for station in (left, right)}
        if not claimed_refs <= anchored:
            missing.append("the claimed UK-AIR ID requires an existing canonical anchor")
    unanchored_air_id = bool(claimed_refs and
                             not claimed_refs <= {left["canonical_uk_air_ref"], right["canonical_uk_air_ref"]})
    protected = any(
        s["match_id"] is None and s["connector_code"] in OFFICIAL_CONNECTORS
        for s in (left, right)
    )
    mobile = any(text_key(s["station_type"]) == "mobile" for s in (left, right))
    if not authority and not confirmed:
        missing.append("independent same-station evidence required")
    if protected:
        missing.append("unassigned UK-AIR resolver source requires the official resolver")
    if mobile:
        missing.append("mobile source cannot establish a fixed monitoring site")
    if any(issue.startswith(("distinct instrument", "indoor and outdoor")) for issue in conflicts) and len(conflicts) == 1:
        status = "rejected/not a match"
    elif conflicts:
        status = "ambiguous"
    elif confirmed:
        status = "existing confirmed"
    elif mobile:
        status = "rejected/not a match"
    elif authority:
        status = "high confidence"
    else:
        status = "needs review"
    return {
        "candidate_id": "pair-" + digest([left["id"], right["id"]])[:24],
        "station_ids": [left["id"], right["id"]],
        "distance_m": round(metres, 3) if metres is not None else None,
        "status": status, "authority": authority, "evidence": evidence, "missing": missing,
        "conflicts": conflicts, "can_propose": not (protected or mobile or confirmed or conflicts or unanchored_air_id),
        "group_id": None,
    }


def candidate_pairs(stations, threshold):
    index = defaultdict(list)
    for station_id, station in sorted(stations.items()):
        for key in set(source_keys(station)):
            index[key].append(station_id)
    pairs = set(nearby_pairs(stations, threshold))
    for matching in index.values():
        pairs.update(combinations(matching, 2))
    return {pair: classify_pair(*(stations[station_id] for station_id in pair), threshold)
            for pair in sorted(pairs)}


def proposals_for(stations, matches, pairs):
    """Propose confirmed evidence clusters or individual pairs for operator corroboration."""
    strong = defaultdict(set)
    for pair, candidate in pairs.items():
        if candidate["status"] == "high confidence" and candidate["can_propose"]:
            left, right = pair
            strong[left].add(right)
            strong[right].add(left)

    groups = []

    def add_group(ids, supporting):
        members = [stations[station_id] for station_id in sorted(ids)]
        prior_ids = {s["match_id"] for s in members} - {None}
        target = matches[next(iter(prior_ids))] if prior_ids else None
        preferred = min(members, key=lambda s: (s["connector_code"] == "openaq", s["id"]))
        group_id = "site-" + digest(sorted(ids))[:24]
        groups.append({
            "group_id": group_id,
            "status": "high confidence" if all(c["status"] == "high confidence" for c in supporting)
            else "needs review",
            "members": members,
            "target": target,
            "canonical_name": target["match_name"] if target else (preferred["station_name"] or preferred["label"]),
            "coordinates": [preferred["latitude"], preferred["longitude"]],
            "candidate_ids": sorted(c["candidate_id"] for c in supporting),
        })
        for candidate in supporting:
            candidate["group_id"] = group_id

    seen = set()
    for station_id in sorted(strong):
        if station_id in seen:
            continue
        component = {station_id}
        pending = [station_id]
        while pending:
            new = strong[pending.pop()] - component
            component.update(new)
            pending.extend(new)
        # Strong edges to different eligible members can point to one existing site.
        # Include all directly linked anchors before assessing the proposed membership.
        anchors = {stations[i]["match_id"] for i in component} - {None}
        if len(anchors) == 1:
            anchor = next(iter(anchors))
            for other_id in set(strong) - component - seen:
                if stations[other_id]["match_id"] == anchor:
                    pending.append(other_id)
            while pending:
                other_id = pending.pop()
                if other_id not in component:
                    component.add(other_id)
                    pending.extend(strong[other_id] - component)
            anchors = {stations[i]["match_id"] for i in component} - {None}
        seen.update(component)
        supporting = [pairs[(a, b)] for a, b in combinations(sorted(component), 2)
                      if b in strong[a]]
        if len(anchors) == 1:
            target = next(iter(anchors))
            verified = all(stations[i]["match_id"] == target
                           or any(stations[j]["match_id"] == target for j in strong[i])
                           for i in component)
        else:
            authorities = {c["authority"] for c in supporting}
            verified = (not anchors and len(authorities) == 1
                        and all((component - {i}) <= strong[i] for i in component))
        contradictions = [pairs[(a, b)] for a, b in combinations(sorted(component), 2)
                          if (a, b) in pairs and pairs[(a, b)]["conflicts"]]
        if verified and not contradictions:
            add_group(component, supporting)
        else:
            for candidate in supporting:
                candidate["status"] = "ambiguous"
                candidate["can_propose"] = False
                candidate["conflicts"].append("competing canonical targets or unverified group membership")

    weak = {}
    best_rank = defaultdict(int)
    weak_neighbors = defaultdict(set)
    for pair, candidate in pairs.items():
        if candidate["status"] != "needs review" or not candidate["can_propose"]:
            continue
        left, right = (stations[i] for i in pair)
        if any(i in seen and stations[i]["match_id"] is None for i in pair):
            candidate["status"] = "ambiguous"
            candidate["conflicts"].append("unassigned station is in a competing evidence group")
            continue
        corroborating_label = "Breathe London source and OpenAQ share a label within five metres"
        same_label = bool(source_names(left) & source_names(right))
        same_source_ref = "station references coincide" in candidate["evidence"]
        rank = 3 if corroborating_label in candidate["evidence"] else 2 if same_label or same_source_ref else 1
        weak[pair] = (candidate, rank)
        for here, other in (pair, pair[::-1]):
            target = stations[other]["match_id"]
            if rank > best_rank[here]:
                best_rank[here] = rank
                weak_neighbors[here].clear()
            if rank == best_rank[here]:
                weak_neighbors[here].add(("canonical", target) if target else ("station", other))

    for pair, (candidate, rank) in weak.items():
        changing = [i for i in pair if stations[i]["match_id"] is None]
        if any(best_rank[i] > rank for i in changing):
            candidate["missing"].append("stronger evidence points to another candidate")
            continue
        if any(len(weak_neighbors[i]) > 1 for i in changing):
            candidate["status"] = "ambiguous"
            candidate["conflicts"].append("more than one plausible review target")
            continue
        add_group(pair, [candidate])
    return sorted(groups, key=lambda group: group["group_id"])


def observation_evidence(cursor, candidates, coverage, day):
    """Read bounded retained IngestDB observations at their original resolution."""
    import psycopg2

    start = datetime.combine(day, time.min, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    cache = {}
    interface_available = True
    deadline = monotonic() + 60
    cursor.execute("SET LOCAL statement_timeout = '5s'")

    def read(serie):
        nonlocal interface_available
        serie_id = serie["id"]
        if serie_id not in cache:
            if not interface_available or monotonic() >= deadline:
                return None
            cursor.execute("SAVEPOINT review_observations")
            try:
                cache[serie_id] = rows(cursor, """
                    SELECT observed_at, value FROM uk_aq_core.observations
                    WHERE timeseries_id = %s AND connector_id = %s
                      AND observed_at >= %s AND observed_at < %s
                    ORDER BY observed_at LIMIT %s
                """, (serie_id, serie["connector_id"], start, end, MAX_OBSERVATIONS + 1))
            except psycopg2.Error as error:
                cursor.execute("ROLLBACK TO SAVEPOINT review_observations")
                cache[serie_id] = None
                if error.pgcode in {"42P01", "42703", "42501"}:
                    interface_available = False
            finally:
                cursor.execute("RELEASE SAVEPOINT review_observations")
        return cache[serie_id]

    def measurements(found):
        if found is None or len(found) > MAX_OBSERVATIONS:
            return {}, None
        points = {}
        for row in found:
            at, value = row["observed_at"], row["value"]
            if value is None or not math.isfinite(value):
                continue
            if at in points and points[at] != value:
                return {}, None
            points[at] = value
        times = sorted(points)
        steps = {right - left for left, right in zip(times, times[1:])}
        return points, next(iter(steps)) if len(times) >= 4 and len(steps) == 1 else None

    for candidate in candidates:
        left, right = candidate["station_ids"]
        comparable = [
            (a, b) for a, b in product(coverage[left], coverage[right])
            if a["property_code"] and a["property_code"] == b["property_code"]
            and a["domain"] == b["domain"] and unit_key(a["uom"])
            and unit_key(a["uom"]) == unit_key(b["uom"])
        ]
        result = []
        for a, b in comparable[:MAX_SERIES_PAIRS]:
            pa, step_a = measurements(read(a))
            pb, step_b = measurements(read(b))
            evidence = {
                "timeseries_ids": [a["id"], b["id"]], "property_code": a["property_code"],
                "unit": a["uom"], "source_point_counts": [len(pa), len(pb)],
                "status": "unavailable",
            }
            if step_a and step_a == step_b:
                paired = sorted(pa.keys() & pb.keys())
                differing = [at for at in paired if pa[at] != pb[at]]
                sample = (differing + [at for at in paired if pa[at] == pb[at]])[:5]
                evidence.update(
                    interval_seconds=step_a.total_seconds(), overlap=len(paired),
                    agreeing=len(paired) - len(differing), disagreeing=len(differing),
                    samples=[{"observed_at": at.isoformat(), "left": float(pa[at]), "right": float(pb[at])}
                             for at in sample],
                    status=("disagreement" if differing else "agreement") if paired else "no overlap",
                )
            else:
                evidence["reason"] = "missing, truncated or irregular series, or incompatible cadence"
            result.append(evidence)
        candidate["observations"] = {
            "interface": "uk_aq_core.observations (retained IngestDB readings)",
            "utc_day": day.isoformat(), "series_comparisons": result,
            "unexamined_series_pairs": max(0, len(comparable) - MAX_SERIES_PAIRS),
            "status": "compared" if any(item["status"] != "unavailable" for item in result) else "unavailable",
        }
        if not comparable:
            candidate["observations"]["reason"] = "no timeseries with a shared canonical property and compatible unit"


def summary_for(networks, stations, pairs, groups, coverage):
    counts = Counter(candidate["status"] for candidate in pairs.values())
    by_network = {n["network_code"]: {
        "stations": 0, "missing_coordinates": 0, "missing_pollutant_metadata": 0,
        "confirmed_sites": 0, "proposed_groups": 0,
        "candidate_statuses": dict.fromkeys(REVIEW_STATUSES, 0),
    } for n in networks}
    confirmed = defaultdict(set)
    for station in stations.values():
        code = station["network_code"]
        totals = by_network[code]
        totals["stations"] += 1
        totals["missing_coordinates"] += station["latitude"] is None
        totals["missing_pollutant_metadata"] += not any(s["pollutant"] for s in coverage[station["id"]])
        if station["match_id"] is not None:
            confirmed[station["match_id"]].add(code)
    for codes in confirmed.values():
        for code in codes:
            by_network[code]["confirmed_sites"] += 1
    for pair, candidate in pairs.items():
        for code in {stations[i]["network_code"] for i in pair}:
            by_network[code]["candidate_statuses"][candidate["status"]] += 1
    for group in groups:
        for code in {station["network_code"] for station in group["members"]}:
            by_network[code]["proposed_groups"] += 1
    return {
        "map_enabled_networks": len(networks), "current_stations": len(stations),
        "source_row_pairs": len(pairs), "pair_statuses": {s: counts[s] for s in REVIEW_STATUSES},
        "proposal_groups": len(groups),
        "unique_proposed_sites": len({("existing", g["target"]["id"]) if g["target"]
                                      else ("new", g["group_id"]) for g in groups}),
        "existing_confirmed_sites": len(confirmed),
        "by_network": by_network,
    }


def report(directory, stations, matches, coverage, pairs, groups, summary, threshold):
    directory.mkdir()
    candidates = {candidate["candidate_id"]: candidate for candidate in pairs.values()}
    for group in groups:
        group["evidence"] = [candidates[key] for key in group["candidate_ids"]]
        group["pollutant_coverage"] = {
            str(s["id"]): coverage[s["id"]] for s in group["members"]
        }
        group["group_digest"] = digest(group)
    proposal = {"version": REVIEW_VERSION, "discovery_distance_m": threshold, "groups": groups}
    proposal["proposal_digest"] = digest(proposal)
    with (directory / "proposal.json").open("x", encoding="utf-8") as handle:
        json.dump(proposal, handle, ensure_ascii=False, indent=2, allow_nan=False)
        handle.write("\n")

    group_by_id = {group["group_id"]: group for group in groups}
    fields = ("id", "connector_id", "connector_code", "network_id", "network_code", "service_ref",
              "station_ref", "station_name", "label", "network_name", "public_display_enabled",
              "match_id", "latitude", "longitude",
              "coordinate_source", "station_device_ref", "openaq_owner", "canonical_uk_air_ref",
              "official_evidence")
    headers = [
        "row_type", "candidate_id", "group_id", "group_digest", "status",
        "canonical_match_id", "canonical_uk_air_ref", "canonical_name", "distance_m",
        "evidence", "missing", "conflicts", "common_pollutants", "observations", "summary",
        *[f"{side}_{field}" for side in ("a", "b") for field in (*fields, "pollutants")],
    ]

    def station_columns(station, side):
        data = {key: station[key] for key in fields}
        data["pollutants"] = sorted({s["pollutant"] for s in coverage[station["id"]] if s["pollutant"]})
        return {f"{side}_{key}": value for key, value in data.items()}

    def csv_value(value):
        if isinstance(value, (list, dict)):
            return json.dumps(value, ensure_ascii=False)
        if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
            return "'" + value
        return value

    with (directory / "review.csv").open("x", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=headers)
        writer.writeheader()

        def write(record):
            writer.writerow({key: csv_value(value) for key, value in record.items()})

        for pair, candidate in pairs.items():
            a, b = (stations[i] for i in pair)
            group = group_by_id.get(candidate["group_id"], {})
            confirmed = matches.get(a["match_id"], {}) if a["match_id"] == b["match_id"] else {}
            target = group.get("target") or confirmed
            a_columns, b_columns = station_columns(a, "a"), station_columns(b, "b")
            write({
                "row_type": "pair", "candidate_id": candidate["candidate_id"], "status": candidate["status"],
                "group_id": candidate["group_id"], "group_digest": group.get("group_digest"),
                "canonical_match_id": target.get("id"), "canonical_uk_air_ref": target.get("uk_air_ref"),
                "canonical_name": group.get("canonical_name", confirmed.get("match_name")),
                "distance_m": candidate["distance_m"], "evidence": candidate["evidence"],
                "missing": candidate["missing"], "conflicts": candidate["conflicts"],
                "common_pollutants": sorted(set(a_columns["a_pollutants"]) & set(b_columns["b_pollutants"])),
                "observations": candidate["observations"], **a_columns, **b_columns,
            })
        for station in stations.values():
            missing = []
            if station["latitude"] is None:
                missing.append("coordinates")
            if not any(s["pollutant"] for s in coverage[station["id"]]):
                missing.append("pollutant metadata")
            if not station["station_device_ref"] and not station["official_evidence"]:
                missing.append("independent source identity evidence")
            if missing:
                write({"row_type": "missing station evidence", "missing": missing, **station_columns(station, "a")})
        write({"row_type": "overall summary", "summary": {k: v for k, v in summary.items() if k != "by_network"}})
        for network, counts in summary["by_network"].items():
            write({"row_type": "network summary", "a_network_code": network, "summary": counts})
    return proposal["proposal_digest"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", required=True, type=Path, help="New directory for review.csv and proposal.json")
    parser.add_argument("--distance-m", type=float, default=DEFAULT_DISTANCE_M)
    parser.add_argument("--observation-day", type=date.fromisoformat, help="Optional UTC day of retained readings")
    parser.add_argument("--observation-candidate", action="append", default=[],
                        help="Pair ID to examine on that day (repeatable, at most 50)")
    args = parser.parse_args()
    if not math.isfinite(args.distance_m) or not 1 <= args.distance_m <= 1000:
        parser.error("--distance-m must be between 1 and 1000 metres")
    if args.observation_candidate and not args.observation_day:
        parser.error("--observation-candidate requires --observation-day")
    if len(set(args.observation_candidate)) > MAX_OBSERVATION_PAIRS:
        parser.error("At most 50 observation candidates per run")
    if args.output_dir.exists():
        parser.error("--output-dir must be a new directory")
    try:
        with transaction(readonly=True) as cursor:
            networks, stations, matches = read_catalog(cursor)
            coverage = read_timeseries(cursor)
            pairs = candidate_pairs(stations, args.distance_m)
            groups = proposals_for(stations, matches, pairs)
            by_id = {c["candidate_id"]: c for c in pairs.values()}
            for candidate in pairs.values():
                candidate["observations"] = {"status": "not requested" if not args.observation_day else "not sampled"}
            if args.observation_day:
                unknown = set(args.observation_candidate) - by_id.keys()
                if unknown:
                    raise ReviewError("An observation candidate no longer appears in current Core discovery.")
                selected = [by_id[key] for key in sorted(set(args.observation_candidate))]
                if not selected:
                    selected = [c for c in pairs.values() if c["status"] == "needs review"
                                and c["group_id"] is not None][:MAX_OBSERVATION_PAIRS]
                observation_evidence(cursor, selected, coverage, args.observation_day)
        summary = summary_for(networks, stations, pairs, groups, coverage)
        proposal_digest = report(args.output_dir, stations, matches, coverage, pairs, groups,
                                 summary, args.distance_m)
        print(json.dumps({"proposal_digest": proposal_digest, "output_dir": str(args.output_dir),
                          "summary": summary}, indent=2))
    except (ReviewError, OSError) as error:
        print(f"Station match review failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
