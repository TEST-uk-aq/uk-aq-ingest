#!/usr/bin/env python3
"""Apply exact operator-approved station-match proposals to IngestDB."""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.uk_aq_station_duplicate_candidates import candidate_pairs, classify_pair, proposals_for
from scripts.uk_aq_station_match_core import (
    AUDIT_PREFIX, OFFICIAL_CONNECTORS, REVIEW_VERSION, ReviewError, digest, read_catalog,
    read_timeseries, rows, transaction,
)

HEX_DIGEST = re.compile(r"[0-9a-f]{64}")


def read_json(path):
    def unique_object(entries):
        result = {}
        for key, value in entries:
            if key in result:
                raise ReviewError("Approval and proposal JSON must have unique field names.")
            result[key] = value
        return result

    try:
        with path.open(encoding="utf-8") as handle:
            value = json.load(handle, object_pairs_hook=unique_object)
    except (UnicodeError, ValueError):
        raise ReviewError("Could not parse the proposal or approval JSON.") from None
    if not isinstance(value, dict):
        raise ReviewError("Proposal and approval files must be JSON objects.")
    return value


def verify_digest(record, key):
    expected = record.get(key)
    if not isinstance(expected, str) or not HEX_DIGEST.fullmatch(expected):
        raise ReviewError(f"Missing or invalid {key}.")
    if digest({k: v for k, v in record.items() if k != key}) != expected:
        raise ReviewError(f"The supplied {key} does not match the file content.")
    return expected


def require_text(value, field):
    if not isinstance(value, str) or not value.strip():
        raise ReviewError(f"Approval requires {field}.")
    return value.strip()


def read_approval(proposal_path, approval_path):
    proposal = read_json(proposal_path)
    approval = read_json(approval_path)
    proposal_digest = verify_digest(proposal, "proposal_digest")
    if proposal.get("version") != REVIEW_VERSION or approval.get("version") != REVIEW_VERSION:
        raise ReviewError("Unsupported proposal or approval version.")
    distance_m = proposal.get("discovery_distance_m")
    if type(distance_m) not in (int, float) or not math.isfinite(distance_m) or not 1 <= distance_m <= 1000:
        raise ReviewError("Proposal has an invalid discovery distance.")
    if set(approval) != {"version", "proposal_digest", "approved_by", "approved_groups"}:
        raise ReviewError("Approval has missing or unknown fields.")
    if approval["proposal_digest"] != proposal_digest:
        raise ReviewError("Approval refers to a different proposal digest.")
    require_text(approval["approved_by"], "approved_by")
    if not isinstance(approval["approved_groups"], list) or not approval["approved_groups"]:
        raise ReviewError("Approval must explicitly list at least one reviewed group.")

    if not isinstance(proposal.get("groups"), list):
        raise ReviewError("Proposal groups are missing.")
    groups = {}
    for group in proposal["groups"]:
        group_id = group["group_id"]
        if group_id in groups:
            raise ReviewError("Proposal repeats a group ID.")
        groups[group_id] = group

    approved = {}
    assigned = set()
    anchor_targets = {}
    for item in approval["approved_groups"]:
        if not isinstance(item, dict) or set(item) != {"group_id", "group_digest", "member_evidence"}:
            raise ReviewError("Each approved group requires group_id, group_digest and member_evidence.")
        group_id = item["group_id"]
        group = groups.get(group_id)
        if not group or group_id in approved or item["group_digest"] != verify_digest(group, "group_digest"):
            raise ReviewError("An approved group is missing, repeated or has a different digest.")
        if group["status"] not in {"high confidence", "needs review"}:
            raise ReviewError("An approved group has an ineligible review status.")

        members = group["members"]
        member_ids = {member["id"] for member in members}
        if len(member_ids) < 2 or len(member_ids) != len(members):
            raise ReviewError("An approved group requires at least two distinct source stations.")
        target_id = group["target"]["id"] if group["target"] else None
        changing = set()
        for member in members:
            station_id, prior = member["id"], member["match_id"]
            if prior is None:
                if station_id in assigned or station_id in anchor_targets:
                    raise ReviewError("Approved changes overlap or compete for a station.")
                if member["connector_code"] in OFFICIAL_CONNECTORS:
                    raise ReviewError("The official UK-AIR resolver owns an unassigned member.")
                changing.add(station_id)
            else:
                if prior != target_id or station_id in assigned or anchor_targets.get(station_id, prior) != prior:
                    raise ReviewError("The approved group would move or merge existing assignments.")
                anchor_targets[station_id] = prior
        if not changing or (target_id is not None and not (member_ids - changing)):
            raise ReviewError("An approved group needs an exact change and an anchor for any existing match.")

        corroborated = set()
        if not isinstance(item["member_evidence"], list):
            raise ReviewError("Provide documentary member_evidence for each changing station.")
        for entry in item["member_evidence"]:
            if not isinstance(entry, dict) or set(entry) != {"station_id", "reference", "rationale"}:
                raise ReviewError("Member evidence requires station_id, reference and rationale.")
            station_id = entry["station_id"]
            if station_id not in changing or station_id in corroborated:
                raise ReviewError("Member evidence must cover each new assignment exactly once.")
            require_text(entry["reference"], "a source evidence reference for each new assignment")
            require_text(entry["rationale"], "why each source represents the same station")
            corroborated.add(station_id)
        if corroborated != changing:
            raise ReviewError("Some changed members lack individually reviewed source evidence.")
        assigned.update(changing)
        approved[group_id] = (group, item)
    return proposal, approval, approved


def audited_groups(cursor, group_digests):
    result = {}
    markers = {f"{AUDIT_PREFIX}{key} ": key for key in group_digests}
    # A resolver refresh replaces its metadata document from an earlier read.
    # Its updates leave notes alone, so append namespaced receipts there.
    for row in rows(cursor, """
        SELECT id, uk_air_ref, match_name, notes
        FROM uk_aq_core.station_matches
        WHERE EXISTS (
            SELECT 1 FROM unnest(%s::text[]) AS wanted(marker)
            WHERE strpos(notes, chr(10) || wanted.marker) > 0
        )
        ORDER BY id FOR UPDATE
    """, (list(markers),)):
        for note in (row["notes"] or "").split("\n"):
            prefix, separator, payload = note.partition(" ")
            key = markers.get(prefix + separator)
            if key is None:
                continue
            if key in result:
                raise ReviewError("A prior apply receipt appears more than once.")
            receipt = json.loads(payload)
            if not isinstance(receipt, dict):
                raise ReviewError("A prior station match receipt is invalid.")
            result[key] = (row, receipt)
    return result


def check_replay(row, receipt, group, stations, approval_digest):
    match_id = row["id"]
    before = {str(member["id"]): member["match_id"] for member in group["members"]}
    after = dict.fromkeys(before, match_id)
    if (receipt.get("approval_digest") != approval_digest or receipt.get("before") != before
            or receipt.get("after") != after or receipt.get("match_id") != match_id
            or (group["target"] and match_id != group["target"]["id"])):
        raise ReviewError(f"Existing receipt does not belong to this exact approval for {group['group_id']}.")
    for expected in group["members"]:
        current = stations.get(expected["id"])
        identity_fields = ("id", "connector_id", "connector_code", "service_ref",
                           "station_ref", "network_id", "first_seen_at")
        if (not current or current["match_id"] != match_id or
                any(current[field] != expected[field] for field in identity_fields)):
            raise ReviewError(f"The applied membership has changed for {group['group_id']}.")
    if (group["target"] and row["uk_air_ref"] != group["target"]["uk_air_ref"]) or (
        group["target"] is None and row["uk_air_ref"] is not None
    ):
        raise ReviewError(f"The canonical identity has changed for {group['group_id']}.")
    return {"group_id": group["group_id"], "group_digest": group["group_digest"],
            "match_id": match_id, "status": "already applied",
            "stations_changed": 0}


def check_pending(group, rediscovered, coverage):
    fresh = rediscovered.get(group["group_id"])
    for field in ("members", "target", "status", "canonical_name", "coordinates", "candidate_ids"):
        if not fresh or fresh[field] != group[field]:
            raise ReviewError(f"Stale or ambiguous proposal {group['group_id']}. Run discovery and review again.")
    live_coverage = {str(s["id"]): coverage[s["id"]] for s in group["members"]}
    if live_coverage != group["pollutant_coverage"]:
        raise ReviewError(f"Timeseries evidence changed for {group['group_id']}. Review fresh discovery.")
    if not group["target"]:
        require_text(group["canonical_name"], "a stable proposed canonical name")


def insert_match(cursor, group):
    lat, lon = group["coordinates"]
    cursor.execute("""
        INSERT INTO uk_aq_core.station_matches
            (uk_air_ref, match_name, latitude, longitude, geometry, match_method)
        VALUES (NULL, %s, %s, %s,
                CASE WHEN %s IS NULL OR %s IS NULL THEN NULL
                     ELSE ST_SetSRID(ST_MakePoint(%s, %s), 4326)::geography END,
                'operator_reviewed_cross_network')
        RETURNING id
    """, (group["canonical_name"], lat, lon, lat, lon, lon, lat))
    return cursor.fetchone()["id"]


def persist_group(cursor, group, item, proposal_digest, approval, approval_digest, db_actor):
    target = group["target"]
    match_id = target["id"] if target else insert_match(cursor, group)
    before = {str(member["id"]): member["match_id"] for member in group["members"]}
    changing = sorted(int(key) for key, value in before.items() if value is None)
    cursor.execute("""
        UPDATE uk_aq_core.stations
        SET match_id = %s
        WHERE id = ANY(%s) AND removed_at IS NULL AND match_id IS NULL
        RETURNING id
    """, (match_id, changing))
    if sorted(row["id"] for row in cursor.fetchall()) != changing:
        raise ReviewError("A member assignment changed during application. The batch was rolled back.")

    key = group["group_digest"]
    receipt = {
        "proposal_digest": proposal_digest, "approval_digest": approval_digest,
        "approved_by": approval["approved_by"], "database_role": db_actor,
        "approved_member_evidence": item["member_evidence"],
        "group_id": group["group_id"], "group_digest": key,
        "review_candidates": group["candidate_ids"], "review_status": group["status"],
        "canonical_name": group["canonical_name"], "uk_air_ref": target["uk_air_ref"] if target else None,
        "source_identities": [
            {field: member[field] for field in (
                "id", "connector_id", "connector_code", "service_ref", "station_ref",
                "network_id", "first_seen_at",
            )} for member in group["members"]
        ],
        "match_id": match_id, "created_match": target is None, "before": before,
        "after": dict.fromkeys(before, match_id),
    }
    cursor.execute("SELECT transaction_timestamp()::text AS applied_at")
    receipt["applied_at"] = cursor.fetchone()["applied_at"]
    receipt_line = f"{AUDIT_PREFIX}{key} " + json.dumps(receipt, allow_nan=False, separators=(",", ":"))
    cursor.execute("""
        UPDATE uk_aq_core.station_matches
        SET notes = coalesce(notes, '') || chr(10) || %s
        WHERE id = %s
          AND strpos(coalesce(notes, ''), %s) = 0
    """, (receipt_line, match_id, f"{AUDIT_PREFIX}{key} "))
    if cursor.rowcount != 1:
        raise ReviewError("Canonical review receipt changed during application. The batch was rolled back.")
    return {"group_id": group["group_id"], "group_digest": key, "match_id": match_id,
            "status": "applied", "stations_changed": len(changing)}


def apply_batch(proposal, approval, approved):
    approval_digest = digest(approval)
    results = []
    with transaction(readonly=False) as cursor:
        # Serialize this command's apply batches. The Core row locks, SERIALIZABLE
        # transaction and conditional UPDATE also protect against other writers.
        cursor.execute("""
            SELECT pg_try_advisory_xact_lock(hashtextextended('uk_aq_station_matches_apply', 0)) AS locked,
                   current_user AS database_role
        """)
        admission = cursor.fetchone()
        if not admission["locked"]:
            raise ReviewError("Another station match batch is applying. Retry the exact approved batch.")
        group_digests = [g["group_digest"] for g, _ in approved.values()]
        station_ids = sorted({s["id"] for g, _ in approved.values() for s in g["members"]})
        targets = sorted({g["target"]["id"] for g, _ in approved.values() if g["target"]})
        rows(cursor, "SELECT id FROM uk_aq_core.station_matches WHERE id = ANY(%s) ORDER BY id FOR UPDATE",
             (targets,))
        audit = audited_groups(cursor, group_digests)
        rows(cursor, "SELECT id FROM uk_aq_core.stations WHERE id = ANY(%s) ORDER BY id FOR UPDATE",
             (station_ids,))
        # Hold current eligibility steady while assigning the approved members.
        rows(cursor, """
            SELECT n.id FROM uk_aq_core.networks n
            WHERE n.id IN (SELECT network_id FROM uk_aq_core.stations WHERE id = ANY(%s))
            ORDER BY n.id FOR SHARE
        """, (station_ids,))
        _, stations, matches = read_catalog(cursor)

        pending = []
        for group, item in approved.values():
            prior = audit.get(group["group_digest"])
            if prior:
                results.append(check_replay(*prior, group, stations, approval_digest))
            else:
                pending.append((group, item))
        if pending:
            pairs = candidate_pairs(stations, proposal["discovery_distance_m"])
            fresh_groups = proposals_for(stations, matches, pairs)
            rediscovered = {group["group_id"]: group for group in fresh_groups}
            coverage = read_timeseries(cursor)
            for group, _ in pending:
                check_pending(group, rediscovered, coverage)
            # Two independently reviewed proposals may add to one existing site.
            # Reject a batch if any of those additions contradict each other or an
            # already established current member.
            additions = {}
            for group, _ in pending:
                if group["target"]:
                    members = additions.setdefault(group["target"]["id"], [])
                    members.extend(s for s in group["members"] if s["match_id"] is None)
            for target, new_members in additions.items():
                established = [stations[member["station_id"]] for member in matches[target]["members"]
                               if member["station_id"] in stations]
                for index, station in enumerate(new_members):
                    for other in established + new_members[:index]:
                        evidence = classify_pair(station, other, proposal["discovery_distance_m"])
                        if evidence["conflicts"]:
                            raise ReviewError(f"Approved members conflict within canonical site {target}.")
            for group, item in pending:
                results.append(persist_group(
                    cursor, group, item, proposal["proposal_digest"], approval,
                    approval_digest, admission["database_role"],
                ))
    return {"proposal_digest": proposal["proposal_digest"], "approval_digest": approval_digest,
            "groups": results, "stations_changed": sum(result["stations_changed"] for result in results)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proposal", required=True, type=Path, help="Exact proposal.json from discovery")
    parser.add_argument("--approval", required=True, type=Path, help="Operator's exact group and member approval JSON")
    args = parser.parse_args()
    try:
        proposal, approval, approved = read_approval(args.proposal, args.approval)
        receipt = apply_batch(proposal, approval, approved)
    except (ReviewError, OSError) as error:
        print(f"Station match apply failed: {error}", file=sys.stderr)
        return 1
    except (KeyError, TypeError, ValueError, AttributeError):
        print("Station match apply failed: invalid proposal or approval structure.", file=sys.stderr)
        return 1
    print(json.dumps(receipt, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
