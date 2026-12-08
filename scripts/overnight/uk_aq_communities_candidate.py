#!/usr/bin/env python3
"""Trusted CI controller for image-only Communities experiments."""

import argparse
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.request import build_opener, HTTPRedirectHandler, ProxyHandler, Request

SHA = re.compile(r"[0-9a-f]{40}\Z")
OP_ID = re.compile(r"[0-9a-f]{32}\Z")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}\Z")
SLUG = re.compile(r"[a-z][a-z0-9-]{0,62}\Z")
BRANCH = re.compile(r"overnight/[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}\Z")
SOURCE_KEY = "uk-aq-candidate-source"
PRIOR_KEY = "uk-aq-candidate-prior"
OP_KEY = "uk-aq-candidate-operation"
OWN_ANNOTATIONS = {SOURCE_KEY, PRIOR_KEY, OP_KEY}
DOCKERFILE = "workers/uk_aq_blondon_communities_cloud_run/Dockerfile"
ALLOWED_CHANGES = {
    "supabase/functions/ingest_breathelondon/index.ts",
    "supabase/functions/ingest_breathelondon/breathelondon_database.ts",
    "supabase/functions/ingest_breathelondon/performance_diagnostics.ts",
}
LATEST = "TRAFFIC_TARGET_ALLOCATION_TYPE_LATEST"


class Refused(ValueError):
    """A prerequisite failed before a mutation was attempted."""


class Unconfirmed(RuntimeError):
    """Outcome is uncertain. Require independent reconciliation."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None


OPENER = build_opener(ProxyHandler({}), NoRedirect())


def require(condition, message):
    if not condition:
        raise Refused(message)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def stamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def epoch(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def bounded_int(value, lo, hi):
    require(type(value) is int and lo <= value <= hi, "Operation limit is missing or outside bounds")
    return value


def revision(value):
    return isinstance(value, str) and SHA.fullmatch(value)


def read_request(path=None):
    fields = json.loads(Path(path).read_text() if path else os.environ["OPERATION_JSON"])
    require(OP_ID.fullmatch(fields.get("operation_id", "")) and fields["operation_id"] == os.environ["OPERATION_ID"],
            "Invalid operation identity")
    require(os.environ["GITHUB_EVENT_NAME"] == "workflow_dispatch" and os.environ["GITHUB_RUN_ATTEMPT"] == "1"
            and os.environ["GITHUB_REF"].startswith("refs/tags/") and os.environ["GITHUB_REF_PROTECTED"] == "true",
            "Protected tag dispatch and first attempt required")
    require(revision(os.environ["EXPECTED_WORKFLOW_REVISION"])
            and os.environ["EXPECTED_WORKFLOW_REVISION"] == os.environ["GITHUB_SHA"], "Workflow revision differs")
    require(fields.get("repository") == os.environ["GITHUB_REPOSITORY"], "Candidate repository differs")
    require(revision(fields.get("candidate_revision")), "Invalid candidate revision")
    require(fields.get("class") in {"deploy", "inspect", "validate", "rollback"}, "Unrecognised operation")
    require(type(fields.get("run_deadline_epoch")) in {int, float}
            and time.time() < fields["run_deadline_epoch"] < time.time() + 8 * 86400, "Run deadline expired or invalid")
    scope = fields.get("scope")
    require(isinstance(scope, dict), "Operation scope is missing")
    allowed = {"control_sha256"}
    require(re.fullmatch(r"[0-9a-f]{64}", scope.get("control_sha256", "")), "Pin the approved control configuration")
    if fields["class"] in {"inspect", "validate"}:
        allowed |= {"mode", "lookback_seconds", "wait_seconds", "min_stations", "min_series", "min_observations"}
    if fields["class"] == "deploy":
        allowed |= {"publish_sha256", "base_image"}
        require(re.fullmatch(r"[0-9a-f]{64}", scope.get("publish_sha256", "")), "Pin the approved publication configuration")
        require(re.fullmatch(r"denoland/deno:2\.9\.8@sha256:[0-9a-f]{64}", scope.get("base_image", "")),
                "Pin the reviewed Deno base image")
    if fields["class"] == "rollback":
        allowed.add("restore_confirmed_candidate")
        require(scope.get("restore_confirmed_candidate", True) is True, "Invalid experiment restoration policy")
    require(not (scope.keys() - allowed), "Unexpected operation parameters")
    if fields["class"] in {"inspect", "validate"} and "mode" in scope:
        require(scope.get("mode") in ({"observe"} if fields["class"] == "inspect" else {"observe", "invoke"}),
                "Unrecognised validation mode")
        bounded_int(scope.get("lookback_seconds"), 1, 3600)
        bounded_int(scope.get("wait_seconds"), 0, 1800)
        bounded_int(scope.get("min_stations"), 1, 500)
        bounded_int(scope.get("min_series"), 1, 1000)
        bounded_int(scope.get("min_observations", 1), 0, 100_000)
    require(fields["class"] != "validate" or "mode" in scope, "Validation requires explicit workload criteria")
    if fields["class"] == "deploy":
        branch = fields.get("candidate_branch") or ""
        require(BRANCH.fullmatch(branch) and ".." not in branch and not branch.endswith((".", ".lock")),
                "An exact overnight branch is required")
    if fields["class"] == "rollback":
        require(revision(fields.get("rollback_to")) and fields["rollback_to"] != fields["candidate_revision"],
                "Rollback needs a distinct recorded source revision")
    if fields["class"] == "deploy":
        # The reviewed Deno 2.9.8 runtime has a reported permission bypass.
        # Do not admit editable source until a patched runtime or independently
        # enforced OS boundary has been reviewed and this gate is replaced.
        raise Refused("Hosted candidate deployment is disabled pending a reviewed runtime isolation fix")
    return fields


def read_config(name, expected):
    config = json.loads(os.environ[name])
    require(hashlib.sha256(canonical(config).encode()).hexdigest() == expected,
            "Protected environment configuration differs from the authorised scope")
    for key in ("project", "region"):
        require(SLUG.fullmatch(config.get(key, "")), f"Missing configured {key}")
    require(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", config.get("repository", "")), "Invalid registry repository")
    require(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", config.get("package", "")), "Invalid registry package")
    return config


def registry_image(config):
    return f'{config["region"]}-docker.pkg.dev/{config["project"]}/{config["repository"]}/{config["package"]}'


def git(path, *args):
    return subprocess.check_output(["git", "-C", path, *args], stdin=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, timeout=45)


def approve_delta(delta, entries):
    changed = set(delta)
    require(bool(changed) and changed <= ALLOWED_CHANGES, "Candidate changes are outside the Communities source allowlist")
    for path in changed:
        require(entries.get(path) == "100644 blob", f"Candidate must keep {path} a regular, non-executable file")


def verify_source(path, operation):
    base = os.environ["GITHUB_SHA"]
    sha = operation["candidate_revision"]
    require(git(path, "rev-parse", "HEAD").decode().strip() == sha, "Overnight branch head differs from the authorised commit")
    ancestry = subprocess.run(["git", "-C", path, "merge-base", "--is-ancestor", base, sha],
                              capture_output=True, timeout=45)
    require(ancestry.returncode == 0, "Candidate must descend from the reviewed workflow commit")
    delta = git(path, "diff", "--name-only", "-z", "--no-renames", base, sha).decode().split("\0")
    tree = git(path, "ls-tree", "-z", sha, "--", *sorted(ALLOWED_CHANGES)).decode().split("\0")
    entries = {item.split("\t", 1)[1]: item.split("\t", 1)[0].rsplit(" ", 1)[0] for item in tree if item}
    code = []
    for name in filter(None, delta):
        archive = re.fullmatch(r"archive/([0-9]{4}-[0-9]{2}-[0-9]{2})/(.+)", name)
        if not archive:
            code.append(name)
            continue
        source = archive[2]
        require(source in ALLOWED_CHANGES, "Archive is outside the Communities source allowlist")
        added = git(path, "log", "-1", "--diff-filter=A", "--format=%H", sha, "--", name).decode().strip()
        require(revision(added) and
                git(path, "rev-parse", f"{sha}:{name}") == git(path, "rev-parse", f"{added}^:{source}"),
                "Archive is not the exact pre-change source")
    approve_delta(code, entries)
    require(git(path, "show", f"{sha}:{DOCKERFILE}") == git(path, "show", f"{base}:{DOCKERFILE}"),
            "The build recipe differs from the reviewed workflow revision")


def output(**fields):
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as handle:
        for key, value in fields.items():
            handle.write(f"{key}={value}\n")


def payload(method, url, token, data=None, timeout=20):
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(url, data=None if data is None else canonical(data).encode(), headers=headers, method=method)
    with OPENER.open(req, timeout=timeout) as response:
        raw = response.read(2_000_001)
    if len(raw) > 2_000_000:
        raise Unconfirmed("Provider response exceeded its limit")
    return json.loads(raw)


def configuration_hash(service):
    template = deepcopy(service["template"])
    template.pop("revision", None)
    for item in template["containers"]:
        item.pop("image", None)
    annotations = template.get("annotations", {})
    template["annotations"] = {k: v for k, v in annotations.items() if k not in OWN_ANNOTATIONS}
    controlled = ("ingress", "launchStage", "binaryAuthorization", "scaling", "invokerIamDisabled",
                  "defaultUriDisabled", "iapEnabled", "customAudiences", "labels", "annotations")
    return hashlib.sha256(canonical({
        "template": template, **{key: service.get(key) for key in controlled}
    }).encode()).hexdigest()


def latest_traffic(service):
    traffic = service.get("traffic") or []
    if traffic:
        require(len(traffic) == 1 and traffic[0].get("type") == LATEST
                and traffic[0].get("percent") == 100 and not traffic[0].get("tag")
                and not traffic[0].get("revision"), "Service does not use unsplit latest-revision traffic")
    status = service.get("trafficStatuses") or []
    ready = service.get("latestReadyRevision")
    require(not service.get("reconciling") and ready and ready == service.get("latestCreatedRevision")
            and service.get("terminalCondition", {}).get("state") == "CONDITION_SUCCEEDED"
            and len(status) == 1 and status[0].get("percent") == 100
            and not status[0].get("tag") and status[0].get("revision") in {ready, ready.rsplit("/", 1)[-1]},
            "Cloud Run has not confirmed a single ready serving revision")
    return ready.rsplit("/", 1)[-1]


def resolved_image(item):
    spec = item["spec"]["containers"][0]["image"]
    observed = item["status"]["imageDigest"]
    if DIGEST.fullmatch(observed):
        base = spec.split("@", 1)[0]
        if ":" in base.rsplit("/", 1)[-1]:
            base = base.rsplit(":", 1)[0]
        return base + "@" + observed
    if "@" not in observed or not DIGEST.fullmatch(observed.rsplit("@", 1)[-1]):
        raise Unconfirmed("Provider did not return a resolved immutable image")
    return observed


def transition(service, operation, image, source, prior):
    require(bool(service.get("etag")), "Cloud Run did not expose an optimistic-lock etag")
    template = service["template"]
    require(len(template["containers"]) == 1, "Candidate deployment supports a single existing container")
    annotations = {k: v for k, v in template.get("annotations", {}).items() if k not in OWN_ANNOTATIONS}
    annotations.update({SOURCE_KEY: source, OP_KEY: operation["operation_id"]})
    if prior:
        annotations[PRIOR_KEY] = canonical(prior)
    service_name = service["name"].rsplit("/", 1)[-1]
    provider_revision = f'{service_name}-od-{operation["operation_id"][:12]}'
    require(SLUG.fullmatch(provider_revision), "Service name leaves insufficient room for the revision suffix")
    return {"etag": service["etag"], "template": {
        "containers": [{**template["containers"][0], "image": image}],
        "annotations": annotations, "revision": provider_revision,
    }}, provider_revision


class CloudRun:
    def __init__(self, config, token):
        self.config = config
        self.token = token
        project, region, service = (config[k] for k in ("project", "region", "service"))
        require(SLUG.fullmatch(service), "Invalid configured service name")
        self.name = f"projects/{project}/locations/{region}/services/{service}"
        project_number = config["project_number"]
        require(re.fullmatch(r"[0-9]{6,20}", project_number), "Invalid configured project number")
        alternate = f"projects/{project_number}/locations/{region}/services/{service}"
        self.service_names = {self.name, alternate}
        self.operation_parents = {name.split("/services/", 1)[0] for name in self.service_names}
        self.url = f"https://run.googleapis.com/v2/{self.name}"
        self.revisions = f"https://{region}-run.googleapis.com/apis/serving.knative.dev/v1/namespaces/{project}/revisions"

    def get_service(self):
        record = payload("GET", self.url, self.token)
        require(record["name"] in self.service_names, "Provider service name differed from the selected resource")
        require(configuration_hash(record) == self.config["configuration_sha256"],
                "Service configuration differs from the operator-approved baseline")
        return record

    def get_revision(self, name):
        require(SLUG.fullmatch(name or "") and name.startswith(self.config["service"] + "-"),
                "Revision is outside the configured service")
        record = payload("GET", f"{self.revisions}/{name}", self.token)
        meta = record["metadata"]
        require(meta["name"] == name and meta.get("labels", {}).get("serving.knative.dev/service") == self.config["service"],
                "Provider revision ownership could not be verified")
        image = resolved_image(record)
        annotations = meta.get("annotations", {})
        sha = annotations.get(SOURCE_KEY)
        if not sha:
            baseline = self.config["baseline"]
            require(name == baseline["run_revision"] and image == baseline["image"],
                    "Current revision needs independently approved baseline provenance")
            sha = baseline["source_revision"]
        require(revision(sha), "Invalid revision source provenance")
        return {"run_revision": name, "image": image, "source_revision": sha,
                "previous": json.loads(annotations[PRIOR_KEY]) if PRIOR_KEY in annotations else None,
                "operation_id": annotations.get(OP_KEY)}

    def observe(self):
        service = self.get_service()
        return service, self.get_revision(latest_traffic(service))

    def apply(self, operation, service, image, source, prior):
        change, expected = transition(service, operation, image, source, prior)
        mutation_window(self.config, operation)
        # Do not retry a PATCH or downgrade a failed/ambiguous mutation to a rejection.
        try:
            response = payload("PATCH", self.url + "?updateMask=template.containers,template.annotations,template.revision",
                               self.token, change)
            lro = response["name"]
            parent, _, operation_name = lro.partition("/operations/")
            if parent not in self.operation_parents or not re.fullmatch(r"[a-zA-Z0-9_-]+", operation_name):
                raise Unconfirmed("Unexpected provider operation identity")
            until = time.monotonic() + 360
            while time.monotonic() < until:
                observed = payload("GET", f"https://run.googleapis.com/v2/{lro}", self.token)
                if observed.get("done"):
                    if observed.get("error"):
                        raise Unconfirmed("Cloud Run reported a failed deployment operation")
                    after, deployed = self.observe()
                    if (deployed["run_revision"], deployed["source_revision"], deployed["image"], deployed["operation_id"]) != (
                            expected, source, image, operation["operation_id"]):
                        raise Unconfirmed("Serving revision/image did not match the authorised deployment")
                    return deployed
                time.sleep(5)
            raise Unconfirmed("Cloud Run rollout did not reach a confirmed serving state")
        except (Refused, KeyError, OSError, ValueError) as exc:
            raise Unconfirmed("Deployment state needs reconciliation") from exc


def mutation_window(config, operation):
    now = time.time()
    require(epoch(config["not_before"]) <= now < min(epoch(config["not_after"]), operation["run_deadline_epoch"]),
            "Outside the approved operating window")


def rollback_destination(cloud, operation, current):
    saved = current["previous"]
    require(current["source_revision"] == operation["candidate_revision"]
            and isinstance(saved, dict) and saved["source_revision"] == operation["rollback_to"],
            "Serving revision does not authorise the journalled rollback target")
    historical = cloud.get_revision(saved["run_revision"])
    require(all(historical[key] == saved[key] for key in ("image", "source_revision", "run_revision")),
            "Previous Cloud Run revision does not verify the rollback image")
    return historical


def provenance(record):
    return {key: record[key] for key in ("source_revision", "run_revision", "image")}


def numeric(source, key):
    value = source.get(key)
    return value if type(value) in {int, float} and 0 <= value <= 10**10 else None


def workload(entry):
    record = entry.get("jsonPayload") or {}
    diag = record.get("performance_diagnostics_v1") or {}
    db = diag.get("database") or {}
    values = {key: numeric(record, key) for key in
              ("stations_selected", "stations_processed", "series_polled", "observations_upserted", "wall_ms")}
    source_calls = diag.get("source_api") or {}
    values.update(
        source_calls=numeric(source_calls, "calls"),
        source_ms=numeric(source_calls, "total_with_backoff_ms"),
        checkpoint_ms={kind: numeric(db.get(kind) or {}, "total_ms") for kind in
                       ("species_checkpoints", "station_checkpoints")},
        db_calls={kind: numeric(data, "calls") for kind, data in db.items()
                  if kind in {"timeseries_references", "observations", "species_checkpoints", "station_checkpoints",
                              "latest_values"} and isinstance(data, dict)},
        log_insert_id=entry.get("insertId", ""),
        recorded_at=entry.get("timestamp", ""),
        run_started_at=record.get("run_started_at"),
        run_ended_at=record.get("run_ended_at"),
        run_evidence_id=record.get("run_evidence_id"),
    )
    return values, record


def classify_entries(entries, scope):
    # Latest terminal evidence wins. A failure must not be hidden by an earlier pass.
    for entry in entries:
        values, record = workload(entry)
        message = record.get("message")
        if message in {"failure", "child_timeout"} or record.get("run_status") in {"failed", "error"}:
            return "needs_rollback", "Communities reported a terminal execution failure", values
        if message == "skipped":
            return "rejected", "The existing ingestion policy skipped this manual run", values
        if message != "success":
            continue
        if (record.get("run_status") == "succeeded" and record.get("partial") is False
                and record.get("run_row_persisted") is True and entry.get("insertId")
                and values["run_started_at"] and values["run_ended_at"]
                and values["wall_ms"] is not None
                and values["stations_processed"] is not None and values["series_polled"] is not None
                and values["observations_upserted"] is not None
                and values["observations_upserted"] >= scope.get("min_observations", 1)
                and values["stations_selected"] == values["stations_processed"]
                and values["stations_processed"] >= scope["min_stations"]
                and values["series_polled"] >= scope["min_series"]):
            return "confirmed", "Trusted runner reported a complete workload after IngestDB acknowledged its run record", values
        return "rejected", "Latest run was partial, lacks evidence or did not meet the workload floor", values
    return "rejected", "No terminal ingestion evidence in the bounded observation window", {}


def log_entries(cloud, current, start, operation):
    filters = [
        'resource.type="cloud_run_revision"',
        f'resource.labels.service_name="{cloud.config["service"]}"',
        f'resource.labels.location="{cloud.config["region"]}"',
        f'resource.labels.revision_name="{current["run_revision"]}"',
        f'timestamp >= "{stamp(start)}"',
        'jsonPayload.run_evidence_id =~ "^[0-9a-f]{32}$"',
    ]
    messages = ["success", "failure", "child_timeout"]
    if operation["scope"]["mode"] == "invoke":
        messages.append("skipped")
        filters += [f'jsonPayload.run_evidence_id="{operation["operation_id"]}"', "jsonPayload.controller_invocation=true"]
    else:
        trigger = cloud.config["scheduled_trigger_mode"]
        require(trigger in {"manual", "safety"}, "Pin the existing scheduler trigger mode")
        filters += [f'jsonPayload.trigger_mode="{trigger}"', "jsonPayload.controller_invocation=false"]
    filters.append("(" + " OR ".join(f'jsonPayload.message="{message}"' for message in messages) + ")")
    entries = payload("POST", "https://logging.googleapis.com/v2/entries:list", cloud.token, {
        "resourceNames": ["projects/" + cloud.config["project"]],
        "filter": " AND ".join(filters), "orderBy": "timestamp desc", "pageSize": 20,
    })
    return entries.get("entries") or []


def request_run(config, operation, service):
    # The original HTTP wrapper decides due state and takes the existing database claim.
    require(config.get("allow_invoke") is True, "Manual validation invocation is disabled")
    secret = os.environ.get("CANDIDATE_DISPATCH_SECRET", "")
    require(bool(secret), "Manual validation dispatch secret was not supplied")
    uri = service.get("uri", "").rstrip("/")
    require(re.fullmatch(r"https://[a-z0-9-]+(?:\.[a-z0-9-]+)*\.run\.app", uri),
            "Provider did not return a canonical HTTPS Cloud Run service URI")
    req = Request(uri + "/run", method="POST", data=b'{"trigger_mode":"manual"}',
                  headers={"Content-Type": "application/json", "x-uk-aq-dispatch-secret": secret,
                           "x-uk-aq-run-evidence": operation["operation_id"]})
    mutation_window(config, operation)
    try:
        with OPENER.open(req, timeout=905) as response:
            result = json.loads(response.read(16384))
            if result.get("run_evidence_id") != operation["operation_id"] or result.get("ok") is not True:
                raise Unconfirmed("Manual invocation response did not match this operation")
    except HTTPError as exc:
        # A concurrent owner won admission, or the endpoint refused credentials.
        if exc.code in {401, 403, 409}:
            raise Refused(f"Existing invocation path declined the request (HTTP {exc.code})") from None
        if exc.code in {500, 504}:
            # Require revision-attributed terminal evidence below, not HTTP alone.
            return exc.code
        raise Unconfirmed("Manual validation response was ambiguous") from exc
    except OSError as exc:
        raise Unconfirmed("Manual validation may have started; reconcile before retry") from exc
    return 200


def observe_workload(cloud, current, operation, service):
    scope = operation["scope"]
    invoked = scope["mode"] == "invoke"
    start = time.time() if invoked else time.time() - scope["lookback_seconds"]
    outcome = request_run(cloud.config, operation, service) if invoked else None
    until = min(time.time() + scope["wait_seconds"], operation["run_deadline_epoch"])
    try:
        while True:
            result = classify_entries(log_entries(cloud, current, start, operation), scope)
            if result[0] != "rejected" or result[2] or time.time() >= until:
                break
            time.sleep(min(10, max(0, until - time.time())))
        _, verified = cloud.observe()
        if provenance(verified) != provenance(current):
            raise Unconfirmed("Serving revision changed during evidence collection")
    except Refused as exc:
        if invoked:
            raise Unconfirmed("Manual run preceded a failed provider state check") from exc
        raise
    status, evidence, metrics = result
    if invoked and ((outcome in {500, 504} and status != "needs_rollback") or not metrics):
        raise Unconfirmed("Manual invocation lacks matching terminal evidence")
    if metrics:
        metrics["sample_mode"] = scope["mode"]
        resources = service["template"]["containers"][0].get("resources", {}).get("limits") or {}
        # Configured allocation and measured wall time are estimate inputs, not metered usage.
        metrics["estimated_allocation_basis"] = {key: resources[key] for key in ("cpu", "memory") if key in resources}
        seconds = (metrics.get("wall_ms") or 0) / 1000
        if seconds:
            cpu = re.fullmatch(r"(\d+(?:\.\d+)?)(m?)", resources.get("cpu", ""))
            mem = re.fullmatch(r"(\d+)(Mi|Gi)", resources.get("memory", ""))
            if cpu:
                metrics["estimated_configured_vcpu_seconds"] = round(seconds * float(cpu[1]) / (1000 if cpu[2] else 1), 2)
            if mem:
                metrics["estimated_configured_mib_seconds"] = round(seconds * int(mem[1]) * (1024 if mem[2] == "Gi" else 1), 2)
    return status, evidence, metrics


def receipt(operation, status, evidence, current=None, previous=None, metrics=None):
    def evidence_ref(item):
        return f'{item["run_revision"]} {item["image"]}'
    if current:
        evidence += "; serving " + evidence_ref(current)
    if previous:
        evidence += "; prior " + evidence_ref(previous)
    value = {"operation_id": operation["operation_id"], "target": operation["target"], "status": status,
             "revision": current["source_revision"] if current else None,
             "previous_revision": previous["source_revision"] if previous else None, "evidence": evidence}
    if operation["class"] == "validate":
        value["accepted"] = status == "confirmed"
    if metrics:
        value["metrics"] = metrics
    Path(os.environ["RUNNER_TEMP"], "overnight-receipt.json").write_text(canonical(value) + "\n")


def control(operation):
    config = read_config("CONTROL_CONFIG", operation["scope"]["control_sha256"])
    require((config["target"], config["resource"]) == (operation["target"], operation["resource"]),
            "Request target is outside the reviewed deployment capability")
    cloud = CloudRun(config, os.environ["GOOGLE_ACCESS_TOKEN"])
    service, current = cloud.observe()
    kind = operation["class"]
    if kind == "inspect":
        evidence = "Observed exact serving Cloud Run revision"
        metrics = None
        if "mode" in operation["scope"]:
            state, detail, metrics = observe_workload(cloud, current, operation, service)
            evidence += f"; baseline evidence {state}: {detail}"
        return receipt(operation, "confirmed", evidence, current, metrics=metrics)
    require(operation["previously_observed_revision"] == current["source_revision"],
            "Run journal differs from observed Cloud Run state; inspect before continuing")
    if kind == "validate":
        require(operation["candidate_revision"] == current["source_revision"],
                "Requested candidate is not serving")
        require(current["previous"] and current["operation_id"],
                "Collect baseline evidence using inspect before validating a deployed candidate")
        status, evidence, metrics = observe_workload(cloud, current, operation, service)
        return receipt(operation, status, evidence, current, metrics=metrics)
    if kind == "rollback":
        previous = rollback_destination(cloud, operation, current)
        restored = cloud.apply(operation, service, previous["image"], previous["source_revision"], None)
        return receipt(operation, "confirmed", "Restored verified immutable image from " + previous["run_revision"],
                       restored, current)
    digest = os.environ.get("PUBLISHED_DIGEST", "")
    require(DIGEST.fullmatch(digest) and os.environ.get("PUBLISHED_SOURCE") == operation["candidate_revision"],
            "Image publication did not return the authorised candidate source and digest")
    require(os.environ.get("PUBLISHED_IMAGE") == registry_image(config),
            "Published repository does not match the deployment capability")
    image = registry_image(config) + "@" + digest
    require(image != current["image"] and operation["candidate_revision"] != current["source_revision"],
            "Candidate must differ from the serving deployment")
    deployed = cloud.apply(operation, service, image, operation["candidate_revision"], provenance(current))
    return receipt(operation, "confirmed", "Published candidate image verified and serving", deployed, current)


def write_context(path, sha, destination, recipe, base):
    inputs = []
    for line in recipe.splitlines():
        if line.startswith("COPY "):
            fields = line.split()
            require(len(fields) == 3 and re.fullmatch(r"[a-zA-Z0-9_./-]+", fields[1]), "Build recipe COPY format changed")
            inputs.append(fields[1])
    require(bool(inputs), "Build recipe contains no trusted inputs")
    destination.mkdir()
    for name in sorted(set(inputs)):
        require(not Path(name).is_absolute() and ".." not in Path(name).parts, "Invalid build input path")
        data = git(path, "show", f"{sha}:{name}")
        source = destination / name
        source.parent.mkdir(exist_ok=True, parents=True)
        source.write_bytes(data)
    (destination / "Dockerfile").write_text("FROM " + base + "\n" + recipe.split("\n", 1)[1])


def checkout_context(path, operation, destination, seed):
    verify_source(path, operation)
    reviewed = os.environ["GITHUB_SHA"]
    recipe = git(path, "show", f"{reviewed}:{DOCKERFILE}").decode("utf-8")
    base = os.environ.get("BASE_IMAGE", "")
    require(base == operation["scope"]["base_image"]
            and recipe.splitlines()[0] == "FROM " + base
            and re.fullmatch(r"denoland/deno:2\.9\.8@sha256:[0-9a-f]{64}", base),
            "Pin the reviewed immutable Deno base image digest")
    write_context(path, reviewed, seed, recipe, base)
    write_context(path, operation["candidate_revision"], destination, recipe, "communities-candidate-dependencies:local")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "context", "registry", "control", "fingerprint", "config-fingerprint", "build-rejected"))
    parser.add_argument("--request")
    parser.add_argument("--checkout")
    parser.add_argument("--context", type=Path)
    parser.add_argument("--seed", type=Path)
    args = parser.parse_args()
    operation = None
    try:
        if args.command == "fingerprint":
            print(configuration_hash(json.load(sys.stdin)))
            return 0
        if args.command == "config-fingerprint":
            print(hashlib.sha256(canonical(json.load(sys.stdin)).encode()).hexdigest())
            return 0
        operation = read_request(args.request)
        if args.command == "build-rejected":
            require(operation["class"] == "deploy", "Build failure receipt applies only to deployment")
            receipt(operation, "rejected", "Build or image publication failed before Cloud Run admission")
        elif args.command == "plan":
            output(kind=operation["class"], branch=operation.get("candidate_branch") if operation["class"] == "deploy" else "",
                   source=operation["candidate_revision"], operation=operation["operation_id"])
        elif args.command == "context":
            checkout_context(args.checkout, operation, args.context, args.seed)
        elif args.command == "registry":
            config = read_config("PUBLISH_CONFIG", operation["scope"]["publish_sha256"])
            output(image=registry_image(config), registry=config["region"] + "-docker.pkg.dev")
        else:
            control(operation)
    except Refused as exc:
        if args.command == "control" and operation is not None:
            receipt(operation, "rejected", str(exc))
        else:
            print(f"Prerequisite declined: {exc}", file=sys.stderr)
            return 1
    except (KeyError, TypeError, ValueError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
        # Provider bodies, URLs with signed credentials and application output must not leak.
        print(f"Operation unconfirmed ({type(exc).__name__}). Reconcile before retrying.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
