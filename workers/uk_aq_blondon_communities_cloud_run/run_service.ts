import { serve } from "https://deno.land/std@0.224.0/http/server.ts";
import {
  configureServiceEgressMetrics,
  flushServiceEgressMetrics,
  recordServiceEgressPostgrestResponse,
  serviceEgressBypassHeaders,
} from "../../supabase/functions/_shared/service_egress_metrics.ts";

import { legacyCommunitiesOwner } from "../../supabase/functions/ingest_breathelondon/ownership.ts";
import {
  resolveCommunitiesDatabaseTransactionMode,
  resolveCommunitiesExpectedDatabaseRole,
} from "../../supabase/functions/_shared/blondon_communities_db_config.ts";

configureServiceEgressMetrics("ingest.blondon_communities");

const PORT = Number(Deno.env.get("PORT") || "8080");
const LOCAL_INGEST_PORT = Number(Deno.env.get("BLONDON_COMMUNITIES_LOCAL_PORT") || "8000");
if (
  !Number.isInteger(LOCAL_INGEST_PORT) || LOCAL_INGEST_PORT < 1 ||
  LOCAL_INGEST_PORT > 65535 || LOCAL_INGEST_PORT === PORT
) {
  throw new Error("BLONDON_COMMUNITIES_LOCAL_PORT must be a valid TCP port different from PORT.");
}
const RUN_JOB_SCRIPT =
  "/app/workers/uk_aq_blondon_communities_cloud_run/run_job.ts";
const INGEST_SCRIPT_PATH = "/app/runtime/ingest_blondon_communities/cloud_run_ingest.ts";
const ALLOWED_TRIGGER_MODES = new Set(["safety", "task", "manual"]);
const CHILD_TIMEOUT_MS = 14 * 60 * 1000;
const CHILD_SHUTDOWN_GRACE_MS = 10 * 1000;
const CONNECTOR_CODE_ERROR =
  "Use connector_code=blondon_communities for Breathe London Communities. network_code/service_ref may remain breathelondon.";
const CONNECTOR_CODE = resolveCommunitiesConnectorCode(
  Deno.env.get("BLONDON_COMMUNITIES_CONNECTOR_CODE"),
);
const SUPABASE_URL = (Deno.env.get("SUPABASE_URL") || "").trim();
const SUPABASE_PRIVILEGED_KEY = (Deno.env.get("SB_SECRET_KEY") || "").trim();
const UK_AQ_CORE_SCHEMA = (Deno.env.get("UK_AQ_CORE_SCHEMA") || "uk_aq_core")
  .trim();
const UK_AQ_EDGE_UPSTREAM_SECRET = (Deno.env.get("UK_AQ_EDGE_UPSTREAM_SECRET") || "").trim();
const JOB_ENV_KEYS = [
  "SUPABASE_URL", "SB_SECRET_KEY", "UK_AQ_CORE_SCHEMA", "UK_AQ_RAW_SCHEMA",
  "BLONDON_COMMUNITIES_CONNECTOR_CODE", "BLONDON_COMMUNITIES_SERVICE_REF",
  "BLONDON_COMMUNITIES_DEFAULT_INTERVAL_MINUTES", "BLONDON_COMMUNITIES_IN_FLIGHT_TIMEOUT_MINUTES",
  "BLONDON_COMMUNITIES_CLAIM_TIMEOUT_MINUTES", "BLONDON_COMMUNITIES_DEFAULT_WINDOW_HOURS",
  "BLONDON_COMMUNITIES_DEFAULT_BATCH_LIMIT", "BLONDON_COMMUNITIES_STALE_LIMIT",
  "BLONDON_COMMUNITIES_REQUEST_PAYLOAD", "BLONDON_COMMUNITIES_LOCAL_PORT",
  "BLONDON_COMMUNITIES_ERROR_DROPBOX_ALLOWED_SUPABASE_URL",
  "BLONDON_COMMUNITIES_RAW_DROPBOX_ALLOWED_SUPABASE_URL",
  "BLONDON_COMMUNITIES_ERROR_DROPBOX_FOLDER", "UK_AIR_ERROR_DROPBOX_ALLOWED_SUPABASE_URL",
  "UK_AIR_RAW_DROPBOX_ALLOWED_SUPABASE_URL", "UK_AIR_ERROR_DROPBOX_FOLDER",
  "UK_AQ_DROPBOX_ROOT", "DROPBOX_APP_KEY", "DROPBOX_APP_SECRET",
  "DROPBOX_REFRESH_TOKEN", "BLONDON_COMMUNITIES_API_KEY", "BLONDON_COMMUNITIES_BASE_URL",
  "BLONDON_COMMUNITIES_SERVICE_LABEL", "BLONDON_COMMUNITIES_USER_AGENT",
  "BLONDON_COMMUNITIES_MAX_RUNTIME_SECONDS", "BLONDON_COMMUNITIES_WRITE_PROFILE",
  "BLONDON_COMMUNITIES_TIMESERIES_READ_TRANSPORT", "BLONDON_COMMUNITIES_DB_TRANSACTION_MODE",
  "BLONDON_COMMUNITIES_DB_EXPECTED_ROLE", "UK_AQ_GCP_CLOUD_RUN_DATABASE_URL",
  "UK_AQ_BLONDON_COMMUNITIES_DATABASE_URL",
  "UK_AQ_INGESTDB_CA_BASE64",
  "INGESTDB_RETENTION_DAYS", "OBSERVS_WRITE_MODE", "GCP_PROJECT_ID",
  "GOOGLE_CLOUD_PROJECT", "GCP_OBSERVS_PUBSUB_TOPIC", "OBSERVS_PUBSUB_PUBLISH_BATCH_SIZE",
  "OBS_AQIDB_SUPABASE_URL", "OBS_AQIDB_SECRET_KEY", "OBS_AQIDB_RPC_SCHEMA",
  "UK_AQ_SERVICE_EGRESS_METRICS_ENABLED", "UK_AQ_SERVICE_EGRESS_METRICS_SUPABASE_URL",
  "UK_AQ_SERVICE_EGRESS_METRICS_SB_SECRET_KEY", "UK_AQ_SERVICE_EGRESS_METRICS_SCHEMA",
  "UK_AQ_SERVICE_EGRESS_METRICS_RPC", "UK_AQ_ENV_NAME", "UK_AQ_PUBLIC_SCHEMA",
  "UK_AQ_EGRESS_LOG_SAMPLE_RATE", "UK_AQ_EGRESS_METRICS_DB_ENABLED",
  "UK_AQ_EGRESS_METRICS_CLEANUP_SAMPLE_RATE", "UK_AQ_EGRESS_METRICS_CLEANUP_MIN_INTERVAL_MS",
  "UK_AQ_EGRESS_METRICS_AGG_RETENTION_DAYS", "UK_AQ_EGRESS_METRICS_RAW_RETENTION_DAYS",
  "UK_AQ_POSTGREST_EGRESS_CAPTURE_ENABLED", "UK_AQ_POSTGREST_EGRESS_CAPTURE_SAMPLE_RATE",
  "UK_AQ_POSTGREST_EGRESS_CAPTURE_URLS",
  "OBSERVS_UPSERT_RPC", "OBSERVS_UPSERT_CHUNK_SIZE", "OBSERVS_UPSERT_RPC_RETRIES",
  "OBSERVS_UPSERT_RETRY_BASE_MS", "OBSERVS_UPSERT_TIMEOUT_SPLIT_MIN_ROWS",
  "OBSERVS_UPSERT_TIMEOUT_SPLIT_MAX_DEPTH", "OBSERVS_BUFFER_FLUSH_ROWS",
  "OBSERVS_OUTBOX_FLUSH_LIMIT",
] as const;

let inFlight = false;

function hasValidRunAuth(req: Request): boolean {
  if (!UK_AQ_EDGE_UPSTREAM_SECRET) return false;
  const upstream = (req.headers.get("x-uk-aq-upstream-auth") || "").trim();
  const dispatch = (req.headers.get("x-uk-aq-dispatch-secret") || "").trim();
  return upstream === UK_AQ_EDGE_UPSTREAM_SECRET ||
    dispatch === UK_AQ_EDGE_UPSTREAM_SECRET;
}

type RunJobResult = {
  success: boolean;
  code: number;
  signal: string | null;
  timedOut: boolean;
  timeoutSeconds?: number;
};

type PostgrestResponse = {
  ok: boolean;
  status: number;
  text: string;
  data: unknown;
};

type ConnectorState = {
  id: unknown;
  connector_code: unknown;
  last_run_start: unknown;
  last_run_end: unknown;
  last_run_status: unknown;
};

function resolveCommunitiesConnectorCode(raw: unknown): string {
  const value = typeof raw === "string" ? raw.trim() : "";
  if (value && value !== "blondon_communities") {
    throw new Error(CONNECTOR_CODE_ERROR);
  }
  return "blondon_communities";
}

async function cleanupStaleIngestProcesses(stage: string): Promise<void> {
  // Timeouts can leave a grandchild ingest process alive in the container.
  // Best-effort cleanup avoids port 8000 conflicts on the next run.
  const command = new Deno.Command("sh", {
    args: [
      "-lc",
      `pkill -f '${INGEST_SCRIPT_PATH.replace(/'/g, "'\\''")}' >/dev/null 2>&1 || true`,
    ],
    stdout: "null",
    stderr: "null",
  });
  try {
    await command.output();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.error(
      JSON.stringify({
        ts: new Date().toISOString(),
        service: "uk_aq_blondon_communities_cloud_run",
        message: "stale_process_cleanup_failed",
        stage,
        error: message,
      }),
    );
  }
}

function resolveTriggerMode(req: Request, body: unknown): string {
  const url = new URL(req.url);
  const queryMode = url.searchParams.get("trigger_mode");
  if (queryMode && ALLOWED_TRIGGER_MODES.has(queryMode)) {
    return queryMode;
  }

  const headerMode = (
    req.headers.get("x-blondon-communities-trigger-mode") ||
    ""
  ).trim().toLowerCase();
  if (headerMode && ALLOWED_TRIGGER_MODES.has(headerMode)) {
    return headerMode;
  }

  const root = body && typeof body === "object" && !Array.isArray(body)
    ? body as Record<string, unknown>
    : null;
  const bodyMode = typeof root?.trigger_mode === "string"
    ? root.trigger_mode.trim().toLowerCase()
    : "";
  if (bodyMode && ALLOWED_TRIGGER_MODES.has(bodyMode)) {
    return bodyMode;
  }

  return "manual";
}

function toStringOrNull(value: unknown): string | null {
  if (typeof value !== "string") {
    return null;
  }
  const trimmed = value.trim();
  return trimmed || null;
}

function toIntegerOrNull(value: unknown): number | null {
  const num = Number(value);
  if (!Number.isFinite(num)) {
    return null;
  }
  return Math.trunc(num);
}

function toObject(value: unknown): Record<string, unknown> | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return null;
  }
  return value as Record<string, unknown>;
}

function postgrestHeaders(write = false): Record<string, string> {
  const headers: Record<string, string> = {
    apikey: SUPABASE_PRIVILEGED_KEY,
    Accept: "application/json",
    "Accept-Profile": UK_AQ_CORE_SCHEMA,
    ...serviceEgressBypassHeaders(),
  };
  if (write) {
    headers["Content-Type"] = "application/json";
    headers["Content-Profile"] = UK_AQ_CORE_SCHEMA;
  }
  return headers;
}

async function postgrestRequest(
  method: string,
  path: string,
  options: {
    query?: Record<string, string>;
    body?: unknown;
    prefer?: string;
  } = {},
): Promise<PostgrestResponse> {
  const url = new URL(`${SUPABASE_URL.replace(/\/$/, "")}/rest/v1/${path}`);
  if (options.query) {
    for (const [key, value] of Object.entries(options.query)) {
      if (!value) {
        continue;
      }
      url.searchParams.set(key, value);
    }
  }
  const headers = postgrestHeaders(method !== "GET");
  if (options.prefer) {
    headers.Prefer = options.prefer;
  }
  const startedAt = Date.now();
  const response = await fetch(url.toString(), {
    method,
    headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
  });
  const text = await response.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = text;
    }
  }
  recordServiceEgressPostgrestResponse({
    durationMs: Date.now() - startedAt,
    httpStatus: response.status,
    method,
    responseBytes: new TextEncoder().encode(text).byteLength,
    responseData: data,
    routePath: path,
    sourceUrl: SUPABASE_URL,
    measurementMethod: "body_utf8",
  });
  return { ok: response.ok, status: response.status, text, data };
}

async function recoverTimedOutConnectorState(
  timeoutSeconds: number,
): Promise<void> {
  if (!SUPABASE_URL || !SUPABASE_PRIVILEGED_KEY) {
    console.error(
      JSON.stringify({
        ts: new Date().toISOString(),
        service: "uk_aq_blondon_communities_cloud_run",
        message: "timeout_recovery_skipped",
        reason: "missing_supabase_config",
      }),
    );
    return;
  }

  const connectorResponse = await postgrestRequest("GET", "connectors", {
    query: {
      connector_code: `eq.${CONNECTOR_CODE}`,
      select: "id,connector_code,last_run_start,last_run_end,last_run_status",
      limit: "1",
    },
  });
  if (!connectorResponse.ok) {
    throw new Error(
      `timeout_recovery_load_failed (${connectorResponse.status}): ${connectorResponse.text}`,
    );
  }

  const rows = Array.isArray(connectorResponse.data) ? connectorResponse.data : [];
  const connector = toObject(rows[0]) as ConnectorState | null;
  const connectorId = toIntegerOrNull(connector?.id);
  const lastRunStart = toStringOrNull(connector?.last_run_start);
  const lastRunEnd = toStringOrNull(connector?.last_run_end);
  if (connectorId === null || !lastRunStart || lastRunEnd) {
    return;
  }

  const runEndedAtIso = new Date().toISOString();
  const revision = (Deno.env.get("K_REVISION") || "").trim() || "unknown";
  const runMessage =
    `cloud_run child_timeout after ${timeoutSeconds}s on revision ${revision}`;

  const connectorPatch = await postgrestRequest("PATCH", "connectors", {
    query: { id: `eq.${connectorId}` },
    body: {
      last_run_end: runEndedAtIso,
      last_run_status: "failed",
      last_run_message: runMessage,
    },
    prefer: "return=minimal",
  });
  if (!connectorPatch.ok) {
    throw new Error(
      `timeout_recovery_patch_failed (${connectorPatch.status}): ${connectorPatch.text}`,
    );
  }

  const runInsert = await postgrestRequest("POST", "uk_aq_ingest_runs", {
    body: {
      connector_id: connectorId,
      connector_code: CONNECTOR_CODE,
      run_started_at: lastRunStart,
      run_ended_at: runEndedAtIso,
      run_status: "failed",
      run_message: runMessage,
      response_status: 504,
      response_payload: {
        timed_out: true,
        timeout_seconds: timeoutSeconds,
        wrapper: "cloud_run_run_service",
      },
    },
    prefer: "return=minimal",
  });
  if (!runInsert.ok) {
    throw new Error(
      `timeout_recovery_insert_run_failed (${runInsert.status}): ${runInsert.text}`,
    );
  }
}

async function runJob(
  triggerMode: string,
  currentTaskName: string | null,
  evidenceId: string,
  controllerInvocation: boolean,
): Promise<RunJobResult> {
  const childEnv: Record<string, string> = {
    BLONDON_COMMUNITIES_TRIGGER_MODE: triggerMode,
    DENO_DIR: "/deno-dir",
  };
  for (const key of JOB_ENV_KEYS) {
    const value = Deno.env.get(key);
    if (value !== undefined) childEnv[key] = value;
  }
  const transactionMode = resolveCommunitiesDatabaseTransactionMode(
    childEnv.BLONDON_COMMUNITIES_DB_TRANSACTION_MODE,
  );
  const ingestDbCaBase64 = childEnv.UK_AQ_INGESTDB_CA_BASE64;
  delete childEnv.UK_AQ_INGESTDB_CA_BASE64;
  if (transactionMode === "optimised") {
    if (!ingestDbCaBase64) {
      throw new Error(
        "Optimised Communities mode requires UK_AQ_INGESTDB_CA_BASE64.",
      );
    }
    childEnv.UK_AQ_INGESTDB_CA_BASE64 = ingestDbCaBase64;
  }
  resolveCommunitiesExpectedDatabaseRole(
    transactionMode,
    childEnv.BLONDON_COMMUNITIES_DB_EXPECTED_ROLE,
  );
  const writeProfile = childEnv.BLONDON_COMMUNITIES_WRITE_PROFILE;
  const readTransport = childEnv.BLONDON_COMMUNITIES_TIMESERIES_READ_TRANSPORT ??
    "postgrest";
  if (
    writeProfile !== "postgrest" && writeProfile !== "observations" &&
    writeProfile !== "observations_checkpoints" && writeProfile !== "all_database"
  ) {
    throw new Error(
      "BLONDON_COMMUNITIES_WRITE_PROFILE must be explicitly set to a supported profile.",
    );
  }
  if (readTransport !== "postgrest" && readTransport !== "database") {
    throw new Error(
      "BLONDON_COMMUNITIES_TIMESERIES_READ_TRANSPORT must be exactly postgrest or database.",
    );
  }
  if (transactionMode === "optimised" && writeProfile !== "all_database") {
    throw new Error(
      "Optimised Communities database mode requires BLONDON_COMMUNITIES_WRITE_PROFILE=all_database.",
    );
  }
  const sharedDatabaseUrl = childEnv.UK_AQ_GCP_CLOUD_RUN_DATABASE_URL;
  const dedicatedDatabaseUrl = childEnv.UK_AQ_BLONDON_COMMUNITIES_DATABASE_URL;
  delete childEnv.UK_AQ_GCP_CLOUD_RUN_DATABASE_URL;
  delete childEnv.UK_AQ_BLONDON_COMMUNITIES_DATABASE_URL;
  const databaseUrlKey = transactionMode === "optimised"
    ? "UK_AQ_BLONDON_COMMUNITIES_DATABASE_URL"
    : "UK_AQ_GCP_CLOUD_RUN_DATABASE_URL";
  const databaseRequired = transactionMode === "optimised" ||
    writeProfile !== "postgrest" || readTransport === "database";
  const selectedDatabaseUrl = transactionMode === "optimised"
    ? dedicatedDatabaseUrl
    : sharedDatabaseUrl;
  if (databaseRequired) {
    if (!selectedDatabaseUrl) {
      throw new Error(`Missing required environment variable: ${databaseUrlKey}`);
    }
    childEnv[databaseUrlKey] = selectedDatabaseUrl;
  }
  if (currentTaskName) {
    childEnv.BLONDON_COMMUNITIES_CURRENT_TASK_NAME = currentTaskName;
  }
  const denoExecutable = Deno.execPath();
  const child = new Deno.Command(denoExecutable, {
    args: [
      "run",
      "--cached-only",
      "--no-config",
      "--lock=/app/deno.lock",
      "--no-prompt",
      "--allow-env",
      "--allow-net",
      // The job starts with a cleared environment and cannot resolve a command name here.
      `--allow-run=${denoExecutable}`,
      RUN_JOB_SCRIPT,
      evidenceId,
      String(controllerInvocation),
    ],
    env: childEnv,
    clearEnv: true,
    stdout: "inherit",
    stderr: "inherit",
  }).spawn();
  const statusPromise = child.status;
  statusPromise.catch(() => {
    // Avoid an unhandled rejection if the child exits after the timeout path returns.
  });
  let timeout: number | undefined;
  const timeoutPromise = new Promise<"timeout">((resolve) => {
    timeout = setTimeout(() => resolve("timeout"), CHILD_TIMEOUT_MS);
  });
  const result = await Promise.race([statusPromise, timeoutPromise]);
  if (timeout !== undefined) {
    clearTimeout(timeout);
  }
  if (result !== "timeout") {
    return {
      success: result.success,
      code: result.code,
      signal: result.signal,
      timedOut: false,
    };
  }

  console.error(
    JSON.stringify({
      ts: new Date().toISOString(),
      service: "uk_aq_blondon_communities_cloud_run",
      message: "child_timeout",
      run_evidence_id: evidenceId,
      controller_invocation: controllerInvocation,
      timeout_seconds: Math.trunc(CHILD_TIMEOUT_MS / 1000),
      trigger_mode: triggerMode,
      current_task_name: currentTaskName,
    }),
  );
  try {
    child.kill("SIGTERM");
  } catch {
    // Child may already have exited between timeout and termination.
  }
  const terminated = await Promise.race([
    statusPromise.then((status) => ({ status })),
    new Promise<"grace_timeout">((resolve) =>
      setTimeout(() => resolve("grace_timeout"), CHILD_SHUTDOWN_GRACE_MS)
    ),
  ]);
  if (terminated === "grace_timeout") {
    try {
      child.kill("SIGKILL");
    } catch {
      // Ignore; statusPromise below will settle if the process is already gone.
    }
    return {
      success: false,
      code: -1,
      signal: "SIGKILL",
      timedOut: true,
      timeoutSeconds: Math.trunc(CHILD_TIMEOUT_MS / 1000),
    };
  }
  const status = terminated.status;
  return {
    success: false,
    code: status.code,
    signal: status.signal,
    timedOut: true,
    timeoutSeconds: Math.trunc(CHILD_TIMEOUT_MS / 1000),
  };
}

serve(async (req: Request) => {
  if (req.method === "GET") {
    return new Response(
      JSON.stringify({
        ok: true,
        service: "uk_aq_blondon_communities_cloud_run",
        ...(hasValidRunAuth(req) ? { in_flight: inFlight } : {}),
      }),
      {
        status: 200,
        headers: { "content-type": "application/json" },
      },
    );
  }
  if (req.method !== "POST") {
    return new Response("Method not allowed", { status: 405 });
  }

  if (!hasValidRunAuth(req)) {
    return new Response(JSON.stringify({ ok: false, error: "forbidden" }), {
      status: 403,
      headers: { "content-type": "application/json" },
    });
  }
  if (inFlight) {
    return new Response(
      JSON.stringify({
        ok: false,
        error: "run_in_flight",
      }),
      {
        status: 409,
        headers: { "content-type": "application/json" },
      },
    );
  }

  let body: unknown = null;
  try {
    body = await req.json();
  } catch {
    body = null;
  }
  const triggerMode = resolveTriggerMode(req, body);
  const requestedEvidenceId = req.headers.get("x-uk-aq-run-evidence") || "";
  const controllerInvocation = triggerMode === "manual" &&
    /^[0-9a-f]{32}$/.test(requestedEvidenceId);
  const evidenceId = controllerInvocation
    ? requestedEvidenceId
    : crypto.randomUUID().replaceAll("-", "");
  const currentTaskName =
    (req.headers.get("x-cloudtasks-taskname") || "").trim() || null;

  if (inFlight) return Response.json({ ok: false, error: "run_in_flight" }, { status: 409 });
  inFlight = true;
  try {
    if (!await legacyCommunitiesOwner(Deno.env.get("BLONDON_COMMUNITIES_OWNER_CONTROL_URL"),
      UK_AQ_EDGE_UPSTREAM_SECRET)) {
      return Response.json({ ok: false, error: "communities_owner_fenced" }, { status: 503 });
    }
    await cleanupStaleIngestProcesses("pre_run");
    const result = await runJob(
      triggerMode,
      currentTaskName,
      evidenceId,
      controllerInvocation,
    );
    if (result.timedOut) {
      await cleanupStaleIngestProcesses("post_timeout");
    }
    if (result.timedOut) {
      try {
        await recoverTimedOutConnectorState(result.timeoutSeconds ?? 0);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        console.error(
          JSON.stringify({
            ts: new Date().toISOString(),
            service: "uk_aq_blondon_communities_cloud_run",
            message: "timeout_recovery_failed",
            error: message,
          }),
        );
      }
    }
    return new Response(
      JSON.stringify({
        ok: result.success,
        trigger_mode: triggerMode,
        run_evidence_id: evidenceId,
        current_task_name: currentTaskName,
        code: result.code,
        signal: result.signal,
        timed_out: result.timedOut,
        timeout_seconds: result.timeoutSeconds ?? null,
      }),
      {
        status: result.timedOut ? 504 : result.success ? 200 : 500,
        headers: { "content-type": "application/json" },
      },
    );
  } finally {
    inFlight = false;
    void flushServiceEgressMetrics();
  }
}, { port: PORT });
