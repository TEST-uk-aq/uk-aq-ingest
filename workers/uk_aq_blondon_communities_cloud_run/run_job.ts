import "../../supabase/functions/_shared/fetch_egress_patch.ts";
import {
  configureServiceEgressMetrics,
  flushServiceEgressMetrics,
  recordServiceEgressPostgrestResponse,
  serviceEgressBypassHeaders,
} from "../../supabase/functions/_shared/service_egress_metrics.ts";
import {
  normalizeDropboxPath,
  uploadErrorLogJsonToDropbox,
} from "../shared/dropbox_error_log.ts";
import { startObservsPublishBroker } from "./observs_publish_broker.ts";
import {
  resolveCommunitiesDatabaseTransactionMode,
  resolveCommunitiesExpectedDatabaseRole,
} from "../../supabase/functions/_shared/blondon_communities_db_config.ts";

configureServiceEgressMetrics("ingest.blondon_communities");

const CONNECTOR_CODE_ERROR =
  "Use connector_code=blondon_communities for Breathe London Communities. network_code/service_ref may remain breathelondon.";
const CONNECTOR_CODE = resolveCommunitiesConnectorCode(
  Deno.env.get("BLONDON_COMMUNITIES_CONNECTOR_CODE"),
);
const SERVICE_REF =
  (Deno.env.get("BLONDON_COMMUNITIES_SERVICE_REF") || "breathelondon").trim();
const SCHEDULER_BACKEND_SUPABASE_FUNCTION = "supabase_function";
const SCHEDULER_BACKEND_GOOGLE_CLOUD_RUN = "google_cloud_run";
const RUN_TIMEOUT_MINUTES_DEFAULT = 14;
const DEFAULT_INTERVAL_MINUTES = parsePositiveInt(
  Deno.env.get("BLONDON_COMMUNITIES_DEFAULT_INTERVAL_MINUTES"),
  60,
);
const IN_FLIGHT_TIMEOUT_MINUTES = parsePositiveInt(
  Deno.env.get("BLONDON_COMMUNITIES_IN_FLIGHT_TIMEOUT_MINUTES"),
  RUN_TIMEOUT_MINUTES_DEFAULT,
);
const CLAIM_TIMEOUT_MINUTES = parsePositiveInt(
  Deno.env.get("BLONDON_COMMUNITIES_CLAIM_TIMEOUT_MINUTES"),
  RUN_TIMEOUT_MINUTES_DEFAULT,
);
const DEFAULT_WINDOW_HOURS = parsePositiveInt(
  Deno.env.get("BLONDON_COMMUNITIES_DEFAULT_WINDOW_HOURS"),
  6,
);
const DEFAULT_BATCH_LIMIT = parsePositiveInt(
  Deno.env.get("BLONDON_COMMUNITIES_DEFAULT_BATCH_LIMIT"),
  10,
);
const DEFAULT_STALE_LIMIT = parsePositiveInt(
  Deno.env.get("BLONDON_COMMUNITIES_STALE_LIMIT"),
  4,
);
const PORT = parsePositiveInt(
  Deno.env.get("BLONDON_COMMUNITIES_LOCAL_PORT") || Deno.env.get("PORT"),
  8000,
);
const REQUEST_PAYLOAD_RAW = (Deno.env.get("BLONDON_COMMUNITIES_REQUEST_PAYLOAD") ||
  "{}").trim();
const REQUEST_PAYLOAD_OVERRIDES = parseRequestPayload(REQUEST_PAYLOAD_RAW);
const CRON_SECRET = crypto.randomUUID() + crypto.randomUUID();
const BLONDON_COMMUNITIES_INGEST_SCRIPT_PATH =
  "/app/runtime/ingest_blondon_communities/cloud_run_ingest.ts";

function configuredDestination(
  key: string,
  protocol = "https:",
  configuredRaw?: string,
): string {
  const raw = configuredRaw ?? Deno.env.get(key) ?? "";
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new Error(`Missing or malformed ${key} destination`);
  }
  const hostname = url.hostname.toLowerCase().replace(/\.$/, "");
  if ((protocol === "https:" ? url.protocol !== "https:" :
    !["postgres:", "postgresql:"].includes(url.protocol)) ||
    !hostname || url.hostname.endsWith(".") ||
    ["metadata.google.internal", "169.254.169.254"].includes(hostname) ||
    url.hash ||
    protocol === "https:" && (url.username || url.password || (url.port && url.port !== "443")) ||
    protocol === "postgres:" && url.port !== "6543") {
    throw new Error(`Invalid ${key} destination`);
  }
  return `${hostname}:${url.port || "443"}`;
}

const SUPABASE_URL = requiredEnv("SUPABASE_URL");
const SUPABASE_PRIVILEGED_KEY = requiredEnvAny(["SB_SECRET_KEY"]);
const UK_AQ_CORE_SCHEMA = (Deno.env.get("UK_AQ_CORE_SCHEMA") || "uk_aq_core")
  .trim();
const UK_AQ_RAW_SCHEMA = (Deno.env.get("UK_AQ_RAW_SCHEMA") || "uk_aq_raw")
  .trim();
const REST_BASE_URL = `${SUPABASE_URL.replace(/\/$/, "")}/rest/v1`;
const UK_AQ_DROPBOX_ROOT = normalizeDropboxPath(
  Deno.env.get("UK_AQ_DROPBOX_ROOT") ?? "",
);
const DROPBOX_APP_KEY = (Deno.env.get("DROPBOX_APP_KEY") || "").trim();
const DROPBOX_APP_SECRET = (Deno.env.get("DROPBOX_APP_SECRET") || "").trim();
const DROPBOX_REFRESH_TOKEN = (Deno.env.get("DROPBOX_REFRESH_TOKEN") || "")
  .trim();
const DROPBOX_ERROR_ALLOWED_SUPABASE_URL = (
  Deno.env.get("BLONDON_COMMUNITIES_ERROR_DROPBOX_ALLOWED_SUPABASE_URL") ??
  Deno.env.get("UK_AIR_ERROR_DROPBOX_ALLOWED_SUPABASE_URL") ??
  Deno.env.get("BLONDON_COMMUNITIES_RAW_DROPBOX_ALLOWED_SUPABASE_URL") ??
  Deno.env.get("UK_AIR_RAW_DROPBOX_ALLOWED_SUPABASE_URL") ??
  ""
).trim();
const DROPBOX_ERROR_FOLDER = (
  Deno.env.get("BLONDON_COMMUNITIES_ERROR_DROPBOX_FOLDER") ??
  Deno.env.get("UK_AIR_ERROR_DROPBOX_FOLDER") ??
  "/error_log"
).trim();

type IngestResponse = {
  ok: boolean;
  status: number;
  body: unknown;
  raw: string;
};
type ConnectorConfig = {
  id: unknown;
  connector_code: unknown;
  poll_enabled: unknown;
  poll_interval_minutes: unknown;
  poll_window_hours: unknown;
  poll_timeseries_batch_size: unknown;
  scheduler_backend: unknown;
  last_polled_at: unknown;
  last_run_start: unknown;
  last_run_end: unknown;
  last_run_status: unknown;
};

type DispatchClaimRow = {
  claimed: unknown;
  connector_id: unknown;
  last_run_start: unknown;
  last_run_end: unknown;
};

function requiredEnv(name: string): string {
  const value = (Deno.env.get(name) || "").trim();
  if (!value) {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return value;
}

function resolveCommunitiesConnectorCode(raw: unknown): string {
  const value = typeof raw === "string" ? raw.trim() : "";
  if (value && value !== "blondon_communities") {
    throw new Error(CONNECTOR_CODE_ERROR);
  }
  return "blondon_communities";
}

function requiredEnvAny(names: string[]): string {
  for (const name of names) {
    const value = (Deno.env.get(name) || "").trim();
    if (value) {
      return value;
    }
  }
  throw new Error(
    `Missing required environment variable: one of ${names.join(", ")}`,
  );
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  const value = Number(raw || "");
  if (!Number.isFinite(value) || value <= 0) {
    return fallback;
  }
  return Math.trunc(value);
}

function parseBool(raw: string | undefined, fallback = false): boolean {
  if (raw === undefined || raw === null) {
    return fallback;
  }
  const value = String(raw).trim().toLowerCase();
  if (!value) {
    return fallback;
  }
  return ["1", "true", "yes", "y", "on"].includes(value);
}

function parseRequestPayload(raw: string): Record<string, unknown> {
  if (!raw) {
    return {};
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (_error) {
    throw new Error("BLONDON_COMMUNITIES_REQUEST_PAYLOAD must be valid JSON.");
  }
  const payload = toObject(parsed);
  if (!payload) {
    throw new Error("BLONDON_COMMUNITIES_REQUEST_PAYLOAD must be a JSON object.");
  }
  return payload;
}

function toObject(value: unknown): Record<string, unknown> | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return null;
  }
  return value as Record<string, unknown>;
}

function toStringOrNull(value: unknown): string | null {
  if (typeof value !== "string") {
    return null;
  }
  const trimmed = value.trim();
  return trimmed ? trimmed : null;
}

function toIntegerOrNull(value: unknown): number | null {
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) {
    return null;
  }
  return Math.trunc(parsed);
}

function toPositiveIntegerOrNull(value: unknown): number | null {
  const parsed = toIntegerOrNull(value);
  if (parsed === null || parsed <= 0) {
    return null;
  }
  return parsed;
}

function parseTimestamp(value: unknown): Date | null {
  const text = toStringOrNull(value);
  if (!text) {
    return null;
  }
  const date = new Date(text);
  if (Number.isNaN(date.getTime())) {
    return null;
  }
  return date;
}

function shortError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function evaluateDue(connector: ConnectorConfig | null, now: Date): {
  due: boolean;
  reason: string;
  intervalMinutes: number;
} {
  if (!connector) {
    return {
      due: false,
      reason: "connector_not_found",
      intervalMinutes: DEFAULT_INTERVAL_MINUTES,
    };
  }

  if (connector.poll_enabled !== true) {
    return {
      due: false,
      reason: "poll_disabled",
      intervalMinutes: DEFAULT_INTERVAL_MINUTES,
    };
  }

  const schedulerBackend = toStringOrNull(connector.scheduler_backend) ||
    SCHEDULER_BACKEND_SUPABASE_FUNCTION;
  if (schedulerBackend !== SCHEDULER_BACKEND_GOOGLE_CLOUD_RUN) {
    return {
      due: false,
      reason: "scheduler_backend_not_cloud_run",
      intervalMinutes: DEFAULT_INTERVAL_MINUTES,
    };
  }

  const intervalMinutes = toIntegerOrNull(connector.poll_interval_minutes) ||
    DEFAULT_INTERVAL_MINUTES;

  const runStartedAt = parseTimestamp(connector.last_run_start);
  const runEndedAt = parseTimestamp(connector.last_run_end);
  if (runStartedAt && !runEndedAt) {
    const runningGuardMs =
      Math.max(intervalMinutes, IN_FLIGHT_TIMEOUT_MINUTES) * 60 * 1000;
    const ageMs = now.getTime() - runStartedAt.getTime();
    if (Number.isFinite(ageMs) && ageMs >= 0 && ageMs < runningGuardMs) {
      return { due: false, reason: "in_flight", intervalMinutes };
    }
  }

  const anchor = runStartedAt || parseTimestamp(connector.last_polled_at);
  if (!anchor) {
    return { due: true, reason: "first_run", intervalMinutes };
  }

  const elapsedMs = now.getTime() - anchor.getTime();
  if (elapsedMs < intervalMinutes * 60 * 1000) {
    return { due: false, reason: "not_due", intervalMinutes };
  }

  return { due: true, reason: "due", intervalMinutes };
}

function getWindowHours(connector: ConnectorConfig | null): number {
  const value = toPositiveIntegerOrNull(connector?.poll_window_hours);
  if (value !== null) {
    return value;
  }
  return DEFAULT_WINDOW_HOURS;
}

function getBatchLimit(connector: ConnectorConfig | null): number {
  const value = toPositiveIntegerOrNull(connector?.poll_timeseries_batch_size);
  if (value !== null) {
    return value;
  }
  return DEFAULT_BATCH_LIMIT;
}

function postgrestHeaders(
  schema: string,
  write = false,
): Record<string, string> {
  const headers: Record<string, string> = {
    apikey: SUPABASE_PRIVILEGED_KEY,
    Accept: "application/json",
    "Accept-Profile": schema,
    ...serviceEgressBypassHeaders(),
  };
  if (write) {
    headers["Content-Type"] = "application/json";
    headers["Content-Profile"] = schema;
  }
  return headers;
}

function withQuery(path: string, query?: Record<string, string>): string {
  const url = new URL(`${REST_BASE_URL}/${path}`);
  if (query) {
    for (const [key, value] of Object.entries(query)) {
      if (!value) {
        continue;
      }
      url.searchParams.set(key, value);
    }
  }
  return url.toString();
}

async function postgrestRequest(
  method: string,
  path: string,
  options: {
    schema?: string;
    query?: Record<string, string>;
    body?: unknown;
    prefer?: string;
  } = {},
): Promise<{ ok: boolean; status: number; text: string; data: unknown }> {
  const schema = options.schema || UK_AQ_CORE_SCHEMA;
  const write = method !== "GET";
  const headers = postgrestHeaders(schema, write);
  if (options.prefer) {
    headers.Prefer = options.prefer;
  }
  const startedAt = Date.now();
  const response = await fetch(withQuery(path, options.query), {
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

async function loadStationRefs(params: {
  batchLimit: number;
  staleLimit?: number;
}): Promise<string[]> {
  const body: Record<string, unknown> = {
    batch_limit: Math.max(1, Math.trunc(params.batchLimit)),
  };
  if (
    params.staleLimit !== undefined &&
    Number.isFinite(params.staleLimit) &&
    params.staleLimit > 0
  ) {
    body.stale_limit = Math.trunc(params.staleLimit);
  }
  const response = await postgrestRequest(
    "POST",
    "rpc/blondon_communities_select_station_refs",
    {
      body,
      schema: UK_AQ_CORE_SCHEMA,
    },
  );
  if (!response.ok) {
    throw new Error(
      `Failed to load station refs (${response.status}): ${response.text}`,
    );
  }
  if (!Array.isArray(response.data)) {
    return [];
  }
  return response.data
    .map((value) => toStringOrNull(value))
    .filter((value): value is string => Boolean(value));
}

async function buildIngestPayload(
  connector: ConnectorConfig | null,
): Promise<{
  payload: Record<string, unknown>;
  batchLimit: number;
  windowHours: number;
  stationRefs: string[];
}> {
  const payload: Record<string, unknown> = {
    ...REQUEST_PAYLOAD_OVERRIDES,
  };
  const connectorCode = resolveCommunitiesConnectorCode(
    payload.connector_code ?? CONNECTOR_CODE,
  );
  const serviceRef = toStringOrNull(payload.service_ref) || SERVICE_REF;
  const batchLimit = getBatchLimit(connector);
  const windowHours = getWindowHours(connector);
  const staleLimit = toPositiveIntegerOrNull(payload.stale_limit) ??
    DEFAULT_STALE_LIMIT;
  const stationRefs = await loadStationRefs({
    batchLimit,
    staleLimit,
  });

  payload.connector_code = connectorCode;
  payload.service_ref = serviceRef;
  payload.skip_stations = true;
  payload.active_only = parseBool(
    String(payload.active_only ?? "false"),
    false,
  );
  if (payload.initial_days !== undefined) {
    payload.initial_days = toPositiveIntegerOrNull(payload.initial_days);
  }
  payload.window_hours = windowHours;
  payload.batch_size = batchLimit;
  payload.station_refs = stationRefs;

  return {
    payload,
    batchLimit,
    windowHours,
    stationRefs,
  };
}

function deriveRunSummary(ingestResponse: IngestResponse): {
  runStatus: string;
  runMessage: string;
  payload: Record<string, unknown> | null;
} {
  const payload = toObject(ingestResponse.body);
  const rawStatus = toStringOrNull(payload?.run_status) ||
    (ingestResponse.ok ? "success" : "failed");
  const runStatus = rawStatus === "success" ? "succeeded" : rawStatus;

  let runMessage = toStringOrNull(payload?.run_message);
  if (!runMessage) {
    if (ingestResponse.ok) {
      runMessage =
        "ingest_blondon_communities completed via google_cloud_run";
    } else {
      runMessage =
        `ingest_blondon_communities failed with status ${ingestResponse.status}`;
    }
  }

  return { runStatus, runMessage, payload };
}

const STORED_RESPONSE_PAYLOAD_KEYS = [
  "performance_diagnostics_v1",
  "partial",
  "stopped_reason",
  "reference_repair_attempts",
  "missing_refs_repaired",
  "isolated_station_count",
  "isolated_station_refs",
  "unresolved_timeseries_refs",
  "stations_selected",
  "stations_processed",
  "stations_updated",
  "observations_upserted",
  "observations_rows_input",
  "observations_rows_prepared",
  "observations_rows_deduped_prewrite",
  "observs_rows_prepared",
  "observs_rows_deduped_prewrite",
  "observs_written",
  "observs_receipts_upserted",
  "observs_enqueued",
  "series_polled",
  "species",
  "species_paused",
  "source_windows_requested",
] as const;

function compactRunResponsePayload(
  payload: Record<string, unknown> | null,
): Record<string, unknown> | null {
  if (!payload) {
    return null;
  }
  const compact: Record<string, unknown> = {};
  for (const key of STORED_RESPONSE_PAYLOAD_KEYS) {
    if (!Object.prototype.hasOwnProperty.call(payload, key)) {
      continue;
    }
    const value = payload[key];
    if (value !== undefined) {
      compact[key] = value;
    }
  }
  return Object.keys(compact).length ? compact : null;
}

async function resolveConnectorId(
  payload: Record<string, unknown> | null,
): Promise<number> {
  const payloadConnectorId = toIntegerOrNull(payload?.connector_id);
  if (payloadConnectorId !== null) {
    return payloadConnectorId;
  }

  const response = await postgrestRequest("GET", "connectors", {
    query: {
      connector_code: `eq.${CONNECTOR_CODE}`,
      select: "id",
      limit: "1",
    },
  });
  if (!response.ok) {
    throw new Error(
      `Failed to resolve connector id (${response.status}): ${response.text}`,
    );
  }
  const rows = Array.isArray(response.data) ? response.data : [];
  const id = toIntegerOrNull(toObject(rows[0])?.id);
  if (id === null) {
    throw new Error(`Connector not found: ${CONNECTOR_CODE}`);
  }
  return id;
}

async function loadConnector(): Promise<ConnectorConfig | null> {
  const response = await postgrestRequest("GET", "connectors", {
    query: {
      select:
        "id,connector_code,poll_enabled,poll_interval_minutes,poll_window_hours,poll_timeseries_batch_size,scheduler_backend,last_polled_at,last_run_start,last_run_end,last_run_status",
      connector_code: `eq.${CONNECTOR_CODE}`,
      limit: "1",
    },
  });
  if (!response.ok) {
    throw new Error(
      `Failed to load connector (${response.status}): ${response.text}`,
    );
  }
  const rows = Array.isArray(response.data) ? response.data : [];
  const row = toObject(rows[0]);
  return row as ConnectorConfig | null;
}

async function claimConnector(
  runStartedAtIso: string,
): Promise<DispatchClaimRow | null> {
  const response = await postgrestRequest(
    "POST",
    "rpc/uk_aq_rpc_dispatch_claim",
    {
      schema: "uk_aq_public",
      body: {
        p_connector_code: CONNECTOR_CODE,
        p_run_started_at: runStartedAtIso,
        p_timeout_minutes: CLAIM_TIMEOUT_MINUTES,
      },
    },
  );
  if (!response.ok) {
    throw new Error(
      `Dispatch claim failed (${response.status}): ${response.text}`,
    );
  }
  const rows = Array.isArray(response.data) ? response.data : [];
  const row = toObject(rows[0]);
  return row as DispatchClaimRow | null;
}

async function updateConnectorRun(
  connectorId: number,
  runStartedAtIso: string,
  runEndedAtIso: string,
  runStatus: string,
  runMessage: string,
): Promise<void> {
  const body: Record<string, unknown> = {
    last_run_start: runStartedAtIso,
    last_run_end: runEndedAtIso,
    last_run_status: runStatus,
    last_run_message: runMessage,
  };
  if (runStatus === "succeeded" || runStatus === "success") {
    body.last_polled_at = runStartedAtIso;
  }
  const response = await postgrestRequest("PATCH", "connectors", {
    query: { id: `eq.${connectorId}` },
    body,
    prefer: "return=minimal",
  });
  if (!response.ok) {
    throw new Error(
      `Failed to update connector run (${response.status}): ${response.text}`,
    );
  }
}

async function insertRunRow(
  connectorId: number,
  runStartedAtIso: string,
  runEndedAtIso: string,
  runStatus: string,
  runMessage: string,
  ingestResponse: IngestResponse,
  payload: Record<string, unknown> | null,
): Promise<void> {
  const row = {
    connector_id: connectorId,
    connector_code: CONNECTOR_CODE,
    run_started_at: runStartedAtIso,
    run_ended_at: runEndedAtIso,
    run_status: runStatus,
    run_message: runMessage,
    last_observed_at: toStringOrNull(payload?.last_observed_at) ||
      toStringOrNull(payload?.last_observed),
    stations_updated: toIntegerOrNull(payload?.stations_updated) ??
      toIntegerOrNull(payload?.stations) ??
      toIntegerOrNull(payload?.stations_processed),
    observations_upserted: toIntegerOrNull(payload?.observations_upserted) ??
      toIntegerOrNull(payload?.observations),
    timeseries_updated: toIntegerOrNull(payload?.timeseries_updated) ??
      toIntegerOrNull(payload?.timeseries),
    series_polled: toIntegerOrNull(payload?.series_polled) ??
      toIntegerOrNull(payload?.timeseries) ??
      toIntegerOrNull(payload?.timeseries_updated),
    response_payload: compactRunResponsePayload(payload),
    response_status: ingestResponse.status,
  };

  const response = await postgrestRequest("POST", "uk_aq_ingest_runs", {
    body: row,
    prefer: "return=minimal",
  });
  if (!response.ok) {
    throw new Error(
      `Failed to insert uk_aq_ingest_runs row (${response.status}): ${response.text}`,
    );
  }
}

async function insertErrorLog(
  connectorId: number,
  ingestResponse: IngestResponse,
): Promise<{ errorId: string; createdAtIso: string; row: Record<string, unknown> }> {
  const errorId = crypto.randomUUID();
  const createdAtIso = new Date().toISOString();
  const entry = {
    id: errorId,
    created_at: createdAtIso,
    source: "cloud_run",
    severity: "error",
    message: "ingest_blondon_communities dispatch failed",
    stack: null,
    context: {
      connector_code: CONNECTOR_CODE,
      response_status: ingestResponse.status,
    },
    connector_id: connectorId,
    station_id: null,
    timeseries_id: null,
    dropbox_path: null,
  };

  const response = await postgrestRequest("POST", "error_logs", {
    schema: UK_AQ_RAW_SCHEMA,
    body: entry,
    prefer: "return=minimal",
  });
  if (!response.ok) {
    throw new Error(
      `Failed to insert error_logs row (${response.status}): ${response.text}`,
    );
  }
  return { errorId, createdAtIso, row: entry };
}

async function patchErrorLogDropboxPath(
  errorId: string,
  dropboxPath: string,
): Promise<void> {
  const response = await postgrestRequest("PATCH", "error_logs", {
    schema: UK_AQ_RAW_SCHEMA,
    query: { id: `eq.${errorId}` },
    body: { dropbox_path: dropboxPath },
    prefer: "return=minimal",
  });
  if (!response.ok) {
    throw new Error(
      `Failed to patch error_logs.dropbox_path (${response.status}): ${response.text}`,
    );
  }
}

async function uploadErrorLogRowToDropbox(
  errorId: string,
  createdAtIso: string,
  row: Record<string, unknown>,
): Promise<string | null> {
  const dropboxPath = await uploadErrorLogJsonToDropbox({
    appKey: DROPBOX_APP_KEY,
    appSecret: DROPBOX_APP_SECRET,
    refreshToken: DROPBOX_REFRESH_TOKEN,
    allowedSupabaseUrl: DROPBOX_ERROR_ALLOWED_SUPABASE_URL,
    supabaseUrl: SUPABASE_URL,
    dropboxRoot: UK_AQ_DROPBOX_ROOT,
    errorFolder: DROPBOX_ERROR_FOLDER,
    errorId,
    createdAtIso,
    connectorCode: CONNECTOR_CODE,
    payload: {
      ...row,
      connector_code: CONNECTOR_CODE,
    },
  });
  if (!dropboxPath) {
    return null;
  }
  await patchErrorLogDropboxPath(errorId, dropboxPath);
  return dropboxPath;
}

async function waitForServer(url: string, maxWaitMs = 30_000): Promise<void> {
  const startedAt = Date.now();
  while (Date.now() - startedAt < maxWaitMs) {
    try {
      const response = await fetch(url, { method: "GET" });
      // BL handler returns 405 for GET, which is enough to confirm ready.
      if (response.status > 0) {
        return;
      }
    } catch {
      // wait and retry
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error("Timed out waiting for local BL server startup.");
}

function logSummary(message: string, details: Record<string, unknown>): void {
  console.log(
    JSON.stringify({
      ts: new Date().toISOString(),
      connector_code: CONNECTOR_CODE,
      run_evidence_id: Deno.args[0] || null,
      controller_invocation: Deno.args[1] === "true",
      trigger_mode: Deno.env.get("BLONDON_COMMUNITIES_TRIGGER_MODE") || null,
      message,
      ...details,
    }),
  );
}

function validationTiming(raw: unknown): Record<string, number | string> | null {
  const value = toObject(raw);
  if (!value) return null;
  const result: Record<string, number | string> = {};
  for (const key of [
    "calls", "total_ms", "failed", "queue_ms", "execution_ms",
    "guard_failures", "server_cancellations", "client_timeouts",
    "total_with_backoff_ms",
  ]) {
    const number = value[key];
    if (typeof number === "number" && Number.isFinite(number) && number >= 0) {
      result[key] = number;
    }
  }
  if (["postgres.js", "node-postgres", "mixed"].includes(String(value.driver_mode))) {
    result.driver_mode = String(value.driver_mode);
  }
  return result;
}

function validationDiagnostics(raw: unknown): Record<string, unknown> | null {
  const value = toObject(raw);
  if (!value) return null;
  const database = toObject(value.database);
  return {
    source_api: validationTiming(value.source_api),
    database: {
      transaction_mode: typeof database?.transaction_mode === "string"
        ? database.transaction_mode
        : null,
      session_verifications: validationTiming(database?.session_verifications),
      ...Object.fromEntries(
        ["timeseries_references", "observations", "species_checkpoints", "station_checkpoints", "latest_values"]
          .map((key) => [key, validationTiming(database?.[key])]),
      ),
    },
  };
}

async function runIngestOnce(
  payload: Record<string, unknown>,
): Promise<IngestResponse> {
  const headers: HeadersInit = {
    "content-type": "application/json",
  };
  if (CRON_SECRET) {
    headers["x-cron-secret"] = CRON_SECRET;
  }
  const response = await fetch(`http://127.0.0.1:${PORT}/`, {
    method: "POST",
    headers,
    body: JSON.stringify(payload),
  });
  const raw = await response.text();
  let body: unknown = raw;
  if (raw) {
    try {
      body = JSON.parse(raw);
    } catch {
      body = raw;
    }
  }
  return {
    ok: response.ok,
    status: response.status,
    body,
    raw,
  };
}

async function main(): Promise<void> {
  const now = new Date();
  const runStartedAtIso = now.toISOString();
  const connector = await loadConnector();
  const due = evaluateDue(connector, now);
  if (!due.due) {
    logSummary("skipped", {
      reason: due.reason,
      interval_minutes: due.intervalMinutes,
      poll_enabled: connector?.poll_enabled,
      scheduler_backend: toStringOrNull(connector?.scheduler_backend) ||
        SCHEDULER_BACKEND_SUPABASE_FUNCTION,
    });
    return;
  }

  const claim = await claimConnector(runStartedAtIso);
  if (!claim || claim.claimed !== true) {
    logSummary("skipped", {
      reason: "claim_not_acquired",
      claim,
    });
    return;
  }

  const claimedConnectorId = toIntegerOrNull(claim.connector_id);
  let connectorId: number | null = claimedConnectorId ??
    toIntegerOrNull(connector?.id);
  const payloadPlan = await buildIngestPayload(connector);

  if (!payloadPlan.stationRefs.length) {
    const runEndedAtIso = new Date().toISOString();
    const runStatus = "skipped";
    const runMessage = "no_station_refs";
    const ingestResponse: IngestResponse = {
      ok: true,
      status: 204,
      body: {
        run_status: runStatus,
        run_message: runMessage,
        connector_code: CONNECTOR_CODE,
      },
      raw: "",
    };
    if (connectorId === null) {
      connectorId = await resolveConnectorId(null);
    }
    await updateConnectorRun(
      connectorId,
      runStartedAtIso,
      runEndedAtIso,
      runStatus,
      runMessage,
    );
    await insertRunRow(
      connectorId,
      runStartedAtIso,
      runEndedAtIso,
      runStatus,
      runMessage,
      ingestResponse,
      toObject(ingestResponse.body),
    );
    logSummary("skipped", {
      reason: runMessage,
      connector_id: connectorId,
      batch_limit: payloadPlan.batchLimit,
      window_hours: payloadPlan.windowHours,
    });
    return;
  }

  logSummary("dispatching", {
    connector_id: connectorId,
    batch_limit: payloadPlan.batchLimit,
    window_hours: payloadPlan.windowHours,
    station_refs_count: payloadPlan.stationRefs.length,
  });

  if (connectorId === null) connectorId = await resolveConnectorId(null);
  const observsMode = (Deno.env.get("OBSERVS_WRITE_MODE") || "").trim().toLowerCase();
  const pubsubMode = observsMode === "pubsub_only";
  const childEnv: Record<string, string> = {};
  const candidateKeys = [
    "SUPABASE_URL", "SB_SECRET_KEY", "UK_AQ_CORE_SCHEMA", "UK_AQ_RAW_SCHEMA",
    "BLONDON_COMMUNITIES_API_KEY", "BLONDON_COMMUNITIES_BASE_URL",
    "BLONDON_COMMUNITIES_CONNECTOR_CODE", "BLONDON_COMMUNITIES_SERVICE_REF",
    "BLONDON_COMMUNITIES_SERVICE_LABEL", "BLONDON_COMMUNITIES_USER_AGENT",
    "BLONDON_COMMUNITIES_MAX_RUNTIME_SECONDS", "BLONDON_COMMUNITIES_WRITE_PROFILE",
    "BLONDON_COMMUNITIES_TIMESERIES_READ_TRANSPORT",
    "BLONDON_COMMUNITIES_DB_TRANSACTION_MODE",
    "BLONDON_COMMUNITIES_DB_EXPECTED_ROLE",
    "BLONDON_COMMUNITIES_RAW_DROPBOX_ALLOWED_SUPABASE_URL",
    "BLONDON_COMMUNITIES_ERROR_DROPBOX_ALLOWED_SUPABASE_URL",
    "UK_AIR_RAW_DROPBOX_ALLOWED_SUPABASE_URL", "UK_AIR_ERROR_DROPBOX_ALLOWED_SUPABASE_URL",
    "UK_AIR_ERROR_DROPBOX_FOLDER", "BLONDON_COMMUNITIES_ERROR_DROPBOX_FOLDER",
    "UK_AQ_DROPBOX_ROOT", "DROPBOX_APP_KEY", "DROPBOX_APP_SECRET", "DROPBOX_REFRESH_TOKEN",
    "UK_AQ_GCP_CLOUD_RUN_DATABASE_URL", "UK_AQ_BLONDON_COMMUNITIES_DATABASE_URL",
    "UK_AQ_INGESTDB_CA_BASE64",
    "INGESTDB_RETENTION_DAYS",
    "OBSERVS_WRITE_MODE", "GCP_PROJECT_ID", "GOOGLE_CLOUD_PROJECT",
    "GCP_OBSERVS_PUBSUB_TOPIC", "UK_AQ_ENV_NAME",
    "OBSERVS_PUBSUB_PUBLISH_BATCH_SIZE", "OBS_AQIDB_SUPABASE_URL",
    "OBS_AQIDB_SECRET_KEY", "OBS_AQIDB_RPC_SCHEMA", "UK_AQ_PUBLIC_SCHEMA",
    "OBSERVS_UPSERT_RPC", "OBSERVS_UPSERT_CHUNK_SIZE", "OBSERVS_UPSERT_RPC_RETRIES",
    "OBSERVS_UPSERT_RETRY_BASE_MS", "OBSERVS_UPSERT_TIMEOUT_SPLIT_MIN_ROWS",
    "OBSERVS_UPSERT_TIMEOUT_SPLIT_MAX_DEPTH", "OBSERVS_BUFFER_FLUSH_ROWS",
    "OBSERVS_OUTBOX_FLUSH_LIMIT", "UK_AQ_SERVICE_EGRESS_METRICS_ENABLED",
    "UK_AQ_SERVICE_EGRESS_METRICS_SUPABASE_URL",
    "UK_AQ_SERVICE_EGRESS_METRICS_SB_SECRET_KEY",
    "UK_AQ_SERVICE_EGRESS_METRICS_SCHEMA", "UK_AQ_SERVICE_EGRESS_METRICS_RPC",
    "UK_AQ_EGRESS_LOG_SAMPLE_RATE", "UK_AQ_EGRESS_METRICS_DB_ENABLED",
    "UK_AQ_EGRESS_METRICS_CLEANUP_SAMPLE_RATE", "UK_AQ_EGRESS_METRICS_CLEANUP_MIN_INTERVAL_MS",
    "UK_AQ_EGRESS_METRICS_AGG_RETENTION_DAYS", "UK_AQ_EGRESS_METRICS_RAW_RETENTION_DAYS",
    "UK_AQ_POSTGREST_EGRESS_CAPTURE_ENABLED", "UK_AQ_POSTGREST_EGRESS_CAPTURE_SAMPLE_RATE",
    "UK_AQ_POSTGREST_EGRESS_CAPTURE_URLS",
  ] as const;
  for (const key of candidateKeys) {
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
  if (
    writeProfile !== "postgrest" && writeProfile !== "observations" &&
    writeProfile !== "observations_checkpoints" && writeProfile !== "all_database"
  ) {
    throw new Error(
      "BLONDON_COMMUNITIES_WRITE_PROFILE must be explicitly set to a supported profile.",
    );
  }
  const readTransport = childEnv.BLONDON_COMMUNITIES_TIMESERIES_READ_TRANSPORT ??
    "postgrest";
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
  if (observsMode !== "direct") {
    delete childEnv.OBS_AQIDB_SECRET_KEY;
  }
  if (!["1", "true", "yes", "y", "on"].includes(
    (childEnv.UK_AQ_SERVICE_EGRESS_METRICS_ENABLED || "").trim().toLowerCase(),
  )) {
    delete childEnv.UK_AQ_SERVICE_EGRESS_METRICS_SB_SECRET_KEY;
  }
  childEnv.SB_UK_AQ_CRON_SECRET = CRON_SECRET;
  childEnv.DENO_DIR = "/deno-dir";
  childEnv.BLONDON_COMMUNITIES_DROPBOX_UPLOAD_SOURCE = "cloud_run";
  childEnv.BLONDON_COMMUNITIES_LOCAL_PORT = String(PORT);
  const destinations = [
    configuredDestination("SUPABASE_URL"),
    configuredDestination("BLONDON_COMMUNITIES_BASE_URL"),
    "127.0.0.1:" + PORT,
    "api.dropbox.com:443",
    "content.dropboxapi.com:443",
  ];
  if (childEnv[databaseUrlKey]) {
    destinations.push(
      configuredDestination(databaseUrlKey, "postgres:", selectedDatabaseUrl),
    );
  }
  if (observsMode === "direct") {
    destinations.push(configuredDestination("OBS_AQIDB_SUPABASE_URL"));
  }
  if (["1", "true", "yes", "y", "on"].includes(
    (childEnv.UK_AQ_SERVICE_EGRESS_METRICS_ENABLED || "").trim().toLowerCase(),
  )) {
    destinations.push(configuredDestination("UK_AQ_SERVICE_EGRESS_METRICS_SUPABASE_URL"));
  }
  const broker = pubsubMode ? startObservsPublishBroker(connectorId) : null;
  if (broker) {
    childEnv.UK_AQ_OBSERVS_PUBLISH_BROKER_URL = broker.url;
    childEnv.UK_AQ_OBSERVS_PUBLISH_BROKER_SECRET = broker.secret;
    destinations.push(new URL(broker.url).host);
  }

  // Optional reads need permission even when the value is absent. The child
  // still receives only the values selected above in a cleared environment.
  const envPermissions = new Set([...candidateKeys, ...Object.keys(childEnv)]);
  const postgresJsDatabaseRequired = Boolean(childEnv[databaseUrlKey]) &&
    (transactionMode === "legacy" || readTransport === "database");
  if (postgresJsDatabaseRequired) {
    // postgres 3.4.7 reads unset libpq defaults on its legacy write path and
    // the explicitly selected Postgres.js reference-read path.
    for (const key of [
      "PGMAX_PIPELINE", "PGBACKOFF", "PGKEEP_ALIVE", "PGDEBUG", "PGPUBLICATIONS",
      "PGTARGET_SESSION_ATTRS", "PGAPPNAME", "PGTARGETSESSIONATTRS",
      "PGDATABASE", "PGPASSWORD", "PGUSERNAME", "PGUSER", "USERNAME", "USER", "LOGNAME",
    ]) {
      envPermissions.add(key);
    }
  }
  if (transactionMode === "optimised") {
    // pg@8.23.1 reads these optional defaults at import or connection setup,
    // even when the adapter supplies its endpoint, password, TLS mode and
    // application name directly.
    // Permit those exact reads in the restricted child while keeping the names
    // absent from its cleared environment so parent libpq values never pass on.
    for (const key of [
      "NODE_PG_FORCE_NATIVE",
      "USER",
      "PGBINARY",
      "PGOPTIONS",
      "PGSSLNEGOTIATION",
      "PGCLIENT_ENCODING",
      "PGREPLICATION",
    ]) {
      delete childEnv[key];
      envPermissions.add(key);
    }
  }

  let server: Deno.ChildProcess;
  const ingestArgs = [
    "run",
    "--cached-only",
    "--no-config",
    "--lock=/app/deno.lock",
    "--no-prompt",
    // The protected build checks the graph and seeds these HTTPS modules.
    "--allow-import=deno.land:443,esm.sh:443",
    "--deny-run",
    "--deny-ffi",
    "--allow-env=" + [...envPermissions].join(","),
    "--allow-net=" + [...new Set(destinations)].join(","),
    "--deny-net=metadata.google.internal:80,169.254.169.254:80",
  ];
  ingestArgs.push(BLONDON_COMMUNITIES_INGEST_SCRIPT_PATH);

  try {
    server = new Deno.Command(Deno.execPath(), {
      args: ingestArgs,
      env: childEnv,
      clearEnv: true,
      stdout: "null",
      stderr: "null",
    }).spawn();
  } catch (error) {
    if (broker) await broker.close();
    throw error;
  }
  let ingestResponse: IngestResponse | null = null;

  try {
    try {
      await waitForServer(`http://127.0.0.1:${PORT}/`);
      ingestResponse = await runIngestOnce(payloadPlan.payload);
    } catch (error) {
      const errorMessage = shortError(error);
      const runEndedAtIso = new Date().toISOString();
      if (connectorId === null) {
        connectorId = await resolveConnectorId(null);
      }
      await updateConnectorRun(
        connectorId,
        runStartedAtIso,
        runEndedAtIso,
        "failed",
        errorMessage,
      );
      try {
        const inserted = await insertErrorLog(connectorId, {
          ok: false,
          status: 500,
          body: {
            error: "cloud_run_wrapper_failed",
            message: errorMessage,
          },
          raw: errorMessage,
        });
        await uploadErrorLogRowToDropbox(
          inserted.errorId,
          inserted.createdAtIso,
          inserted.row,
        );
      } catch (loggingError) {
        logSummary("dropbox_error_upload_warning", {
          error: shortError(loggingError),
        });
      }
      throw error;
    }

    const { runStatus, runMessage, payload } = deriveRunSummary(ingestResponse);
    const runEndedAtIso = new Date().toISOString();
    if (connectorId === null) {
      connectorId = await resolveConnectorId(payload);
    }

    await updateConnectorRun(
      connectorId,
      runStartedAtIso,
      runEndedAtIso,
      runStatus,
      runMessage,
    );

    await insertRunRow(
      connectorId,
      runStartedAtIso,
      runEndedAtIso,
      runStatus,
      runMessage,
      ingestResponse,
      payload,
    );

    if (!ingestResponse.ok || runStatus === "failed" || runStatus === "error") {
      const inserted = await insertErrorLog(connectorId, ingestResponse);
      try {
        await uploadErrorLogRowToDropbox(
          inserted.errorId,
          inserted.createdAtIso,
          inserted.row,
        );
      } catch (error) {
        logSummary("dropbox_error_upload_warning", {
          error: shortError(error),
        });
      }
      throw new Error(
        `ingest_blondon_communities failed (HTTP ${ingestResponse.status}).`,
      );
    }

    logSummary("success", {
      run_status: runStatus,
      response_status: ingestResponse.status,
      connector_id: connectorId,
      wall_ms: Date.parse(runEndedAtIso) - now.getTime(),
      run_started_at: runStartedAtIso,
      run_ended_at: runEndedAtIso,
      run_row_persisted: true,
      partial: typeof payload?.partial === "boolean" ? payload.partial : null,
      stations_selected: toIntegerOrNull(payload?.stations_selected),
      performance_diagnostics_v1: validationDiagnostics(payload?.performance_diagnostics_v1),
      observations_upserted: toIntegerOrNull(payload?.observations_upserted),
      observations_rows_input: toIntegerOrNull(payload?.observations_rows_input),
      observations_rows_prepared: toIntegerOrNull(
        payload?.observations_rows_prepared,
      ),
      observations_rows_deduped_prewrite: toIntegerOrNull(
        payload?.observations_rows_deduped_prewrite,
      ),
      observs_rows_prepared: toIntegerOrNull(payload?.observs_rows_prepared),
      observs_rows_deduped_prewrite: toIntegerOrNull(
        payload?.observs_rows_deduped_prewrite,
      ),
      series_polled: toIntegerOrNull(payload?.series_polled),
      stations_processed: toIntegerOrNull(payload?.stations_processed),
    });
  } finally {
    try {
      server.kill("SIGTERM");
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      logSummary("server_kill_failed", { error: message });
    }
    let shutdownTimer: number | undefined;
    try {
      await Promise.race([
        server.status,
        new Promise<void>((resolve) => {
          shutdownTimer = setTimeout(resolve, 5000);
        }),
      ]);
    } catch {
      // Ignore shutdown race.
    } finally {
      // A pending grace timer can keep the job alive after the child exits.
      if (shutdownTimer !== undefined) clearTimeout(shutdownTimer);
    }
    if (broker) {
      try {
        await broker.close();
      } catch (error) {
        logSummary("broker_close_failed", { error: shortError(error) });
      }
    }
  }

  if (!ingestResponse) {
    throw new Error("No BL ingest response received.");
  }
}

let exitCode = 0;
try {
  await main();
} catch (error) {
  const message = error instanceof Error ? error.message : String(error);
  logSummary("failure", { error: message });
  exitCode = 1;
} finally {
  await flushServiceEgressMetrics();
}
if (exitCode !== 0) Deno.exit(exitCode);
