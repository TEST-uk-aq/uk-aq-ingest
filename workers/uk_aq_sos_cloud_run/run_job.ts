import { readSosRecoveryConfig, recoverSosRecentGaps } from "./recovery.ts";
import {
  buildCompactObservationRpcArgsV2,
  serializedJsonUtf8Bytes,
  writeIngestDbObservations,
} from "../../supabase/functions/_shared/ingestdb_observation_writer.mjs";
import {
  type MainRpcCaller,
  type ObservsObservationRow,
  writeObservsWithOutbox,
} from "../../supabase/functions/_shared/observs_client.ts";
import "../../supabase/functions/_shared/fetch_egress_patch.ts";
import {
  configureServiceEgressMetrics,
  flushServiceEgressMetrics,
  recordServiceEgressPostgrestResponse,
  serviceEgressBypassHeaders,
  serviceEgressMetricsEnabled,
  utf8ByteLength,
} from "../../supabase/functions/_shared/service_egress_metrics.ts";

configureServiceEgressMetrics("ingest.sos");
import {
  normalizeDropboxPath,
  uploadErrorLogJsonToDropbox,
} from "../shared/dropbox_error_log.ts";
import {
  buildSosCloudRunChildResult,
  buildSosCloudRunSkippedResult,
  describeSosDependencyFailure,
  isCompletedSosChildResponse,
  isRecognizedSosDependencyFailure,
  type SosCloudRunChildResult,
} from "./result_contract.ts";
import { boundMessage } from "../../supabase/functions/ingest_sos/failure.ts";
import { UK_AIR_HTML_BRIDGE_POLLUTANT_CODES } from "../../supabase/functions/ingest_sos/uk_aq_html_parser.ts";
import {
  normalizeSosPolicySelectedWork,
  type SosSelectedStationRow,
  type SosSelectedTimeseriesDispatchRow,
} from "../../supabase/functions/ingest_sos/selected_work.ts";
import {
  matchSosRequestedPhenomena,
  parseSosPolicy,
  parseSosPollutantScope,
  parseSosScopeIds,
  SOS_LOCAL_RUN_POLICY,
  SOS_PHENOMENON_FILTER_PROJECTION,
  SOS_POLICY_RECOVERY_RPC,
  SOS_POLICY_RPC,
  type SosPolicyScope,
  type SosPolicySnapshot,
} from "../../supabase/functions/ingest_sos/poll_policy.ts";
import {
  type PostgrestResponse,
  requestWithTransientJwtFutureRetry,
} from "./postgrest_auth_retry.ts";

let recoverySosBaseUrl = Deno.env.get("SOS_BASE_URL") ?? Deno.env.get("UK_AIR_BASE_URL") ?? "";
const RECOVERY_CONFIG = readSosRecoveryConfig();
const MAX_RUNTIME_SECONDS = parsePositiveInt(Deno.env.get("SOS_MAX_RUNTIME_SECONDS"), 600);
if (MAX_RUNTIME_SECONDS < 30) {
  throw new Error("SOS_MAX_RUNTIME_SECONDS must leave at least 30 seconds for primary acquisition.");
}

const CONNECTOR_CODE =
  (Deno.env.get("SOS_CONNECTOR_CODE") || "sos").trim();
const SCHEDULER_BACKEND_SUPABASE_FUNCTION = "supabase_function";
const SCHEDULER_BACKEND_GOOGLE_CLOUD_RUN = "google_cloud_run";

const DEFAULT_INTERVAL_MINUTES = parsePositiveInt(
  Deno.env.get("SOS_DEFAULT_INTERVAL_MINUTES"),
  60,
);
const IN_FLIGHT_TIMEOUT_MINUTES = parsePositiveInt(
  Deno.env.get("SOS_IN_FLIGHT_TIMEOUT_MINUTES"),
  30,
);
const CLAIM_TIMEOUT_MINUTES = parsePositiveInt(
  Deno.env.get("SOS_CLAIM_TIMEOUT_MINUTES"),
  30,
);
const DEFAULT_WINDOW_HOURS = parsePositiveInt(
  Deno.env.get("SOS_DEFAULT_WINDOW_HOURS"),
  6,
);
const DEFAULT_TIMESERIES_LIMIT = parsePositiveInt(
  Deno.env.get("SOS_DEFAULT_TIMESERIES_LIMIT"),
  100,
);
const DEFAULT_STATION_BATCH_LIMIT = parsePositiveInt(
  Deno.env.get("SOS_STATION_BATCH_LIMIT"),
  1000,
);
const DEFAULT_STALE_LIMIT = parsePositiveInt(
  Deno.env.get("SOS_STALE_LIMIT"),
  4,
);
const PORT = parsePositiveInt(
  Deno.env.get("SOS_LOCAL_PORT") || Deno.env.get("PORT"),
  8000,
);
const REQUEST_PAYLOAD_RAW = (Deno.env.get("SOS_REQUEST_PAYLOAD") ||
  "{}").trim();
const REQUEST_PAYLOAD_OVERRIDES = parseRequestPayload(REQUEST_PAYLOAD_RAW);
// The private child requires authentication even without a deployed Edge secret.
const CRON_SECRET = (Deno.env.get("SB_UK_AQ_CRON_SECRET") || "").trim() ||
  crypto.randomUUID() + crypto.randomUUID();
const SOS_INGEST_SCRIPT_PATH =
  (Deno.env.get("SOS_INGEST_SCRIPT_PATH") ||
    "/app/runtime/ingest_sos/index.ts").trim();

const SUPABASE_URL = requiredEnv("SUPABASE_URL");
const SUPABASE_PRIVILEGED_KEY = requiredEnvAny(["SB_SECRET_KEY"]);
const UK_AQ_CORE_SCHEMA = (Deno.env.get("UK_AQ_CORE_SCHEMA") || "uk_aq_core")
  .trim();
const UK_AQ_RAW_SCHEMA = (Deno.env.get("UK_AQ_RAW_SCHEMA") || "uk_aq_raw")
  .trim();
const UK_AQ_PUBLIC_SCHEMA = "uk_aq_public";
const REST_BASE_URL = `${SUPABASE_URL.replace(/\/$/, "")}/rest/v1`;
const UK_AQ_DROPBOX_ROOT = normalizeDropboxPath(
  Deno.env.get("UK_AQ_DROPBOX_ROOT") ?? "",
);
const DROPBOX_APP_KEY = (Deno.env.get("DROPBOX_APP_KEY") || "").trim();
const DROPBOX_APP_SECRET = (Deno.env.get("DROPBOX_APP_SECRET") || "").trim();
const DROPBOX_REFRESH_TOKEN = (Deno.env.get("DROPBOX_REFRESH_TOKEN") || "")
  .trim();
const DROPBOX_ERROR_ALLOWED_SUPABASE_URL = (
  Deno.env.get("SOS_ERROR_DROPBOX_ALLOWED_SUPABASE_URL") ??
  Deno.env.get("UK_AIR_ERROR_DROPBOX_ALLOWED_SUPABASE_URL") ??
  Deno.env.get("SOS_RAW_DROPBOX_ALLOWED_SUPABASE_URL") ??
  Deno.env.get("UK_AIR_RAW_DROPBOX_ALLOWED_SUPABASE_URL") ??
  ""
).trim();
const DROPBOX_ERROR_FOLDER = (
  Deno.env.get("SOS_ERROR_DROPBOX_FOLDER") ??
  Deno.env.get("UK_AIR_ERROR_DROPBOX_FOLDER") ??
  "/error_log"
).trim();

const CHECKPOINT_WARMUP_SECONDS = 5 * 60;
const CHECKPOINT_BASE_PERIOD_SECONDS = 60 * 60;
const CHECKPOINT_LAG_SAMPLE_MAX = 50;
const SOS_RUN_RESULT_PATH = (Deno.env.get("SOS_RUN_RESULT_PATH") ?? "").trim();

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
  service_url: unknown;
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

type StationRow = SosSelectedStationRow;
type SelectedTimeseriesRow = SosSelectedTimeseriesDispatchRow;

type StationCheckpointRow = {
  station_id: number;
  next_due_at: string | null;
  last_observed_at: string | null;
  ingest_lag_samples: number[];
};

function requiredEnv(name: string): string {
  const value = (Deno.env.get(name) || "").trim();
  if (!value) {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return value;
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

function parseRequestPayload(raw: string): Record<string, unknown> {
  if (!raw) {
    return {};
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (_error) {
    throw new Error("SOS_REQUEST_PAYLOAD must be valid JSON.");
  }
  const payload = toObject(parsed);
  if (!payload) {
    throw new Error("SOS_REQUEST_PAYLOAD must be a JSON object.");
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
  if (value === null || value === undefined || value === "") return null;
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

function quotePostgrestValue(value: string): string {
  const escaped = value
    .replace(/\\/g, "\\\\")
    .replace(/"/g, '\\"')
    .replace(/,/g, "\\,")
    .replace(/\(/g, "\\(")
    .replace(/\)/g, "\\)")
    .replace(/\r/g, "\\r")
    .replace(/\n/g, "\\n");
  return `"${escaped}"`;
}

function postgrestIn(values: Array<string | number>): string {
  return `in.(${values.map((value) => quotePostgrestValue(String(value))).join(",")})`;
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

function getTimeseriesLimit(connector: ConnectorConfig | null): number {
  const value = toPositiveIntegerOrNull(connector?.poll_timeseries_batch_size);
  if (value !== null) {
    return value;
  }
  return DEFAULT_TIMESERIES_LIMIT;
}

function getStationBatchLimit(): number {
  return DEFAULT_STATION_BATCH_LIMIT;
}

function postgrestHeaders(
  schema: string,
  write = false,
): Record<string, string> {
  const headers: Record<string, string> = {
    apikey: SUPABASE_PRIVILEGED_KEY,
    Accept: "application/json",
    "Accept-Profile": schema,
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
    deadlineMs?: number;
    transientJwtFutureRetry?: {
      operation: string;
    };
  } = {},
): Promise<PostgrestResponse> {
  const schema = options.schema || UK_AQ_CORE_SCHEMA;
  const write = method !== "GET";
  const headers = postgrestHeaders(schema, write);
  Object.assign(headers, serviceEgressBypassHeaders());
  if (options.prefer) {
    headers.Prefer = options.prefer;
  }
  const url = withQuery(path, options.query);
  const body = options.body === undefined
    ? undefined
    : JSON.stringify(options.body);
  const request = async (): Promise<PostgrestResponse> => {
    if (options.deadlineMs !== undefined && options.deadlineMs <= Date.now()) {
      throw new Error("SOS recovery database budget exhausted.");
    }
    const startedAt = Date.now();
    const response = await fetch(url, {
      method,
      headers,
      body,
      ...(options.deadlineMs === undefined ? {} : {
        signal: AbortSignal.timeout(Math.max(1, Math.min(15_000, options.deadlineMs - Date.now()))),
      }),
    });
    const text = await response.text();
    if (serviceEgressMetricsEnabled()) recordServiceEgressPostgrestResponse({
      durationMs: Date.now() - startedAt,
      httpStatus: response.status,
      method,
      routePath: path,
      sourceUrl: SUPABASE_URL,
      responseBytes: utf8ByteLength(text),
      measurementMethod: "body_utf8",
      queryName: path === "rpc/uk_aq_rpc_sos_selected_work_v2"
        ? "load_selected_work"
        : options.deadlineMs !== undefined
        ? "recovery_request"
        : path === "sos_station_checkpoints" && method === "GET"
        ? "load_station_checkpoints"
        : path === "sos_timeseries_checkpoints" && method === "GET"
        ? "load_timeseries_checkpoints"
        : path === "timeseries" && method === "GET" && options.query?.station_id
        ? "load_station_latest_observed"
        : path === "timeseries" && method === "GET" && options.query?.last_value_at
        ? "load_max_last_value_at"
        : undefined,
    });
    let data: unknown = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = text;
      }
    }
    return { ok: response.ok, status: response.status, text, data };
  };

  if (!options.transientJwtFutureRetry) {
    return await request();
  }
  return await requestWithTransientJwtFutureRetry(request, {
    operation: options.transientJwtFutureRetry.operation,
    target: `${method} ${path}`,
    logRetry: (details) =>
      logSummary("postgrest_transient_jwt_future_retry", details),
  });
}

async function loadRunPolicy(connectorId: number): Promise<{
  policy: SosPolicySnapshot;
  scope: SosPolicyScope;
}> {
  const response = await postgrestRequest("POST", `rpc/${SOS_POLICY_RPC}`, {
    body: {},
    schema: UK_AQ_PUBLIC_SCHEMA,
  });
  if (!response.ok) throw new Error(`SOS policy snapshot read failed (${response.status}).`);
  const policy = parseSosPolicy(response.data);
  const p_timeseries_ids = parseSosScopeIds(REQUEST_PAYLOAD_OVERRIDES.timeseries_ids);
  const filters = parseSosPollutantScope(REQUEST_PAYLOAD_OVERRIDES.pollutants);
  let p_phenomenon_ids: number[] | null = null;
  if (filters !== null) {
    if (!filters.length) {
      p_phenomenon_ids = [];
    } else {
      const phenomena = await postgrestRequest("GET", "phenomena", {
        query: {
          connector_id: `eq.${connectorId}`,
          select: SOS_PHENOMENON_FILTER_PROJECTION,
        },
      });
      if (!phenomena.ok) throw new Error("SOS request filter phenomenon read failed.");
      p_phenomenon_ids = matchSosRequestedPhenomena(phenomena.data, filters);
    }
  }
  return { policy, scope: { p_timeseries_ids, p_phenomenon_ids } };
}

async function loadSelectedWork(params: {
  batchLimit: number;
  staleLimit: number;
  timeseriesLimit: number;
  dayUtc: string;
  policy: SosPolicySnapshot;
  scope: SosPolicyScope;
}) {
  const response = await postgrestRequest(
    "POST",
    "rpc/uk_aq_rpc_sos_selected_work_v2",
    {
      body: {
        p_batch_limit: Math.max(1, Math.trunc(params.batchLimit)),
        p_stale_limit: Math.max(0, Math.trunc(params.staleLimit)),
        p_timeseries_limit: Math.max(1, Math.trunc(params.timeseriesLimit)),
        p_day_utc: params.dayUtc,
        p_pollutant_codes: [...UK_AIR_HTML_BRIDGE_POLLUTANT_CODES],
        p_policy: params.policy,
        ...params.scope,
      },
      schema: UK_AQ_PUBLIC_SCHEMA,
      transientJwtFutureRetry: {
        operation: "load_sos_selected_work",
      },
    },
  );
  if (!response.ok) {
    throw new Error(
      `Failed to load SOS selected work (${response.status}): ${response.text}`,
    );
  }
  const work = normalizeSosPolicySelectedWork(response.data, params.policy);
  const ids = params.scope.p_timeseries_ids;
  const phenomena = params.scope.p_phenomenon_ids;
  if (
    work.stationRows.length > params.batchLimit ||
    work.selectedTimeseries.length > params.timeseriesLimit ||
    work.selectedTimeseries.some((row) =>
      (ids !== null && !ids.includes(row.id)) ||
      (phenomena !== null && !phenomena.includes(Number(row.phenomenon_id)))
    )
  ) throw new Error("SOS selected work exceeded the requested cap or scope.");
  return work;
}

async function loadSuccessfullyPolledTimeseriesIds(
  timeseriesIds: string[],
  runStartedAtIso: string,
): Promise<Set<number>> {
  const successfullyPolled = new Set<number>();
  if (!timeseriesIds.length) return successfullyPolled;

  const runStartedAtMs = Date.parse(runStartedAtIso);
  let offset = 0;
  const limit = 1000;
  while (true) {
    const response = await postgrestRequest(
      "GET",
      "sos_timeseries_checkpoints",
      {
        schema: UK_AQ_RAW_SCHEMA,
        query: {
          select: "timeseries_id,last_polled_at",
          timeseries_id: postgrestIn(timeseriesIds),
          last_polled_at: `gte.${runStartedAtIso}`,
          order: "timeseries_id.asc",
          limit: String(limit),
          offset: String(offset),
        },
      },
    );
    if (!response.ok) {
      throw new Error(
        `Failed to load SOS timeseries checkpoints (${response.status}): ${response.text}`,
      );
    }
    const rows = Array.isArray(response.data) ? response.data : [];
    for (const row of rows) {
      const record = toObject(row);
      const timeseriesId = toIntegerOrNull(record?.timeseries_id);
      const lastPolledAt = toStringOrNull(record?.last_polled_at);
      if (
        timeseriesId !== null && lastPolledAt &&
        Number.isFinite(runStartedAtMs) &&
        Date.parse(lastPolledAt) >= runStartedAtMs
      ) {
        successfullyPolled.add(timeseriesId);
      }
    }
    if (rows.length < limit) break;
    offset += limit;
  }
  return successfullyPolled;
}

async function fetchMaxTimeseriesLastValueAt(
  timeseriesIds: string[],
): Promise<string | null> {
  if (!timeseriesIds.length) {
    return null;
  }
  const response = await postgrestRequest("GET", "timeseries", {
    query: {
      select: "last_value_at",
      id: postgrestIn(timeseriesIds),
      last_value_at: "not.is.null",
      order: "last_value_at.desc",
      limit: "1",
    },
  });
  if (!response.ok) {
    throw new Error(
      `Failed to load max timeseries.last_value_at (${response.status}): ${response.text}`,
    );
  }
  const rows = Array.isArray(response.data) ? response.data : [];
  return toStringOrNull(toObject(rows[0])?.last_value_at);
}

async function loadSuccessfulTimeseriesLatestObservedByStation(
  connectorId: number,
  timeseriesRows: SelectedTimeseriesRow[],
): Promise<Map<number, string>> {
  const latestByStation = new Map<number, string>();
  if (!timeseriesRows.length) {
    return latestByStation;
  }

  const expectedStationByTimeseriesId = new Map(
    timeseriesRows.map((row) => [row.id, row.station_id]),
  );
  let offset = 0;
  const limit = 1000;
  while (true) {
    const response = await postgrestRequest("GET", "timeseries", {
      query: {
        select: "id,station_id,last_value_at",
        connector_id: `eq.${connectorId}`,
        id: postgrestIn(timeseriesRows.map((row) => row.id)),
        ended_at: "is.null",
        last_value_at: "not.is.null",
        order: "id.asc",
        limit: String(limit),
        offset: String(offset),
      },
    });
    if (!response.ok) {
      throw new Error(
        `Failed to load successful SOS timeseries latest observed (${response.status}): ${response.text}`,
      );
    }
    const rows = Array.isArray(response.data) ? response.data : [];
    for (const row of rows) {
      const obj = toObject(row);
      const timeseriesId = toIntegerOrNull(obj?.id);
      const stationId = toIntegerOrNull(obj?.station_id);
      const observedAt = toStringOrNull(obj?.last_value_at);
      if (
        timeseriesId === null || stationId === null || !observedAt ||
        expectedStationByTimeseriesId.get(timeseriesId) !== stationId
      ) {
        continue;
      }
      const current = latestByStation.get(stationId);
      if (!current || Date.parse(observedAt) > Date.parse(current)) {
        latestByStation.set(stationId, observedAt);
      }
    }
    if (rows.length < limit) {
      break;
    }
    offset += limit;
  }

  return latestByStation;
}

async function loadStationCheckpointRows(
  stationIds: number[],
): Promise<Map<number, StationCheckpointRow>> {
  const checkpoints = new Map<number, StationCheckpointRow>();
  if (!stationIds.length) {
    return checkpoints;
  }

  let offset = 0;
  const limit = 1000;
  while (true) {
    const response = await postgrestRequest(
      "GET",
      "sos_station_checkpoints",
      {
        schema: UK_AQ_RAW_SCHEMA,
        query: {
          select:
            "station_id,next_due_at,last_observed_at,ingest_lag_samples",
          station_id: postgrestIn(stationIds),
          order: "station_id.asc",
          limit: String(limit),
          offset: String(offset),
        },
      },
    );
    if (!response.ok) {
      throw new Error(
        `Failed to load SOS station checkpoints (${response.status}): ${response.text}`,
      );
    }
    const rows = Array.isArray(response.data) ? response.data : [];
    for (const row of rows) {
      const obj = toObject(row);
      const stationId = toIntegerOrNull(obj?.station_id);
      if (stationId === null) {
        continue;
      }
      const rawSamples = Array.isArray(obj?.ingest_lag_samples)
        ? obj?.ingest_lag_samples
        : [];
      const lagSamples = rawSamples
        .map((sample) => toIntegerOrNull(sample))
        .filter(
          (sample): sample is number => sample !== null && sample >= 0,
        );
      checkpoints.set(stationId, {
        station_id: stationId,
        next_due_at: toStringOrNull(obj?.next_due_at),
        last_observed_at: toStringOrNull(obj?.last_observed_at),
        ingest_lag_samples: lagSamples,
      });
    }
    if (rows.length < limit) {
      break;
    }
    offset += limit;
  }

  return checkpoints;
}

function appendSample(samples: number[], sample: number): number[] {
  const next = [...samples, sample];
  if (next.length <= CHECKPOINT_LAG_SAMPLE_MAX) {
    return next;
  }
  return next.slice(next.length - CHECKPOINT_LAG_SAMPLE_MAX);
}

function minSeconds(samples: number[]): number | null {
  if (!samples.length) {
    return null;
  }
  return samples.reduce((acc, current) => Math.min(acc, current), samples[0]);
}

function maxTimestampIso(a: string | null, b: string | null): string | null {
  if (!a) return b;
  if (!b) return a;
  const aMs = Date.parse(a);
  const bMs = Date.parse(b);
  if (!Number.isFinite(aMs)) return b;
  if (!Number.isFinite(bMs)) return a;
  return bMs > aMs ? b : a;
}

function buildStationCheckpointRows(
  stationRows: StationRow[],
  preRunLatestByStation: Map<number, string>,
  postRunLatestByStation: Map<number, string>,
  checkpointByStation: Map<number, StationCheckpointRow>,
  now: Date,
): Array<Record<string, unknown>> {
  const nowIso = now.toISOString();
  return stationRows.map((station) => {
    const current = checkpointByStation.get(station.id);
    const previousLastObserved = current?.last_observed_at ?? null;
    const preRunLatestObserved = preRunLatestByStation.get(station.id) ?? null;
    const postRunLatestObserved = postRunLatestByStation.get(station.id) ??
      null;
    const authoritativePreRunObserved = maxTimestampIso(
      previousLastObserved,
      preRunLatestObserved,
    );
    const stationHasNewObservation = Boolean(
      postRunLatestObserved &&
        (!authoritativePreRunObserved ||
          Date.parse(postRunLatestObserved) >
            Date.parse(authoritativePreRunObserved)),
    );
    const updatedLastObserved = stationHasNewObservation
      ? maxTimestampIso(previousLastObserved, postRunLatestObserved)
      : previousLastObserved;

    let lagSamples = current?.ingest_lag_samples ?? [];
    let nextDueAt = current?.next_due_at ?? null;

    if (stationHasNewObservation && updatedLastObserved) {
      const lagSeconds = Math.max(
        0,
        Math.round((now.getTime() - Date.parse(updatedLastObserved)) / 1000),
      );
      if (Number.isFinite(lagSeconds)) {
        lagSamples = appendSample(lagSamples, lagSeconds);
      }
      if (lagSamples.length < 10) {
        nextDueAt = new Date(now.getTime() + CHECKPOINT_WARMUP_SECONDS * 1000)
          .toISOString();
      } else {
        const lagSecondsMin = minSeconds(lagSamples) ??
          CHECKPOINT_WARMUP_SECONDS;
        const baseMs = Date.parse(updatedLastObserved);
        if (Number.isFinite(baseMs)) {
          nextDueAt = new Date(
            baseMs + (CHECKPOINT_BASE_PERIOD_SECONDS + lagSecondsMin) * 1000,
          ).toISOString();
        } else {
          nextDueAt = nowIso;
        }
      }
    } else if (!nextDueAt) {
      if (
        updatedLastObserved && Number.isFinite(Date.parse(updatedLastObserved))
      ) {
        nextDueAt = new Date(
          Date.parse(updatedLastObserved) +
            CHECKPOINT_BASE_PERIOD_SECONDS * 1000,
        ).toISOString();
      } else {
        nextDueAt = new Date(now.getTime() + CHECKPOINT_WARMUP_SECONDS * 1000)
          .toISOString();
      }
    }

    return {
      station_id: station.id,
      next_due_at: nextDueAt,
      last_observed_at: updatedLastObserved,
      ingest_lag_samples: lagSamples,
      updated_at: nowIso,
    };
  });
}

async function upsertStationCheckpoints(
  rows: Array<Record<string, unknown>>,
): Promise<void> {
  if (!rows.length) {
    return;
  }
  const response = await postgrestRequest(
    "POST",
    "sos_station_checkpoints",
    {
      schema: UK_AQ_RAW_SCHEMA,
      query: { on_conflict: "station_id" },
      body: rows,
      prefer: "resolution=merge-duplicates,return=minimal",
    },
  );
  if (!response.ok) {
    throw new Error(
      `Failed to upsert SOS station checkpoints (${response.status}): ${response.text}`,
    );
  }
}

async function buildIngestPayload(
  connector: ConnectorConfig | null,
  connectorId: number,
  policy: SosPolicySnapshot,
  scope: SosPolicyScope,
): Promise<{
  payload: Record<string, unknown>;
  windowHours: number;
  stationBatchLimit: number;
  staleLimit: number;
  timeseriesLimit: number;
  stationRows: StationRow[];
  timeseriesRows: SelectedTimeseriesRow[];
  timeseriesIds: string[];
  latestByStation: Map<number, string>;
  eligibleSeriesCount: number;
}> {
  const payload: Record<string, unknown> = {
    ...REQUEST_PAYLOAD_OVERRIDES,
  };
  const connectorCode = toStringOrNull(payload.connector_code) ||
    CONNECTOR_CODE;
  const windowHours = getWindowHours(connector);
  const timeseriesLimit = getTimeseriesLimit(connector);
  const stationBatchLimit =
    toPositiveIntegerOrNull(payload.station_batch_limit) ??
      getStationBatchLimit();
  const staleLimit = toPositiveIntegerOrNull(payload.stale_limit) ??
    DEFAULT_STALE_LIMIT;
  const bridgeDayUtc = new Date().toISOString().slice(0, 10);
  const selectedWork = await loadSelectedWork({
    batchLimit: stationBatchLimit,
    staleLimit,
    timeseriesLimit,
    dayUtc: bridgeDayUtc,
    policy,
    scope,
  });
  const stationRows = selectedWork.stationRows;
  const timeseriesRows = selectedWork.timeseriesRows;
  const timeseriesIds = timeseriesRows.map((row) => String(row.id));

  if (connectorCode !== "sos" ||
      (payload.connector_id != null && Number(payload.connector_id) !== connectorId)) {
    throw new Error("SOS Cloud Run payload cannot select a different connector.");
  }
  payload.connector_code = connectorCode;
  delete payload.pollutants;
  delete payload.sos_checkpoint_selection;
  payload.window_hours = windowHours;
  payload.timeseries_limit = timeseriesLimit;
  payload.timeseries_ids = timeseriesIds;
  payload.selected_timeseries = selectedWork.selectedTimeseries;
  payload.uk_air_html_bridge_rows = selectedWork.bridgeRows;
  payload.uk_air_html_bridge_day_utc = bridgeDayUtc;

  return {
    payload,
    windowHours,
    stationBatchLimit,
    staleLimit,
    timeseriesLimit,
    stationRows,
    timeseriesRows,
    timeseriesIds,
    latestByStation: selectedWork.latestByStation,
    eligibleSeriesCount: selectedWork.eligibleSeriesCount,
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
  let runStatus = rawStatus === "success" ? "succeeded" : rawStatus;

  const partial = payload?.partial === true;
  const stoppedReason = toStringOrNull(payload?.stopped_reason);
  if (partial || stoppedReason === "runtime_budget_exceeded") {
    runStatus = "partial";
  }

  if (isRecognizedSosDependencyFailure(ingestResponse)) {
    return {
      runStatus: "failed",
      runMessage: describeSosDependencyFailure(ingestResponse),
      payload,
    };
  }

  let runMessage = toStringOrNull(payload?.run_message);
  if (!runMessage && stoppedReason) {
    runMessage = stoppedReason;
  }
  if (!runMessage) {
    if (ingestResponse.ok) {
      runMessage = "ingest_sos completed via google_cloud_run";
    } else {
      runMessage =
        `ingest_sos failed with status ${ingestResponse.status}`;
    }
  }

  return {
    runStatus,
    runMessage: withOutstandingRecovery(runMessage, payload),
    payload,
  };
}

/** Keeps known outstanding recovery hours visible without affecting the run. */
function withOutstandingRecovery(
  runMessage: string,
  payload: Record<string, unknown> | null,
): string {
  const hours = toIntegerOrNull(payload?.recovery_unresolved_known) ?? 0;
  if (hours <= 0) return runMessage;
  const suffix = `; recent recovery ${payload?.recovery_status}, ${hours} ${
    hours === 1 ? "hour" : "hours"
  } outstanding`;
  // Shorten the ordinary message, never the recovery detail.
  return boundMessage(runMessage, 500 - suffix.length) + suffix;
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
        "id,connector_code,poll_enabled,service_url,poll_interval_minutes,poll_window_hours,poll_timeseries_batch_size,scheduler_backend,last_polled_at,last_run_start,last_run_end,last_run_status",
      connector_code: `eq.${CONNECTOR_CODE}`,
      limit: "1",
    },
    transientJwtFutureRetry: {
      operation: "load_connector",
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
  if (runStatus === "succeeded" || runStatus === "success" || runStatus === "partial") {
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
  lastObservedFallback: string | null,
): Promise<void> {
  const row = {
    connector_id: connectorId,
    connector_code: CONNECTOR_CODE,
    run_started_at: runStartedAtIso,
    run_ended_at: runEndedAtIso,
    run_status: runStatus,
    run_message: runMessage,
    last_observed_at: toStringOrNull(payload?.last_observed_at) ||
      toStringOrNull(payload?.last_observed) ||
      lastObservedFallback,
    stations_updated: toIntegerOrNull(payload?.stations_updated),
    observations_upserted: toIntegerOrNull(payload?.observations_upserted) ??
      toIntegerOrNull(payload?.observations),
    timeseries_updated: toIntegerOrNull(payload?.timeseries_updated) ??
      toIntegerOrNull(payload?.timeseries),
    series_polled: toIntegerOrNull(payload?.series_polled) ??
      toIntegerOrNull(payload?.timeseries) ??
      toIntegerOrNull(payload?.timeseries_updated),
    response_status: ingestResponse.status,
    response_payload: payload,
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
    message: "ingest_sos dispatch failed",
    stack: null,
    context: {
      connector_code: CONNECTOR_CODE,
      response_status: ingestResponse.status,
      response_body: ingestResponse.body,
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

function buildWrapperFailureResponse(errorMessage: string): IngestResponse {
  return {
    ok: false,
    status: 500,
    body: {
      error: "cloud_run_wrapper_failed",
      message: errorMessage,
    },
    raw: errorMessage,
  };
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
      if (response.status > 0) {
        return;
      }
    } catch {
      // wait and retry
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error("Timed out waiting for local SOS server startup.");
}

function logSummary(message: string, details: Record<string, unknown>): void {
  console.log(
    JSON.stringify({
      ts: new Date().toISOString(),
      connector_code: CONNECTOR_CODE,
      message,
      ...details,
    }),
  );
}

async function writeChildResult(result: SosCloudRunChildResult): Promise<void> {
  if (!SOS_RUN_RESULT_PATH) {
    return;
  }
  await Deno.writeTextFile(SOS_RUN_RESULT_PATH, JSON.stringify(result));
}

type RunStage =
  | "connector_load_claim"
  | "payload_build"
  | "server_wait"
  | "ingest_request"
  | "post_ingest"
  | "server_shutdown";

const runStageMs: Record<`${RunStage}_ms`, number | null> = {
  connector_load_claim_ms: null,
  payload_build_ms: null,
  server_wait_ms: null,
  ingest_request_ms: null,
  post_ingest_ms: null,
  server_shutdown_ms: null,
};
let activeStage: RunStage | null = null;
let activeStageStartedMs = 0;
let mainStartedMs = 0;
let startupMs: number | null = null;
let timingRunStatus: string | null = null;
let timingSkipReason: string | null = null;

function startRunTiming(): void {
  mainStartedMs = performance.now();
  // Parent and child clocks are only comparable once offset by timeOrigin.
  const spawnedAtMs = Number(Deno.env.get("SOS_SPAWNED_AT_MS") || "");
  startupMs = spawnedAtMs > 0
    ? Math.round(performance.timeOrigin + mainStartedMs - spawnedAtMs)
    : null;
}

// Closes the active stage, if any, and starts the next one.
function enterStage(stage: RunStage | null): void {
  const nowMs = performance.now();
  if (activeStage) {
    const key = `${activeStage}_ms` as const;
    runStageMs[key] = (runStageMs[key] ?? 0) +
      Math.round(nowMs - activeStageStartedMs);
  }
  activeStage = stage;
  activeStageStartedMs = nowMs;
}

function markSkipped(reason: string): void {
  timingRunStatus = "skipped";
  timingSkipReason = reason;
}

function logRunTiming(failed: boolean): void {
  enterStage(null);
  logSummary("run_timing", {
    run_status: failed ? "failed" : timingRunStatus,
    skip_reason: timingSkipReason,
    startup_ms: startupMs,
    ...runStageMs,
    total_ms: Math.round(performance.now() - mainStartedMs),
  });
}

async function runIngestOnce(
  payload: Record<string, unknown>,
): Promise<IngestResponse> {
  const headers: HeadersInit = {
    "content-type": "application/json",
    "x-cron-secret": CRON_SECRET,
  };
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

async function appendRecentRecovery(
  connectorId: number,
  runStartedAtIso: string,
  response: IngestResponse,
  policy: SosPolicySnapshot,
  scope: SosPolicyScope,
): Promise<void> {
  const payload = toObject(response.body);
  if (!payload) return;
  const deadline = Math.min(
    Date.parse(runStartedAtIso) + (MAX_RUNTIME_SECONDS + RECOVERY_CONFIG.budgetSeconds) * 1000,
    Date.now() + RECOVERY_CONFIG.budgetSeconds * 1000,
  );
  const rpc = async (fn: string, args: unknown): Promise<unknown> => {
    const result = await postgrestRequest("POST", `rpc/${fn}`, {
      schema: UK_AQ_PUBLIC_SCHEMA,
      body: args,
      deadlineMs: deadline,
    });
    if (!result.ok) {
      const detail = toObject(result.data);
      throw Object.assign(
        new Error(
          `SOS recovery RPC ${fn} failed (${result.status}): ${boundMessage(detail?.message, 180)}`,
        ),
        {
          code: detail?.code,
          status: result.status,
        },
      );
    }
    return result.data;
  };
  const read = async (
    table: string,
    query: Record<string, string>,
  ): Promise<Record<string, unknown>[]> => {
    const result = await postgrestRequest("GET", table, {
      query,
      deadlineMs: deadline,
    });
    if (!result.ok || !Array.isArray(result.data)) {
      throw new Error(`SOS recovery read ${table} failed (${result.status}).`);
    }
    return result.data as Record<string, unknown>[];
  };
  let committed = 0;
  const recovery = await recoverSosRecentGaps(
    connectorId,
    RECOVERY_CONFIG,
    deadline,
    {
      read,
      scan: (cursor, pendingIds) => rpc(SOS_POLICY_RECOVERY_RPC, {
        p_policy: policy,
        ...scope,
        p_cursor: cursor,
        p_limit: RECOVERY_CONFIG.scanLimit,
        p_pending_ids: pendingIds,
      }),
      mappings: async (fromDay, toDay) => {
        const rows = await rpc("uk_aq_rpc_sos_uk_air_flat_file_mappings", {
          p_from_day: fromDay,
          p_to_day: toDay,
          p_pollutant_codes: [...UK_AIR_HTML_BRIDGE_POLLUTANT_CODES],
        });
        if (!Array.isArray(rows)) {
          throw new Error(
            "Malformed SOS recovery bridge response.",
          );
        }
        return rows;
      },
      write: async (points) => {
        const rows = points.map((point) => ({
          ...point,
          connector_id: connectorId,
        }));
        // Reuse the compact retry/split/runtime guard. Recovery's additive RPC
        // differs only at conflicts: it cannot revise an existing numeric value.
        for (const acquisitionMethod of ["sos", "ukair_html"] as const) {
          const methodRows = rows.filter((row) =>
            row.acquisition_method === acquisitionMethod
          );
          if (!methodRows.length) continue;
          await writeIngestDbObservations({
            rows: methodRows,
            chunkSize: methodRows.length,
            connectorCode: CONNECTOR_CODE,
            logger: console,
            config: { minimumAttemptRuntimeMs: 15_000 },
            runtimeBudget: {
              shouldStop: () => Date.now() >= deadline,
              remainingRuntimeMs: () => Math.max(0, deadline - Date.now()),
            },
            requestBodyBytes: (chunk: Record<string, unknown>[]) => {
              const args = buildCompactObservationRpcArgsV2(
                chunk,
                acquisitionMethod,
              );
              return serializedJsonUtf8Bytes(args);
            },
            writeChunk: async (chunk: Record<string, unknown>[]) => {
              const args = buildCompactObservationRpcArgsV2(
                chunk,
                acquisitionMethod,
              );
              const result = await rpc(
                "uk_aq_rpc_sos_recovery_insert_v1",
                args,
              );
              const count = Array.isArray(result)
                ? toIntegerOrNull(toObject(result[0])?.observations_upserted)
                : null;
              if (count === null || count < 0) {
                throw new Error("Invalid SOS recovery write count.");
              }
              committed += count;
            },
          });
        }
        // Publish the durable current values, so a concurrently inserted primary
        // observation wins in both databases. Never publish stale fallback values
        // for keys which the conflict-safe recovery RPC intentionally left alone.
        const keys = new Set(
          rows.map((row) => `${row.timeseries_id}:${row.observed_at}`),
        );
        const ids = [...new Set(rows.map((row) => row.timeseries_id))];
        const ats = rows.map((row) => row.observed_at).sort();
        const durable: ObservsObservationRow[] = [];
        for (
          let offset = 0;
          offset <= rows.length + ids.length * 72;
          offset += 1000
        ) {
          const page = await read("observations", {
            connector_id: `eq.${connectorId}`,
            timeseries_id: postgrestIn(ids),
            and: `(observed_at.gte.${ats[0]},observed_at.lte.${
              ats[ats.length - 1]
            })`,
            value: "not.is.null",
            select: "timeseries_id,observed_at,value,status",
            order: "timeseries_id.asc,observed_at.asc",
            limit: "1000",
            offset: String(offset),
          });
          for (const item of page) {
            const observedAt = new Date(String(item.observed_at)).toISOString();
            if (
              keys.has(`${item.timeseries_id}:${observedAt}`) &&
              typeof item.value === "number" && Number.isFinite(item.value)
            ) {
              durable.push({
                connector_id: connectorId,
                timeseries_id: Number(item.timeseries_id),
                observed_at: observedAt,
                value: item.value,
                status: toStringOrNull(item.status),
              });
            }
          }
          if (page.length < 1000) break;
        }
        const mainRpc: MainRpcCaller = async <T>(
          fn: string,
          args?: Record<string, unknown>,
        ) => {
          return { data: await rpc(fn, args) as T, error: null };
        };
        await writeObservsWithOutbox(mainRpc, durable, (message) => {
          logSummary("recovery_delivery_warning", { message });
        });
        return committed;
      },
    },
    payload.primary_sos_available === true,
    recoverySosBaseUrl,
    policy,
    scope,
  );
  Object.assign(payload, recovery);
  payload.observations_upserted =
    (toIntegerOrNull(payload.observations_upserted) ?? 0) + committed;
  // Outstanding or deferred recovery work is reported by the recovery fields and
  // run message. Only a recovery fault may change the ordinary run result.
  if (
    recovery.recovery_status === "failed" &&
    !isRecognizedSosDependencyFailure(response) && response.ok
  ) {
    payload.partial = true;
    payload.stopped_reason ??= "recovery_failed";
    response.status = 207;
  }
  response.raw = JSON.stringify(payload);
  logSummary(
    "recent_recovery",
    Object.fromEntries(
      Object.entries(recovery).filter(([key]) => key !== "sos_recovery_state"),
    ),
  );
}

async function recordSkippedRun(
  connectorId: number,
  runStartedAtIso: string,
  runMessage: string,
  stationsSelected: number,
  policy: SosPolicySnapshot,
  scope: SosPolicyScope,
  hasEligibleWork = true,
): Promise<SosCloudRunChildResult> {
  let runStatus = "skipped";
  const ingestResponse: IngestResponse = {
    ok: true,
    status: 200,
    body: {
      series_polled: 0,
      observations_upserted: 0,
      run_status: runStatus,
      run_message: runMessage,
      connector_code: CONNECTOR_CODE,
      stations_selected: stationsSelected,
      stations_attempted: 0,
      stations_polled: 0,
    },
    raw: "",
  };
  if (hasEligibleWork) {
    await appendRecentRecovery(connectorId, runStartedAtIso, ingestResponse, policy, scope);
  }
  const ranRecovery = hasEligibleWork && RECOVERY_CONFIG.enabled;
  const runEndedAtIso = new Date().toISOString();
  const body = toObject(ingestResponse.body)!;
  body.status = ranRecovery ? "ok" : "skipped";
  if (!ranRecovery) body.reason = runMessage;
  if (ranRecovery) {
    runStatus = body.partial === true ? "partial" : "succeeded";
    const outstandingMessage = withOutstandingRecovery(runMessage, body);
    runMessage = outstandingMessage === runMessage
      ? `${runMessage}; recent recovery ${body.recovery_status}`
      : outstandingMessage;
    body.run_status = runStatus;
    body.run_message = runMessage;
    ingestResponse.status = body.partial === true ? 207 : 200;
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
    null,
  );
  return buildSosCloudRunChildResult(ingestResponse, runStatus, runMessage)!;
}

async function main(): Promise<void> {
  startRunTiming();
  enterStage("connector_load_claim");
  const now = new Date();
  const runStartedAtIso = now.toISOString();
  const connector = await loadConnector();
  recoverySosBaseUrl = toStringOrNull(connector?.service_url) ?? recoverySosBaseUrl;
  const due = evaluateDue(connector, now);
  if (!due.due) {
    markSkipped(due.reason);
    await writeChildResult(
      buildSosCloudRunSkippedResult(
        due.reason,
        toIntegerOrNull(connector?.id),
      ),
    );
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
    markSkipped("claim_not_acquired");
    await writeChildResult(
      buildSosCloudRunSkippedResult(
        "claim_not_acquired",
        toIntegerOrNull(claim?.connector_id) ??
          toIntegerOrNull(connector?.id),
      ),
    );
    logSummary("skipped", {
      reason: "claim_not_acquired",
      claim,
    });
    return;
  }

  const claimedConnectorId = toIntegerOrNull(claim.connector_id);
  let connectorId: number | null = claimedConnectorId ??
    toIntegerOrNull(connector?.id);
  if (connectorId === null) {
    connectorId = await resolveConnectorId(null);
  }

  let server: Deno.ChildProcess | null = null;
  let ingestResponse: IngestResponse | null = null;

  try {
    enterStage("payload_build");
    const { policy, scope } = await loadRunPolicy(connectorId);
    const payloadPlan = await buildIngestPayload(connector, connectorId, policy, scope);
    logSummary("policy_work_selected", {
      properties: policy.length,
      polling_disabled_properties: policy.filter((row) => !row.poll_enabled).length,
      eligible_series_selected: payloadPlan.timeseriesIds.length,
    });

    if (!payloadPlan.stationRows.length) {
      const hasEligibleWork = payloadPlan.eligibleSeriesCount > 0;
      const reason = hasEligibleWork ? "no_station_refs" : "no_eligible_timeseries";
      markSkipped(reason);
      enterStage("post_ingest");
      const skippedResult = await recordSkippedRun(
        connectorId,
        runStartedAtIso,
        reason,
        0,
        policy,
        scope,
        hasEligibleWork,
      );
      timingRunStatus = String(skippedResult.payload.run_status);
      await writeChildResult(skippedResult);
      logSummary("skipped", {
        reason,
        connector_id: connectorId,
        station_batch_limit: payloadPlan.stationBatchLimit,
        stale_limit: payloadPlan.staleLimit,
      });
      return;
    }

    if (!payloadPlan.timeseriesIds.length) {
      markSkipped("no_timeseries_ids");
      enterStage("post_ingest");
      const skippedResult = await recordSkippedRun(
        connectorId,
        runStartedAtIso,
        "no_timeseries_ids",
        payloadPlan.stationRows.length,
        policy,
        scope,
      );
      timingRunStatus = String(skippedResult.payload.run_status);
      await writeChildResult(skippedResult);
      logSummary("skipped", {
        reason: "no_timeseries_ids",
        connector_id: connectorId,
        stations_selected: payloadPlan.stationRows.length,
        timeseries_limit: payloadPlan.timeseriesLimit,
      });
      return;
    }

    logSummary("dispatching", {
      connector_id: connectorId,
      window_hours: payloadPlan.windowHours,
      station_batch_limit: payloadPlan.stationBatchLimit,
      stale_limit: payloadPlan.staleLimit,
      stations_selected: payloadPlan.stationRows.length,
      timeseries_limit: payloadPlan.timeseriesLimit,
      timeseries_selected: payloadPlan.timeseriesIds.length,
    });

    enterStage("server_wait");
    server = new Deno.Command("deno", {
      args: [
        "run",
        "--allow-env",
        "--allow-net",
        "--allow-read",
        "--allow-write",
        SOS_INGEST_SCRIPT_PATH,
      ],
      env: {
        ...Deno.env.toObject(),
        SB_UK_AQ_CRON_SECRET: CRON_SECRET,
        [SOS_LOCAL_RUN_POLICY]: JSON.stringify(policy),
        SOS_DROPBOX_UPLOAD_SOURCE: "cloud_run",
        SOS_MAX_RUNTIME_SECONDS: String(MAX_RUNTIME_SECONDS),
      },
      stdout: "inherit",
      stderr: "inherit",
    }).spawn();

    await waitForServer(`http://127.0.0.1:${PORT}/`);
    enterStage("ingest_request");
    ingestResponse = await runIngestOnce(payloadPlan.payload);
    enterStage("post_ingest");
    if (isCompletedSosChildResponse(ingestResponse)) {
      await appendRecentRecovery(connectorId, runStartedAtIso, ingestResponse, policy, scope);
    }

    const { runStatus, runMessage, payload } = deriveRunSummary(ingestResponse);
    if (!payload) {
      throw new Error("Malformed SOS ingest response.");
    }
    const recognizedDependencyFailure = isRecognizedSosDependencyFailure(
      ingestResponse,
    );
    const runEndedAtIso = new Date().toISOString();
    const successfullyPolledTimeseriesIds =
      await loadSuccessfullyPolledTimeseriesIds(
        payloadPlan.timeseriesIds,
        runStartedAtIso,
      );
    const successfullyPolledStationIds = new Set(
      payloadPlan.timeseriesRows
        .filter((row) => successfullyPolledTimeseriesIds.has(row.id))
        .map((row) => row.station_id),
    );
    const successfullyPolledTimeseriesRows = payloadPlan.timeseriesRows.filter(
      (row) => successfullyPolledTimeseriesIds.has(row.id),
    );
    const successfullyPolledStationRows = payloadPlan.stationRows.filter(
      (station) => successfullyPolledStationIds.has(station.id),
    );
    payload.stations_selected = payloadPlan.stationRows.length;
    payload.stations_polled = successfullyPolledStationIds.size;
    payload.series_polled = successfullyPolledTimeseriesIds.size;

    const maxTimeseriesLastObservedAt = await fetchMaxTimeseriesLastValueAt(
      payloadPlan.timeseriesIds,
    );

    if (
      (runStatus === "succeeded" || runStatus === "partial") &&
      successfullyPolledStationRows.length
    ) {
      const checkpointNow = new Date();
      const postRunLatestByStation =
        await loadSuccessfulTimeseriesLatestObservedByStation(
          connectorId,
          successfullyPolledTimeseriesRows,
        );
      const checkpointByStation = await loadStationCheckpointRows(
        successfullyPolledStationRows.map((row) => row.id),
      );
      const checkpointRows = buildStationCheckpointRows(
        successfullyPolledStationRows,
        payloadPlan.latestByStation,
        postRunLatestByStation,
        checkpointByStation,
        checkpointNow,
      );
      await upsertStationCheckpoints(checkpointRows);
    }

    const childResult = buildSosCloudRunChildResult(
      ingestResponse,
      runStatus,
      runMessage,
    );
    if (!childResult) {
      throw new Error("Malformed SOS ingest response.");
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
      maxTimeseriesLastObservedAt,
    );

    if (!isCompletedSosChildResponse(ingestResponse) ||
      (!recognizedDependencyFailure &&
        (runStatus === "failed" || runStatus === "error"))) {
      throw new Error(
        `ingest_sos failed (${ingestResponse.status}): ${ingestResponse.raw}`,
      );
    }

    timingRunStatus = runStatus;
    timingSkipReason = runStatus === "skipped" ? runMessage : null;
    await writeChildResult(childResult);

    logSummary("completed", {
      run_status: runStatus,
      response_status: ingestResponse.status,
      connector_id: connectorId,
      stations_selected: payloadPlan.stationRows.length,
      stations_attempted: toIntegerOrNull(payload.stations_attempted),
      stations_polled: successfullyPolledStationIds.size,
      series_polled: successfullyPolledTimeseriesIds.size,
      checkpoint_write_failure_count:
        toIntegerOrNull(payload?.checkpoint_write_failure_count) ?? 0,
      observations_upserted: toIntegerOrNull(payload?.observations_upserted),
      partial: payload?.partial === true,
      stopped_reason: toStringOrNull(payload?.stopped_reason),
      recognized_dependency_failure: recognizedDependencyFailure,
    });
  } catch (error) {
    enterStage("post_ingest");
    const errorMessage = shortError(error);
    const runEndedAtIso = new Date().toISOString();
    try {
      await updateConnectorRun(
        connectorId,
        runStartedAtIso,
        runEndedAtIso,
        "failed",
        errorMessage,
      );
    } catch (updateError) {
      logSummary("connector_update_failed", {
        error: shortError(updateError),
      });
    }

    try {
      const inserted = await insertErrorLog(
        connectorId,
        ingestResponse ?? buildWrapperFailureResponse(errorMessage),
      );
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
  } finally {
    // No server means no shutdown stage to report.
    enterStage(server ? "server_shutdown" : null);
    try {
      server?.kill("SIGTERM");
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      logSummary("server_kill_failed", { error: message });
    }
    let shutdownTimerId: number | undefined;
    try {
      await Promise.race([
        server?.status ?? Promise.resolve(undefined),
        new Promise((resolve) => {
          shutdownTimerId = setTimeout(resolve, 5000);
        }),
      ]);
    } catch {
      // Ignore shutdown race.
    } finally {
      clearTimeout(shutdownTimerId);
    }
    enterStage(null);
  }

  if (!ingestResponse) {
    throw new Error("No SOS ingest response received.");
  }
}

main().then(async () => {
  logRunTiming(false);
  await flushServiceEgressMetrics();
}).catch(async (error) => {
  logRunTiming(true);
  await flushServiceEgressMetrics();
  const message = error instanceof Error ? error.message : String(error);
  logSummary("failure", { error: message });
  Deno.exit(1);
});
