import { COMMUNITIES_SPECIES_CONFIG } from "../../shared/blondon_communities_reference.mjs";
import { parseRetentionDays } from "../../supabase/functions/_shared/retention.mjs";
import { serviceEgressPostgrestFetch } from "../../supabase/functions/_shared/service_egress_metrics.ts";
import { httpsSetting, required, setting } from "./runtime.ts";

export const CONNECTOR = "blondon_communities";
export const MAX_STATIONS = 500;
export const WATCHDOG_MS = 90_000;
export const SEGMENT_STATIONS = 2;

type Fields = Record<string, unknown>;
export interface Connector {
  id: number;
  poll_enabled: boolean;
  scheduler_backend: string;
  poll_interval_minutes: number | null;
  poll_window_hours: number | null;
  poll_timeseries_batch_size: number | null;
  last_polled_at: string | null;
  last_run_start: string | null;
  last_run_end: string | null;
  last_run_status: string | null;
}

export interface Plan {
  refs: string[];
  options: Fields;
}

const RUN_OPTIONS = new Set([
  "connector_code", "connector_label", "service_ref", "species", "initial_days",
  "start_date", "sleep_seconds", "limit", "active_only", "dry_run", "debug", "stale_limit",
]);

function positiveSetting(name: string, fallback: number, maximum = Number.MAX_SAFE_INTEGER): number {
  const raw = setting(name);
  const value = raw === undefined ? fallback : Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0 || value > maximum) {
    throw new Error(`invalid_${name}`);
  }
  return value;
}

export function configuration() {
  const apiBase = httpsSetting("BLONDON_COMMUNITIES_BASE_URL");
  const supabase = httpsSetting("SUPABASE_URL");
  required("SB_SECRET_KEY");
  required("BLONDON_COMMUNITIES_API_KEY");
  required("UK_AQ_ENV_NAME");
  for (const name of ["DROPBOX_APP_KEY", "DROPBOX_APP_SECRET", "DROPBOX_REFRESH_TOKEN", "UK_AQ_DROPBOX_ROOT"]) {
    required(name);
  }
  for (const name of [
    "BLONDON_COMMUNITIES_RAW_DROPBOX_ALLOWED_SUPABASE_URL",
    "BLONDON_COMMUNITIES_ERROR_DROPBOX_ALLOWED_SUPABASE_URL",
  ]) {
    const candidate = setting(name);
    if (candidate && candidate !== setting("SUPABASE_URL")) throw new Error(`invalid_${name}`);
  }
  parseRetentionDays(required("INGESTDB_RETENTION_DAYS"));
  if (required("BLONDON_COMMUNITIES_WRITE_PROFILE") !== "all_database" ||
      required("BLONDON_COMMUNITIES_TIMESERIES_READ_TRANSPORT") !== "database" ||
      required("BLONDON_COMMUNITIES_CONNECTOR_CODE") !== CONNECTOR ||
      required("BLONDON_COMMUNITIES_DROPBOX_UPLOAD_SOURCE") !== "cloudflare_worker") {
    throw new Error("invalid_communities_transport_configuration");
  }
  if (apiBase.pathname === "/" || supabase.pathname !== "/") throw new Error("invalid_communities_https_configuration");
  try {
    const url = new URL(required("UK_AQ_GCP_CLOUD_RUN_DATABASE_URL"));
    if (!["postgres:", "postgresql:"].includes(url.protocol) || !url.hostname ||
        url.port !== "6543" || !url.username || !url.password || !url.pathname.slice(1) ||
        url.hash || url.searchParams.get("sslmode") === "disable" ||
        url.searchParams.get("sslnegotiation") === "direct" ||
        url.hostname.includes(",")) throw new Error();
  } catch {
    throw new Error("invalid_UK_AQ_GCP_CLOUD_RUN_DATABASE_URL");
  }
  const mode = required("OBSERVS_WRITE_MODE");
  if (!["pubsub_only", "direct", "outbox_only"].includes(mode)) throw new Error("invalid_OBSERVS_WRITE_MODE");
  if (mode === "pubsub_only") {
    const project = required("GCP_PROJECT_ID");
    const topic = required("GCP_OBSERVS_PUBSUB_TOPIC");
    if (!/^[a-z][a-z0-9-]+$/.test(project) ||
        !/^[A-Za-z][\w.~-]{2,254}$/.test(topic.replace(`projects/${project}/topics/`, ""))) {
      throw new Error("invalid_GCP_OBSERVS_PUBSUB_TOPIC");
    }
    required("BLONDON_COMMUNITIES_GOOGLE_SERVICE_ACCOUNT_JSON");
  }
  if (mode === "direct") {
    httpsSetting("OBS_AQIDB_SUPABASE_URL");
    required("OBS_AQIDB_SECRET_KEY");
  }
  if (["1", "true", "yes", "y", "on"].includes(setting("UK_AQ_SERVICE_EGRESS_METRICS_ENABLED")?.toLowerCase() ?? "")) {
    httpsSetting("UK_AQ_SERVICE_EGRESS_METRICS_SUPABASE_URL");
    required("UK_AQ_SERVICE_EGRESS_METRICS_SB_SECRET_KEY");
  }

  let options: Fields;
  try {
    options = JSON.parse(setting("BLONDON_COMMUNITIES_REQUEST_PAYLOAD") ?? "{}");
  } catch {
    throw new Error("invalid_BLONDON_COMMUNITIES_REQUEST_PAYLOAD");
  }
  if (!options || Array.isArray(options) || typeof options !== "object" ||
      Object.keys(options).some((field) => !RUN_OPTIONS.has(field)) ||
      (options.connector_code !== undefined && options.connector_code !== CONNECTOR)) {
    throw new Error("invalid_BLONDON_COMMUNITIES_REQUEST_PAYLOAD");
  }
  const species = options.species ?? "IPM25,INO2";
  const speciesList = Array.isArray(species) ? species : String(species).split(",");
  if (!speciesList.length || speciesList.length > Object.keys(COMMUNITIES_SPECIES_CONFIG).length ||
      speciesList.some((value) => typeof value !== "string" ||
        !Object.hasOwn(COMMUNITIES_SPECIES_CONFIG, value.trim().toUpperCase()))) {
    throw new Error("invalid_communities_species");
  }
  if (options.limit !== undefined &&
      (!Number.isSafeInteger(Number(options.limit)) || Number(options.limit) < 1 || Number(options.limit) > MAX_STATIONS)) {
    throw new Error("invalid_communities_station_limit");
  }

  const claimMinutes = positiveSetting("BLONDON_COMMUNITIES_CLAIM_TIMEOUT_MINUTES", 14);
  const runSeconds = positiveSetting("BLONDON_COMMUNITIES_MAX_RUNTIME_SECONDS", 120, 600);
  if (runSeconds < 30) throw new Error("invalid_BLONDON_COMMUNITIES_MAX_RUNTIME_SECONDS");
  if (runSeconds + (2 * WATCHDOG_MS / 1000) >= claimMinutes * 60) {
    throw new Error("communities_claim_timeout_too_short");
  }
  return {
    claimMinutes,
    runSeconds,
    mode,
    intervalMinutes: positiveSetting("BLONDON_COMMUNITIES_DEFAULT_INTERVAL_MINUTES", 60),
    inFlightMinutes: positiveSetting("BLONDON_COMMUNITIES_IN_FLIGHT_TIMEOUT_MINUTES", 14),
    batchLimit: positiveSetting("BLONDON_COMMUNITIES_DEFAULT_BATCH_LIMIT", 10, MAX_STATIONS),
    staleLimit: positiveSetting("BLONDON_COMMUNITIES_STALE_LIMIT", 4, MAX_STATIONS),
    windowHours: positiveSetting("BLONDON_COMMUNITIES_DEFAULT_WINDOW_HOURS", 6),
    options,
  };
}

async function api<T>(path: string, method = "GET", query: Record<string, string> = {},
  body?: Fields, schema = setting("UK_AQ_CORE_SCHEMA") || "uk_aq_core"): Promise<T> {
  const base = httpsSetting("SUPABASE_URL").origin;
  const url = new URL(`/rest/v1/${path}`, base);
  url.search = new URLSearchParams(query).toString();
  const key = required("SB_SECRET_KEY");
  const response = await serviceEgressPostgrestFetch(url, {
    method,
    headers: {
      apikey: key,
      Authorization: `Bearer ${key}`,
      "Accept-Profile": schema,
      "Content-Profile": schema,
      "Content-Type": "application/json",
      Prefer: "return=representation",
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`communities_postgrest_http_${response.status}`);
  }
  return await response.json() as T;
}

export async function connector(): Promise<Connector> {
  const [row] = await api<Connector[]>("connectors", "GET", {
    select: "id,poll_enabled,scheduler_backend,poll_interval_minutes,poll_window_hours,poll_timeseries_batch_size,last_polled_at,last_run_start,last_run_end,last_run_status",
    connector_code: `eq.${CONNECTOR}`,
    limit: "1",
  });
  if (!row || !Number.isSafeInteger(row.id) || row.id <= 0) throw new Error("communities_connector_not_found");
  return row;
}

export function due(row: Connector, start: number, config: ReturnType<typeof configuration>): string | null {
  if (row.poll_enabled !== true) return "poll_disabled";
  // The deployed connector keeps its Cloud Run scheduling configuration for rollback.
  // The Durable Object's owner record authorises execution in the new runtime.
  if (row.scheduler_backend !== "google_cloud_run") return "unexpected_scheduler_backend";
  const interval = row.poll_interval_minutes || config.intervalMinutes;
  const previousStart = Date.parse(row.last_run_start ?? "");
  if (Number.isFinite(previousStart) && !row.last_run_end &&
      start - previousStart < Math.max(interval, config.inFlightMinutes) * 60_000) return "in_flight";
  const previous = previousStart || Date.parse(row.last_polled_at ?? "");
  return start - previous < interval * 60_000 ? "not_due" : null;
}

export function ownsClaim(row: Connector, id: number, start: number): boolean {
  return row.id === id && Date.parse(row.last_run_start ?? "") === start && !row.last_run_end;
}

export async function claim(start: number, claimMinutes: number): Promise<number | null> {
  const [row] = await api<Array<{ claimed: boolean; connector_id: number }>>(
    "rpc/uk_aq_rpc_dispatch_claim", "POST", {}, {
      p_connector_code: CONNECTOR,
      p_run_started_at: new Date(start).toISOString(),
      p_timeout_minutes: claimMinutes,
    }, "uk_aq_public",
  );
  if (row?.claimed !== true) return null;
  if (!Number.isSafeInteger(row.connector_id) || row.connector_id <= 0) throw new Error("invalid_communities_claim");
  return row.connector_id;
}

export async function selectPlan(row: Connector, config: ReturnType<typeof configuration>): Promise<Plan> {
  const batch = row.poll_timeseries_batch_size || config.batchLimit;
  const stale = Number(config.options.stale_limit ?? config.staleLimit);
  const window = row.poll_window_hours || config.windowHours;
  if (!Number.isSafeInteger(batch) || batch < 1 || batch > MAX_STATIONS ||
      !Number.isSafeInteger(stale) || stale < 1 || stale > MAX_STATIONS ||
      !Number.isSafeInteger(window) || window < 1) throw new Error("invalid_communities_poll_configuration");

  const refs = await api<string[]>("rpc/blondon_communities_select_station_refs", "POST", {}, {
    batch_limit: batch,
    stale_limit: stale,
  });
  if (!Array.isArray(refs) || refs.length > MAX_STATIONS ||
      refs.some((ref) => typeof ref !== "string" || !ref.trim() || ref.length > 128)) {
    throw new Error("invalid_communities_station_selection");
  }
  const options: Fields = {
    ...config.options,
    connector_code: CONNECTOR,
    connector_id: String(row.id),
    service_ref: config.options.service_ref ?? setting("BLONDON_COMMUNITIES_SERVICE_REF") ?? "breathelondon",
    skip_stations: true,
    active_only: config.options.active_only ?? false,
    window_hours: window,
    batch_size: batch,
  };
  delete options.limit;
  delete options.stale_limit;
  return {
    refs: [...new Set(refs.map((ref) => ref.trim()))].slice(0, Number(config.options.limit ?? MAX_STATIONS)),
    options,
  };
}

export async function existingReceipt(id: number, start: number): Promise<boolean> {
  const rows = await api<Array<{ id: number }>>("uk_aq_ingest_runs", "GET", {
    select: "id",
    connector_id: `eq.${id}`,
    run_started_at: `eq.${new Date(start).toISOString()}`,
    limit: "2",
  });
  if (rows.length > 1) throw new Error("duplicate_communities_run_receipts");
  return rows.length === 1;
}

export async function insertReceipt(receipt: Fields): Promise<void> {
  const rows = await api<Array<{ id: number }>>("uk_aq_ingest_runs", "POST", { select: "id" }, receipt);
  if (rows.length !== 1) throw new Error("communities_receipt_unconfirmed");
}

export async function finishClaim(id: number, start: number, end: string, status: string, message: string,
  processed: number, dryRun: boolean): Promise<boolean> {
  const rows = await api<Connector[]>("connectors", "PATCH", {
    select: "id",
    id: `eq.${id}`,
    last_run_start: `eq.${new Date(start).toISOString()}`,
    last_run_end: "is.null",
  }, {
    last_run_end: end,
    last_run_status: status,
    last_run_message: message,
    ...(!dryRun && status === "succeeded" ? { last_polled_at: new Date(start).toISOString() }
      : !dryRun && processed > 0 ? { last_polled_at: end } : {}),
  });
  return rows.length === 1;
}
