import postgres from "npm:postgres@3.4.7";
import { AsyncLocalStorage } from "node:async_hooks";
import {
  resolveCommunitiesDatabaseTransactionMode as resolveTransactionMode,
  resolveCommunitiesExpectedDatabaseRole,
  validateCommunitiesOptimisedDatabaseConfiguration,
  type CommunitiesDatabaseTransactionMode,
  type CommunitiesOptimisedDatabaseConnection,
} from "../_shared/blondon_communities_db_config.ts";
import {
  type DatabaseErrorKind,
  type DatabaseOperationCategory,
  type DatabaseTransactionMode,
  performanceNow,
  recordCheckpointTransactionStages,
  recordDatabaseOperation,
  recordSessionVerification,
  setDatabaseTransactionMode,
} from "./performance_diagnostics.ts";

export type CommunitiesCompactObservationRpcArgsV1 = {
  timeseries_ids: number[];
  observed_ats: string[];
  values: Array<number | null>;
  statuses?: Array<string | null>;
};

export type CommunitiesLastValuesRpcArgsV1 = {
  timeseries_ids: number[];
  last_values: number[];
  last_value_ats: string[];
};

export type CommunitiesTimeseriesRow = {
  id: number;
  connector_id: number;
  station_id: number | null;
  timeseries_ref: string;
  label: string | null;
  uom: string | null;
  service_ref: string | null;
  phenomenon_id: number | null;
  observed_property_id: number | null;
  extras: unknown;
};

type DatabaseTimeseriesRow = Omit<
  CommunitiesTimeseriesRow,
  "station_id" | "phenomenon_id" | "observed_property_id"
> & {
  station_id: string | null;
  phenomenon_id: string | null;
  observed_property_id: string | null;
};

const LEGACY_DATABASE_URL_ENV = "UK_AQ_GCP_CLOUD_RUN_DATABASE_URL";
const OPTIMISED_DATABASE_URL_ENV = "UK_AQ_BLONDON_COMMUNITIES_DATABASE_URL";
const OPTIMISED_DATABASE_CA_ENV = "UK_AQ_INGESTDB_CA_BASE64";
const TRANSACTION_MODE_ENV = "BLONDON_COMMUNITIES_DB_TRANSACTION_MODE";
const EXPECTED_ROLE_ENV = "BLONDON_COMMUNITIES_DB_EXPECTED_ROLE";
const QUERY_TIMEOUT_MS = 30_000;
const STATEMENT_TIMEOUT_MS = 29_000;
const OPTIMISED_CLIENT_IDLE_TIMEOUT_MS = 5_000;
const OPTIMISED_CLIENT_MAX_LIFETIME_MS = 300_000;

export type CommunitiesOptimisedDatabaseQueryResult<Row> = { rows: Row[] };
export interface CommunitiesOptimisedDatabaseClient {
  onError(handler: (error: unknown) => void): void;
  connect(timeoutMs: number): Promise<void>;
  query<Row extends Record<string, unknown>>(
    text: string,
    values: unknown[],
    timeoutMs: number,
  ): Promise<CommunitiesOptimisedDatabaseQueryResult<Row>>;
  end(): Promise<void>;
}
export type CommunitiesOptimisedDatabaseClientFactory = (
  config: CommunitiesOptimisedDatabaseConnection,
) => CommunitiesOptimisedDatabaseClient;

type OptimisedClientState = {
  client: CommunitiesOptimisedDatabaseClient;
  scope: DatabaseScope | null;
  connected: boolean;
  verified: boolean;
  closed: boolean;
  expired: boolean;
  active: boolean;
  failure: Error | null;
  createdAt: number;
  idleTimer: ReturnType<typeof setTimeout> | null;
  lifetimeTimer: ReturnType<typeof setTimeout> | null;
  closePromise: Promise<void> | null;
};

type DatabaseScope = {
  client: ReturnType<typeof postgres> | null;
  optimisedClient: OptimisedClientState | null;
  connect: () => void;
  deadline: number;
};

const databaseScope = new AsyncLocalStorage<DatabaseScope>();

export async function withCommunitiesDatabase<T>(
  connect: () => void, deadline: number, work: () => Promise<T>,
): Promise<T> {
  return await databaseScope.run(
    {
      client: null,
      optimisedClient: null,
      connect,
      deadline,
    },
    async () => {
      try {
        return await work();
      } finally {
        await closeCommunitiesDatabaseClient();
      }
    },
  );
}

let communitiesDatabaseClient: ReturnType<typeof postgres> | null = null;
let communitiesOptimisedDatabaseClient: OptimisedClientState | null = null;
let communitiesDatabaseClosePromise: Promise<void> | null = null;
let communitiesDatabaseOperationQueue: Promise<void> = Promise.resolve();
const communitiesPostgresClosePromises = new WeakMap<object, Promise<void>>();
let optimisedDatabaseClientFactory: CommunitiesOptimisedDatabaseClientFactory | null = null;

type DatabaseOperationSlot = {
  predecessor: Promise<void>;
  started: boolean;
  waitTurn(assertActive: () => void): Promise<void>;
  release(): void;
  releaseAfterPredecessor(): void;
};

function reserveDatabaseOperationSlot(): DatabaseOperationSlot {
  const predecessor = communitiesDatabaseOperationQueue;
  let resolveSlot: () => void = () => undefined;
  const slot = new Promise<void>((resolve) => {
    resolveSlot = resolve;
  });
  communitiesDatabaseOperationQueue = predecessor.then(() => slot);
  let started = false;
  let released = false;
  let releaseScheduled = false;
  const release = () => {
    if (released) return;
    released = true;
    resolveSlot();
  };
  return {
    predecessor,
    get started() {
      return started;
    },
    async waitTurn(assertActive) {
      await predecessor;
      assertActive();
      started = true;
    },
    release,
    releaseAfterPredecessor() {
      if (released || releaseScheduled) return;
      releaseScheduled = true;
      void predecessor.then(release, release);
    },
  };
}

type PostgresOperationContext = {
  deadlineAt: number;
  cancelled: boolean;
  started: boolean;
  client: ReturnType<typeof postgres> | null;
  scope: DatabaseScope | null;
  assertActive(): void;
  remainingMs(): number;
};

async function runPostgresDatabaseOperation<T>(
  category: DatabaseOperationCategory,
  work: (context: PostgresOperationContext) => Promise<T>,
  timeoutMessage: string,
): Promise<T> {
  const diagnosticStarted = performanceNow();
  const scope = databaseScope.getStore() ?? null;
  const deadlineAt = Math.min(
    Date.now() + QUERY_TIMEOUT_MS,
    scope?.deadline ?? Number.POSITIVE_INFINITY,
  );
  const slot = reserveDatabaseOperationSlot();
  let queueMs = 0;
  let failed = false;
  let errorKind: DatabaseErrorKind = null;
  let timeoutId: ReturnType<typeof setTimeout> | undefined;
  const context: PostgresOperationContext = {
    deadlineAt,
    cancelled: false,
    started: false,
    client: null,
    scope,
    assertActive() {
      if (this.cancelled || Date.now() >= this.deadlineAt) {
        this.cancelled = true;
        throw new ClientOperationTimeoutError(timeoutMessage);
      }
    },
    remainingMs() {
      this.assertActive();
      return Math.max(1, Math.floor(this.deadlineAt - Date.now()));
    },
  };
  const operation = (async () => {
    await slot.waitTurn(() => context.assertActive());
    context.started = true;
    queueMs = performanceNow() - diagnosticStarted;
    return await work(context);
  })();
  const timeout = new Promise<never>((_resolve, reject) => {
    timeoutId = setTimeout(() => {
      context.cancelled = true;
      if (!slot.started) queueMs = performanceNow() - diagnosticStarted;
      reject(new ClientOperationTimeoutError(timeoutMessage));
      if (slot.started && context.client) {
        void closeCommunitiesDatabaseClientInstance(context.client, scope);
      }
    }, Math.max(0, deadlineAt - Date.now()));
  });

  try {
    const result = await Promise.race([operation, timeout]);
    context.assertActive();
    return result;
  } catch (error) {
    failed = true;
    errorKind = classifyDatabaseError(error);
    if (slot.started && context.client) {
      await closeCommunitiesDatabaseClientInstance(context.client, scope);
    }
    throw error;
  } finally {
    context.cancelled = context.cancelled || Date.now() >= deadlineAt;
    if (timeoutId !== undefined) clearTimeout(timeoutId);
    if (!slot.started) {
      queueMs = performanceNow() - diagnosticStarted;
      slot.releaseAfterPredecessor();
    } else {
      slot.release();
    }
    recordDatabaseOperation(
      category,
      diagnosticStarted,
      queueMs,
      failed,
      errorKind,
      "postgres.js",
    );
  }
}

export function installCommunitiesOptimisedDatabaseClientFactory(
  factory: CommunitiesOptimisedDatabaseClientFactory,
): void {
  if (optimisedDatabaseClientFactory && optimisedDatabaseClientFactory !== factory) {
    throw new Error("Communities optimised database adapter is already installed.");
  }
  optimisedDatabaseClientFactory = factory;
}

class ClientOperationTimeoutError extends Error {
  readonly code = "UK_AQ_CLIENT_TIMEOUT";

  constructor(message: string) {
    super(message);
    this.name = "ClientOperationTimeoutError";
  }
}

class CommunitiesDatabaseGuardError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "CommunitiesDatabaseGuardError";
  }
}

export function resolveCommunitiesDatabaseTransactionMode(): DatabaseTransactionMode {
  return resolveTransactionMode(Deno.env.get(TRANSACTION_MODE_ENV));
}

function resolveExpectedDatabaseRole(mode: DatabaseTransactionMode): string {
  return resolveCommunitiesExpectedDatabaseRole(
    mode,
    Deno.env.get(EXPECTED_ROLE_ENV),
  );
}

function requiredOptimisedDatabaseConnection(
  expectedRole: string,
): CommunitiesOptimisedDatabaseConnection {
  const databaseUrl = (Deno.env.get(OPTIMISED_DATABASE_URL_ENV) ?? "").trim();
  if (!databaseUrl) {
    throw new Error(`Missing required environment variable: ${OPTIMISED_DATABASE_URL_ENV}`);
  }
  return validateCommunitiesOptimisedDatabaseConfiguration({
    writeProfile: (Deno.env.get("BLONDON_COMMUNITIES_WRITE_PROFILE") ?? "").trim(),
    expectedRole,
    databaseUrl,
    supabaseUrl: (Deno.env.get("SUPABASE_URL") ?? "").trim(),
    ingestDbCaBase64: Deno.env.get(OPTIMISED_DATABASE_CA_ENV),
  });
}

function requiredDatabaseUrl(
  mode: DatabaseTransactionMode,
  expectedRole: string,
): string {
  const databaseUrlEnv = mode === "optimised"
    ? OPTIMISED_DATABASE_URL_ENV
    : LEGACY_DATABASE_URL_ENV;
  const databaseUrl = (Deno.env.get(databaseUrlEnv) ?? "").trim();
  if (!databaseUrl) {
    throw new Error(
      `Missing required environment variable: ${databaseUrlEnv}`,
    );
  }

  let parsed: URL;
  try {
    parsed = new URL(databaseUrl);
  } catch {
    throw new Error(`${databaseUrlEnv} is not a valid PostgreSQL URL.`);
  }
  if (
    !["postgres:", "postgresql:"].includes(parsed.protocol) ||
    parsed.port !== "6543"
  ) {
    throw new Error(
      `${databaseUrlEnv} must use the Shared Pooler transaction port 6543.`,
    );
  }
  if (mode === "optimised") requiredOptimisedDatabaseConnection(expectedRole);
  return databaseUrl;
}

export function validateCommunitiesDatabaseConfiguration(options: {
  writeProfile: "postgrest" | "observations" | "observations_checkpoints" | "all_database";
  timeseriesReadTransport: "postgrest" | "database";
}): DatabaseTransactionMode {
  const mode = resolveCommunitiesDatabaseTransactionMode();
  setDatabaseTransactionMode(mode);
  const expectedRole = resolveExpectedDatabaseRole(mode);
  if (mode === "optimised") {
    if (options.writeProfile !== "all_database") {
      throw new Error(
        "Optimised Communities database mode requires BLONDON_COMMUNITIES_WRITE_PROFILE=all_database.",
      );
    }
    requiredOptimisedDatabaseConnection(expectedRole);
  } else if (
    options.writeProfile !== "postgrest" ||
    options.timeseriesReadTransport === "database"
  ) {
    requiredDatabaseUrl(mode, expectedRole);
  }
  return mode;
}

function parsePostgresTimeoutMs(raw: unknown): number | null {
  if (typeof raw !== "string") {
    return null;
  }
  const trimmed = raw.trim().toLowerCase();
  if (!trimmed) {
    return null;
  }
  const match = /^([0-9]+)(ms|s|min|h|d)?$/.exec(trimmed);
  if (!match) {
    return null;
  }
  const value = Number(match[1]);
  if (!Number.isFinite(value)) {
    return null;
  }
  const unit = match[2] ?? "ms";
  const multiplier = unit === "ms"
    ? 1
    : unit === "s"
    ? 1000
    : unit === "min"
    ? 60_000
    : unit === "h"
    ? 3_600_000
    : 86_400_000;
  return value * multiplier;
}

function classifyDatabaseError(error: unknown): DatabaseErrorKind {
  if (error instanceof ClientOperationTimeoutError) {
    return "client_timeout";
  }
  if (error instanceof CommunitiesDatabaseGuardError) {
    return "guard_failure";
  }
  if (error && typeof error === "object") {
    const record = error as { code?: unknown; sqlstate?: unknown; message?: unknown };
    const code = String(record.code ?? record.sqlstate ?? "").trim().toUpperCase();
    if (code === "UK_AQ_CLIENT_TIMEOUT") {
      return "client_timeout";
    }
    if (code === "57014") {
      return "server_cancellation";
    }
  }
  return null;
}

function getCommunitiesDatabaseClient(
  mode: DatabaseTransactionMode,
  expectedRole: string,
): ReturnType<typeof postgres> {
  const scope = databaseScope.getStore();
  if (scope && Date.now() >= scope.deadline) {
    throw new Error("communities_segment_database_deadline");
  }
  const existing = scope ? scope.client : communitiesDatabaseClient;
  if (existing) {
    return existing;
  }
  const optimisedConnection = mode === "optimised"
    ? requiredOptimisedDatabaseConnection(expectedRole)
    : null;
  scope?.connect();
  const client = postgres(requiredDatabaseUrl(mode, expectedRole), {
    max: 1,
    prepare: false,
    ssl: optimisedConnection
      ? { ca: optimisedConnection.caCertificatePem, rejectUnauthorized: true }
      : scope
      ? "verify-full"
      : "require",
    connect_timeout: 10,
    idle_timeout: scope ? 0 : 5,
    max_lifetime: scope ? 0 : 300,
    fetch_types: false,
    onnotice: () => undefined,
    onclose: () => {
      // A closed legacy client is replaced on its next use.
    },
    connection: {
      application_name: "uk_aq_blondon_communities_ingest",
    },
  });
  if (scope) {
    scope.client = client;
  } else {
    communitiesDatabaseClient = client;
  }
  return client;
}

async function getCommunitiesOptimisedDatabaseClient(
  context: OptimisedOperationContext,
): Promise<OptimisedClientState> {
  const scope = databaseScope.getStore();
  if (scope && Date.now() >= scope.deadline) {
    throw new ClientOperationTimeoutError("Communities database operation deadline expired.");
  }
  let existing = scope
    ? scope.optimisedClient
    : communitiesOptimisedDatabaseClient;
  if (existing && !existing.closed && !existing.expired && !existing.failure) {
    return existing;
  }
  if (existing) {
    context.assertActive();
    await closeOptimisedClient(existing);
    context.assertActive();
    detachOptimisedClientState(existing);
    existing = null;
  }
  if (!optimisedDatabaseClientFactory) {
    throw new Error(
      "The Communities optimised database adapter is unavailable in this runtime.",
    );
  }
  const expectedRole = resolveExpectedDatabaseRole("optimised");
  const config = requiredOptimisedDatabaseConnection(expectedRole);
  scope?.connect();
  const state: OptimisedClientState = {
    client: optimisedDatabaseClientFactory(config),
    scope: scope ?? null,
    connected: false,
    verified: false,
    closed: false,
    expired: false,
    active: false,
    failure: null,
    createdAt: Date.now(),
    idleTimer: null,
    lifetimeTimer: null,
    closePromise: null,
  };
  state.client.onError((error) => {
    if (state.failure) return;
    const failure = new Error("Communities PostgreSQL connection failed.");
    const code = error && typeof error === "object"
      ? (error as { code?: unknown }).code
      : null;
    if (typeof code === "string" && /^[0-9A-Z]{5}$/.test(code)) {
      Object.assign(failure, { code });
    }
    state.failure = failure;
    state.expired = true;
    detachOptimisedClientState(state);
    void closeOptimisedClient(state);
  });
  state.lifetimeTimer = setTimeout(() => {
    state.expired = true;
    if (!state.active) void closeOptimisedClient(state);
  }, OPTIMISED_CLIENT_MAX_LIFETIME_MS);
  if (scope) scope.optimisedClient = state;
  else communitiesOptimisedDatabaseClient = state;
  return state;
}

function beginOptimisedClientActivity(state: OptimisedClientState): void {
  if (state.idleTimer !== null) {
    clearTimeout(state.idleTimer);
    state.idleTimer = null;
  }
  state.active = true;
}

function finishOptimisedClientActivity(state: OptimisedClientState): void {
  state.active = false;
  if (state.closed) return;
  if (
    state.expired ||
    Date.now() - state.createdAt >= OPTIMISED_CLIENT_MAX_LIFETIME_MS
  ) {
    state.expired = true;
    void closeOptimisedClient(state);
    return;
  }
  state.idleTimer = setTimeout(() => {
    state.expired = true;
    if (!state.active) void closeOptimisedClient(state);
  }, OPTIMISED_CLIENT_IDLE_TIMEOUT_MS);
}

async function closeCommunitiesDatabaseClient(): Promise<void> {
  const scope = databaseScope.getStore();
  if (scope) {
    const client = scope.client;
    const optimisedClient = scope.optimisedClient;
    scope.client = null;
    scope.optimisedClient = null;
    await Promise.all([
      client?.end({ timeout: 1 }).catch(() => undefined),
      optimisedClient ? closeOptimisedClient(optimisedClient) : undefined,
    ]);
    return;
  }
  if (communitiesDatabaseClosePromise) {
    await communitiesDatabaseClosePromise;
    return;
  }

  const client = communitiesDatabaseClient;
  const optimisedClient = communitiesOptimisedDatabaseClient;
  communitiesDatabaseClient = null;
  communitiesOptimisedDatabaseClient = null;
  if (!client && !optimisedClient) {
    return;
  }

  communitiesDatabaseClosePromise = Promise.all([
    client?.end({ timeout: 1 }).catch(() => undefined),
    optimisedClient ? closeOptimisedClient(optimisedClient) : undefined,
  ]).then(() => undefined).finally(() => {
    communitiesDatabaseClosePromise = null;
  });
  await communitiesDatabaseClosePromise;
}

async function closeCommunitiesDatabaseClientInstance(
  client: ReturnType<typeof postgres>,
  scope: DatabaseScope | null,
): Promise<void> {
  if (scope?.client === client) scope.client = null;
  if (communitiesDatabaseClient === client) communitiesDatabaseClient = null;
  const existing = communitiesPostgresClosePromises.get(client as object);
  if (existing) {
    await existing;
    return;
  }
  const closing = client.end({ timeout: 1 }).catch(() => undefined);
  communitiesPostgresClosePromises.set(client as object, closing);
  await closing;
}

function detachOptimisedClientState(state: OptimisedClientState): void {
  if (state.scope?.optimisedClient === state) state.scope.optimisedClient = null;
  if (communitiesOptimisedDatabaseClient === state) {
    communitiesOptimisedDatabaseClient = null;
  }
}

async function closeOptimisedClient(state: OptimisedClientState): Promise<void> {
  if (state.closePromise) {
    await state.closePromise;
    return;
  }
  if (state.closed) return;
  state.closed = true;
  if (state.idleTimer !== null) {
    clearTimeout(state.idleTimer);
    state.idleTimer = null;
  }
  if (state.lifetimeTimer !== null) {
    clearTimeout(state.lifetimeTimer);
    state.lifetimeTimer = null;
  }
  let timeoutId: ReturnType<typeof setTimeout> | undefined;
  const boundedEnd = new Promise<void>((resolve) => {
    timeoutId = setTimeout(resolve, 1_000);
  });
  state.closePromise = Promise.race([
    state.client.end().catch(() => undefined),
    boundedEnd,
  ]).then(() => {
    if (timeoutId !== undefined) clearTimeout(timeoutId);
  });
  await state.closePromise;
}

type OptimisedOperationContext = {
  deadlineAt: number;
  cancelled: boolean;
  started: boolean;
  clientState: OptimisedClientState | null;
  assertActive(): void;
  remainingMs(): number;
};

async function runOptimisedOperation<T>(
  category: Exclude<DatabaseOperationCategory, "timeseries_references">,
  work: (context: OptimisedOperationContext) => Promise<T>,
): Promise<T> {
  const diagnosticStarted = performanceNow();
  const scope = databaseScope.getStore();
  const deadlineAt = Math.min(
    Date.now() + QUERY_TIMEOUT_MS,
    scope?.deadline ?? Number.POSITIVE_INFINITY,
  );
  let queueMs = 0;
  let failed = false;
  let errorKind: DatabaseErrorKind = null;
  let timeoutId: ReturnType<typeof setTimeout> | undefined;
  const slot = reserveDatabaseOperationSlot();

  const context: OptimisedOperationContext = {
    deadlineAt,
    cancelled: false,
    started: false,
    clientState: null,
    assertActive() {
      if (this.clientState?.failure) throw this.clientState.failure;
      if (this.cancelled || Date.now() >= this.deadlineAt) {
        this.cancelled = true;
        throw new ClientOperationTimeoutError(
          "Communities database client operation exceeded its 30-second deadline.",
        );
      }
    },
    remainingMs() {
      this.assertActive();
      return Math.max(1, Math.floor(this.deadlineAt - Date.now()));
    },
  };
  const timeout = new Promise<never>((_resolve, reject) => {
    timeoutId = setTimeout(() => {
      context.cancelled = true;
      if (!context.started) queueMs = performanceNow() - diagnosticStarted;
      reject(new ClientOperationTimeoutError(
        "Communities database client operation exceeded its 30-second deadline.",
      ));
      if (context.started && context.clientState) {
        detachOptimisedClientState(context.clientState);
        void closeOptimisedClient(context.clientState);
      }
    }, Math.max(0, deadlineAt - Date.now()));
  });
  const operation = (async () => {
    await slot.waitTurn(() => context.assertActive());
    context.started = true;
    queueMs = performanceNow() - diagnosticStarted;
    return await work(context);
  })();

  try {
    const result = await Promise.race([operation, timeout]);
    context.assertActive();
    return result;
  } catch (error) {
    failed = true;
    errorKind = classifyDatabaseError(error);
    if (context.started) {
      if (context.clientState) {
        detachOptimisedClientState(context.clientState);
        await closeOptimisedClient(context.clientState);
      }
    }
    throw error;
  } finally {
    context.cancelled = context.cancelled || Date.now() >= deadlineAt;
    if (!context.started) queueMs = performanceNow() - diagnosticStarted;
    if (timeoutId !== undefined) clearTimeout(timeoutId);
    if (slot.started) slot.release();
    else slot.releaseAfterPredecessor();
    recordDatabaseOperation(
      category,
      diagnosticStarted,
      queueMs,
      failed,
      errorKind,
      "node-postgres",
    );
  }
}

async function ensureOptimisedSessionVerified(
  state: OptimisedClientState,
  expectedRole: string,
  context: OptimisedOperationContext,
): Promise<void> {
  if (state.verified) return;
  const verifyStarted = performanceNow();
  let verifyFailed = false;
  try {
    context.assertActive();
    if (!state.connected) {
      await state.client.connect(context.remainingMs());
      context.assertActive();
      state.connected = true;
    }
    const result = await state.client.query<{
      current_user: string;
      statement_timeout: string;
    }>(
      "select current_user::text as current_user, pg_catalog.current_setting('statement_timeout', true)::text as statement_timeout where $1::text is not null",
      [expectedRole],
      context.remainingMs(),
    );
    context.assertActive();
    const row = result.rows[0];
    if (result.rows.length !== 1 || !row) {
      throw new Error("Communities database session verification returned no row.");
    }
    if (row.current_user !== expectedRole) {
      throw new Error(
        `Communities database authenticated role mismatch: expected ${expectedRole}, got ${row.current_user}.`,
      );
    }
    const timeoutMs = parsePostgresTimeoutMs(row.statement_timeout);
    if (timeoutMs !== STATEMENT_TIMEOUT_MS) {
      throw new Error(
        `Communities database effective statement_timeout invalid: expected ${STATEMENT_TIMEOUT_MS}ms, got ${row.statement_timeout ?? "<unset>"}.`,
      );
    }
    state.verified = true;
  } catch (error) {
    verifyFailed = true;
    throw error;
  } finally {
    recordSessionVerification(verifyStarted, verifyFailed);
  }
}

function guardedOptimisedStatement(callExpression: string): string {
  return `with role_timeout_guard as materialized (
    select current_user::text = $1::text
      and case
        when pg_catalog.pg_input_is_valid(
          pg_catalog.current_setting('statement_timeout', true), 'interval'
        )
        then pg_catalog.current_setting('statement_timeout', true)::interval = interval '29 seconds'
        else false
      end as guard_ok
  )
  select guard.guard_ok,
    case when guard.guard_ok then ${callExpression} else null::integer end as result
  from role_timeout_guard guard`;
}

async function runOptimisedRpc<T>(
  category: Exclude<DatabaseOperationCategory, "timeseries_references">,
  callExpression: string,
  values: unknown[],
  expectedRole: string,
  readResult: (rows: Array<Record<string, unknown>>) => T,
): Promise<T> {
  return await runOptimisedOperation(category, async (context) => {
    const state = await getCommunitiesOptimisedDatabaseClient(context);
    context.clientState = state;
    beginOptimisedClientActivity(state);
    try {
      await ensureOptimisedSessionVerified(state, expectedRole, context);
      context.assertActive();
      const result = await state.client.query<Record<string, unknown>>(
        guardedOptimisedStatement(callExpression),
        [expectedRole, ...values],
        context.remainingMs(),
      );
      context.assertActive();
      if (result.rows.length !== 1 || !result.rows[0]) {
        throw new Error("Communities database guarded RPC returned a malformed result row.");
      }
      const row = result.rows[0];
      if (typeof row.guard_ok !== "boolean") {
        throw new Error("Communities database guarded RPC omitted its boolean guard result.");
      }
      if (!row.guard_ok) {
        throw new CommunitiesDatabaseGuardError(
          "Communities database authenticated role or statement timeout guard failed.",
        );
      }
      if (!Object.hasOwn(row, "result") || row.result === null || row.result === undefined) {
        throw new Error("Communities database guarded RPC returned no usable result.");
      }
      return readResult(result.rows);
    } finally {
      finishOptimisedClientActivity(state);
    }
  });
}

function requiredInteger(value: unknown): number {
  if (
    (typeof value !== "number" && typeof value !== "string") ||
    (typeof value === "string" && !value.trim())
  ) {
    throw new Error(
      "Communities database observation upsert returned no usable row count.",
    );
  }
  const parsed = Number(value);
  if (!Number.isInteger(parsed)) {
    throw new Error(
      "Communities database observation upsert returned no usable row count.",
    );
  }
  return parsed;
}

function postgresArrayLiteral(
  values: ReadonlyArray<string | number | null>,
): string {
  return `{${
    values.map((value) => {
      if (
        value === null ||
        (typeof value === "number" && !Number.isFinite(value))
      ) {
        return "NULL";
      }
      const escaped = String(value)
        .replaceAll("\\", "\\\\")
        .replaceAll('"', '\\"');
      return `"${escaped}"`;
    }).join(",")
  }}`;
}

export async function readCommunitiesTimeseriesReferencesViaDatabase(
  connectorId: number,
  refs: string[],
): Promise<CommunitiesTimeseriesRow[]> {
  const mode = resolveCommunitiesDatabaseTransactionMode();
  setDatabaseTransactionMode(mode);
  const expectedRole = resolveExpectedDatabaseRole(mode);
  const rows = await runPostgresDatabaseOperation(
    "timeseries_references",
    async (context) => {
      context.assertActive();
      const sql = getCommunitiesDatabaseClient(mode, expectedRole);
      context.client = sql;
      context.assertActive();
      return await sql.begin("read only", async (transaction) => {
        context.assertActive();
        await transaction.unsafe(
          `set local statement_timeout = '${STATEMENT_TIMEOUT_MS}ms'`,
        );
        context.assertActive();
        if (mode === "optimised") {
          const verifyStarted = performanceNow();
          let verifyFailed = false;
          try {
            const verified = await transaction<{
              current_user: string;
              statement_timeout: string;
            }[]>`
              select current_user::text as current_user,
                pg_catalog.current_setting('statement_timeout', true)::text as statement_timeout
            `;
            context.assertActive();
            const row = verified[0];
            if (
              verified.length !== 1 || !row || row.current_user !== expectedRole
            ) {
              throw new Error("Communities database authenticated role verification failed.");
            }
            if (parsePostgresTimeoutMs(row.statement_timeout) !== STATEMENT_TIMEOUT_MS) {
              throw new Error("Communities database statement timeout verification failed.");
            }
          } catch (error) {
            verifyFailed = true;
            throw error;
          } finally {
            recordSessionVerification(verifyStarted, verifyFailed);
          }
        }
        context.assertActive();
        return await transaction<DatabaseTimeseriesRow[]>`
          select *
          from uk_aq_public.uk_aq_rpc_timeseries_reference_read_v1(
            ${connectorId}::integer, ${postgresArrayLiteral(refs)}::text[]
          )
        `;
      });
    },
    "Communities timeseries reference database operation exceeded its 30-second deadline.",
  );
  // postgres.js returns bigint as text. Match the previous JSON numbers and nulls.
  return rows.map((row) => ({
    ...row,
    station_id: row.station_id === null ? null : Number(row.station_id),
    phenomenon_id: row.phenomenon_id === null ? null : Number(row.phenomenon_id),
    observed_property_id: row.observed_property_id === null
      ? null
      : Number(row.observed_property_id),
  }));
}

export async function upsertCommunitiesObservationsViaDatabase(
  args: CommunitiesCompactObservationRpcArgsV1,
): Promise<number> {
  const mode = resolveCommunitiesDatabaseTransactionMode();
  setDatabaseTransactionMode(mode);
  const expectedRole = resolveExpectedDatabaseRole(mode);
  if (mode === "optimised") {
    return await runOptimisedRpc(
      "observations",
      "(select observations_upserted\n" +
        "     from uk_aq_public.uk_aq_rpc_observations_compact_upsert_v1(\n" +
        "       $2::integer[], $3::timestamptz[], $4::double precision[], $5::text[]\n" +
        "     ))",
      [
        args.timeseries_ids,
        args.observed_ats,
        args.values,
        args.statuses === undefined ? null : args.statuses,
      ],
      expectedRole,
      (rows) => {
        if (rows.length !== 1) {
          throw new Error(
            "Communities database observation upsert returned no usable row count.",
          );
        }
        return requiredInteger(rows[0].result);
      },
    );
  }

  return await runPostgresDatabaseOperation(
    "observations",
    async (context) => {
      context.assertActive();
      const sql = getCommunitiesDatabaseClient(mode, expectedRole);
      context.client = sql;
      const statuses = args.statuses === undefined
        ? null
        : postgresArrayLiteral(args.statuses);
      context.assertActive();
      const rows = await sql.begin(async (transaction) => {
        context.assertActive();
        await transaction.unsafe(
          `set local statement_timeout = '${STATEMENT_TIMEOUT_MS}ms'`,
        );
        context.assertActive();
        return await transaction<Array<{ observations_upserted: number }>>`
          select observations_upserted
          from uk_aq_public.uk_aq_rpc_observations_compact_upsert_v1(
            ${postgresArrayLiteral(args.timeseries_ids)}::integer[],
            ${postgresArrayLiteral(args.observed_ats)}::timestamptz[],
            ${postgresArrayLiteral(args.values)}::double precision[],
            ${statuses}::text[]
          )
        `;
      });
      context.assertActive();
      if (rows.length !== 1) {
        throw new Error(
          "Communities database observation upsert returned no usable row count.",
        );
      }
      return requiredInteger(rows[0].observations_upserted);
    },
    "Communities database observation request timed out; commit outcome is uncertain.",
  );
}

export async function updateCommunitiesLastValuesViaDatabase(
  args: CommunitiesLastValuesRpcArgsV1,
): Promise<number> {
  const mode = resolveCommunitiesDatabaseTransactionMode();
  setDatabaseTransactionMode(mode);
  const expectedRole = resolveExpectedDatabaseRole(mode);
  if (mode === "optimised") {
    return await runOptimisedRpc(
      "latest_values",
      "(select timeseries_updated\n" +
        "     from uk_aq_public.uk_aq_rpc_timeseries_last_values_compact_update_v1(\n" +
        "       $2::integer[], $3::double precision[], $4::timestamptz[]\n" +
        "     ))",
      [args.timeseries_ids, args.last_values, args.last_value_ats],
      expectedRole,
      (rows) => {
        const rawCount = rows[0]?.result;
        const count = Number(rawCount);
        if (
          rows.length !== 1 || rawCount === null || rawCount === undefined ||
          (typeof rawCount === "string" && !rawCount.trim()) ||
          !Number.isInteger(count) || count < 0
        ) {
          throw new Error(
            "Communities latest-value database write returned an unexpected row count.",
          );
        }
        return count;
      },
    );
  }

  return await runPostgresDatabaseOperation(
    "latest_values",
    async (context) => {
      context.assertActive();
      const sql = getCommunitiesDatabaseClient(mode, expectedRole);
      context.client = sql;
      context.assertActive();
      const rows = await sql.begin(async (transaction) => {
        context.assertActive();
        await transaction.unsafe(
          `set local statement_timeout = '${STATEMENT_TIMEOUT_MS}ms'`,
        );
        context.assertActive();
        return await transaction<Array<{ timeseries_updated: number }>>`
          select timeseries_updated
          from uk_aq_public.uk_aq_rpc_timeseries_last_values_compact_update_v1(
            ${postgresArrayLiteral(args.timeseries_ids)}::integer[],
            ${postgresArrayLiteral(args.last_values)}::double precision[],
            ${postgresArrayLiteral(args.last_value_ats)}::timestamptz[]
          )
        `;
      });
      context.assertActive();
      const rawCount: unknown = rows[0]?.timeseries_updated;
      const count = Number(rawCount);
      if (
        rows.length !== 1 || rawCount === null || rawCount === undefined ||
        (typeof rawCount === "string" && !rawCount.trim()) ||
        !Number.isInteger(count) || count < 0
      ) {
        throw new Error(
          "Communities latest-value database write returned an unexpected row count.",
        );
      }
      return count;
    },
    "Communities latest-value database request timed out; commit outcome is uncertain.",
  );
}

type CheckpointOperation = "station" | "timeseries";

function stringifyOptimisedCheckpointPayload(
  operation: CheckpointOperation,
  payload: Record<string, unknown> | Record<string, unknown>[],
): string {
  if (operation === "station") {
    if (
      !Array.isArray(payload) ||
      payload.some((row) => !row || typeof row !== "object" || Array.isArray(row))
    ) {
      throw new TypeError("Communities station checkpoint payload must be an array of objects.");
    }
  } else if (
    !payload || typeof payload !== "object" || Array.isArray(payload)
  ) {
    throw new TypeError("Communities timeseries checkpoint payload must be an object.");
  }
  const json = JSON.stringify(payload);
  if (typeof json !== "string") {
    throw new TypeError("Communities checkpoint payload could not be encoded as JSON.");
  }
  return json;
}

function checkpointTimingNow(): number {
  try {
    return performanceNow();
  } catch {
    return NaN;
  }
}

async function upsertCommunitiesCheckpointViaDatabase(
  operation: CheckpointOperation,
  payload: Record<string, unknown> | Record<string, unknown>[],
  expectedCount: number,
): Promise<number> {
  const mode = resolveCommunitiesDatabaseTransactionMode();
  setDatabaseTransactionMode(mode);
  const expectedRole = resolveExpectedDatabaseRole(mode);
  const category = operation === "station" ? "station_checkpoints" : "species_checkpoints";
  if (mode === "optimised") {
    const functionName = operation === "station"
      ? "uk_aq_rpc_blondon_communities_station_checkpoint_upsert_v1"
      : "uk_aq_rpc_blondon_communities_timeseries_checkpoint_upsert_v1";
    return await runOptimisedRpc(
      category,
      `uk_aq_public.${functionName}($2::jsonb)`,
      [stringifyOptimisedCheckpointPayload(operation, payload)],
      expectedRole,
      (rows) => {
        if (rows.length !== 1) {
          throw new Error(
            `Communities ${operation} checkpoint database write returned an unexpected row count.`,
          );
        }
        const count = requiredInteger(rows[0].result);
        if (count !== expectedCount) {
          throw new Error(
            `Communities ${operation} checkpoint database write returned an unexpected row count.`,
          );
        }
        return count;
      },
    );
  }

  return await runPostgresDatabaseOperation(
    category,
    async (context) => {
      context.assertActive();
      const sql = getCommunitiesDatabaseClient(mode, expectedRole);
      context.client = sql;
      context.assertActive();
      let callbackEntered = NaN;
      let setLocalCompleted = NaN;
      let rpcCompleted = NaN;
      const transactionStarted = checkpointTimingNow();
      const rows = await sql.begin(async (transaction) => {
        context.assertActive();
        callbackEntered = checkpointTimingNow();
        await transaction.unsafe(
          `set local statement_timeout = '${STATEMENT_TIMEOUT_MS}ms'`,
        );
        context.assertActive();
        setLocalCompleted = checkpointTimingNow();
        const jsonPayload = payload as Parameters<typeof transaction.json>[0];
        const result = operation === "station"
          ? await transaction<Array<{ checkpoint_rows_upserted: number }>>`
            select uk_aq_public.uk_aq_rpc_blondon_communities_station_checkpoint_upsert_v1(
              ${transaction.json(jsonPayload)}::jsonb
            ) as checkpoint_rows_upserted
          `
          : await transaction<Array<{ checkpoint_rows_upserted: number }>>`
            select uk_aq_public.uk_aq_rpc_blondon_communities_timeseries_checkpoint_upsert_v1(
              ${transaction.json(jsonPayload)}::jsonb
            ) as checkpoint_rows_upserted
          `;
        rpcCompleted = checkpointTimingNow();
        return result;
      });
      context.assertActive();
      const transactionCompleted = checkpointTimingNow();
      const count = Number(rows[0]?.checkpoint_rows_upserted);
      if (
        rows.length !== 1 || !Number.isInteger(count) || count !== expectedCount
      ) {
        throw new Error(
          `Communities ${operation} checkpoint database write returned an unexpected row count.`,
        );
      }
      recordCheckpointTransactionStages(
        category,
        setLocalCompleted - callbackEntered,
        rpcCompleted - setLocalCompleted,
        (callbackEntered - transactionStarted) + (transactionCompleted - rpcCompleted),
      );
      return count;
    },
    `Communities ${operation} checkpoint database request timed out; commit outcome is uncertain.`,
  );
}

export async function upsertCommunitiesStationCheckpointsViaDatabase(
  rows: Record<string, unknown>[],
): Promise<number> {
  return await upsertCommunitiesCheckpointViaDatabase(
    "station",
    rows,
    rows.length,
  );
}

export async function upsertCommunitiesSpeciesCheckpointViaDatabase(
  row: Record<string, unknown>,
): Promise<void> {
  await upsertCommunitiesCheckpointViaDatabase("timeseries", row, 1);
}
