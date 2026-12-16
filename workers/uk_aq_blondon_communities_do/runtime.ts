import { env } from "cloudflare:workers";
import { AsyncLocalStorage } from "node:async_hooks";

// Inject only the Deno environment lookup used by the shared connector modules.
// Binding values stay in this isolate and the compiled bundle contains no values.
export const Deno = { env: { get: setting } };

export function setting(name: string): string | undefined {
  const value = (env as Record<string, unknown>)[name];
  return typeof value === "string" ? value : undefined;
}

export function required(name: string): string {
  const value = setting(name)?.trim();
  if (!value) throw new Error(`missing_${name}`);
  return value;
}

export function httpsSetting(name: string): URL {
  try {
    const url = new URL(required(name));
    if (url.protocol === "https:" && !url.username && !url.password &&
      !url.search && !url.hash && (!url.port || url.port === "443")) return url;
  } catch {
    // Do not include the rejected input or the native exception.
  }
  throw new Error(`invalid_${name}`);
}

const MAX_REQUESTS = 46;
const MAX_RESPONSE_BYTES = 2 * 1024 * 1024;
const MAX_TOTAL_BYTES = 8 * 1024 * 1024;
const ALLOWED_ORIGINS = [
  "https://api.dropbox.com", "https://content.dropboxapi.com",
  "https://oauth2.googleapis.com", "https://pubsub.googleapis.com",
];
const ORIGIN_SETTINGS = [
  "SUPABASE_URL", "BLONDON_COMMUNITIES_BASE_URL", "OBS_AQIDB_SUPABASE_URL",
  "UK_AQ_SERVICE_EGRESS_METRICS_SUPABASE_URL",
];

type Budget = { deadline: number; count: number; bytes: number; allowed: Set<string>; exhausted: boolean };
const current = new AsyncLocalStorage<Budget>();

export async function withSegmentBudget<T>(
  deadline: number,
  run: (budget: Budget) => Promise<T>,
): Promise<T> {
  const allowed = new Set(ALLOWED_ORIGINS);
  for (const key of ORIGIN_SETTINGS) {
    if (setting(key)) allowed.add(httpsSetting(key).origin);
  }
  const budget = { deadline, count: 0, bytes: 0, allowed, exhausted: false };
  return await current.run(budget, () => run(budget));
}

function charge(budget: Budget, cost: number): number {
  const remaining = budget.deadline - Date.now();
  if (remaining <= 0 || budget.count + cost > MAX_REQUESTS) {
    budget.exhausted = true;
    throw new Error("communities_segment_budget_exhausted");
  }
  budget.count += cost;
  return remaining;
}

export function chargeDatabaseConnection(): void {
  // Reserve for the TCP socket and TLS upgrade. One socket is active at a time.
  const budget = current.getStore();
  if (!budget) throw new Error("communities_segment_budget_missing");
  charge(budget, 2);
}

// esbuild injects this into the shared source graph, including Pub/Sub and metrics.
export async function fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
  const budget = current.getStore();
  if (!budget) throw new Error("communities_segment_budget_missing");
  const url = new URL(input instanceof Request ? input.url : input);
  if (!budget.allowed.has(url.origin) || url.username || url.password) {
    throw new Error("communities_destination_not_configured");
  }
  const remaining = charge(budget, 1);
  const signals = [AbortSignal.timeout(Math.min(30_000, remaining))];
  const callerSignal = init?.signal ?? (input instanceof Request ? input.signal : null);
  if (callerSignal) signals.push(callerSignal);
  let response: Response;
  try {
    response = await globalThis.fetch(input, {
      ...init,
      redirect: "error",
      signal: AbortSignal.any(signals),
    });
  } catch {
    throw new Error("communities_external_request_failed");
  }
  if (!response.body) return response;

  let received = 0;
  const body = response.body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, controller) {
      received += chunk.byteLength;
      budget.bytes += chunk.byteLength;
      if (received > MAX_RESPONSE_BYTES || budget.bytes > MAX_TOTAL_BYTES) {
        budget.exhausted = true;
        throw new Error("communities_response_budget_exhausted");
      }
      controller.enqueue(chunk);
    },
  }));
  return new Response(body, {
    headers: response.headers,
    status: response.status,
    statusText: response.statusText,
  });
}
