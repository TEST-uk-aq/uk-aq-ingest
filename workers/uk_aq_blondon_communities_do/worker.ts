import { DurableObject } from "cloudflare:workers";
import { withCommunitiesDatabase } from "../../supabase/functions/ingest_breathelondon/breathelondon_database.ts";
import { configureServiceEgressMetrics, flushServiceEgressMetrics } from "../../supabase/functions/_shared/service_egress_metrics.ts";
import { googlePublisher } from "./google.ts";
import { chargeDatabaseConnection, withSegmentBudget } from "./runtime.ts";
import {
  CONNECTOR, SEGMENT_STATIONS, WATCHDOG_MS, claim, configuration, connector, due,
  existingReceipt, finishClaim, insertReceipt, ownsClaim, selectPlan, type Plan,
} from "./run.ts";

type Owner = "paused" | "cloud_run" | "durable_object";
type Phase = "prepare" | "claiming" | "planning" | "ready" | "working" | "finish" | "reporting_failed";
type Fields = Record<string, unknown>;

const COUNT_FIELDS = [
  "stations_selected", "stations_processed", "observations_upserted", "timeseries_updated",
  "series_polled", "checkpoints_upserted", "species_failures", "observations_rows_input",
  "observations_rows_prepared", "observations_rows_deduped_prewrite", "observs_rows_prepared",
  "observs_rows_deduped_prewrite", "observs_written", "observs_receipts_upserted",
  "observs_enqueued", "observs_flushes", "source_windows_requested", "reference_repair_attempts",
  "missing_refs_repaired", "isolated_station_count",
] as const;

type Counts = Partial<Record<typeof COUNT_FIELDS[number], number>>;
interface Run {
  id: string;
  epoch: number;
  start: number;
  deadline: number;
  phase: Phase;
  connectorId: number | null;
  plan?: Plan;
  offset: number;
  counts: Counts;
  diagnostics?: Fields;
  lastObserved: string | null;
  partial: boolean;
  reason: string | null;
  end?: string;
  receiptAttempted?: boolean;
  failureReportAttempted?: boolean;
  uncertainUntil?: number;
  reportingFrom?: "claiming" | "finish";
  retries: number;
  maxRequests: number;
}
interface State {
  owner: Owner;
  epoch: number;
  run?: Run;
  lastSlot?: number;
  last?: { id: string; status: string; reason: string; end: string };
}
interface Env {
  COMMUNITIES: DurableObjectNamespace<CommunitiesIngest>;
}

const STORAGE_KEY = "communities-v1";
const STATION_SEGMENT_MS = 45_000;
const MAX_RETRIES = 3;

function safeFailure(error: unknown): string {
  const message = error instanceof Error ? error.message : "";
  return /^(?:invalid_|missing_|communities_|duplicate_communities_)[a-zA-Z0-9_]{1,100}$/.test(message)
    ? message
    : "communities_segment_failed";
}

function mergeDiagnostics(target: Fields, values: Fields): void {
  for (const [key, value] of Object.entries(values)) {
    if (typeof value === "number" && Number.isFinite(value)) {
      const previous = Number(target[key] ?? 0);
      target[key] = key === "max_ms" ? Math.max(previous, value) : previous + value;
    } else if (value && typeof value === "object" && !Array.isArray(value)) {
      const branch = (target[key] ??= {}) as Fields;
      mergeDiagnostics(branch, value as Fields);
    } else if (typeof value === "boolean") {
      target[key] = Boolean(target[key]) || value;
    } else if (key === "runtime_budget_phase" && typeof value === "string") {
      target[key] = value;
    }
  }
}

export class CommunitiesIngest extends DurableObject<Env> {
  private busy = false;
  private publisher?: () => Promise<string>;

  private async read(): Promise<State> {
    return await this.ctx.storage.get<State>(STORAGE_KEY) ?? { owner: "paused", epoch: 0 };
  }

  private async save(state: State, wake?: number): Promise<void> {
    await this.ctx.storage.transaction(async (txn) => {
      await txn.put(STORAGE_KEY, state);
      if (wake !== undefined) await txn.setAlarm(wake);
      else await txn.deleteAlarm();
    });
  }

  async status(): Promise<Response> {
    const state = await this.read();
    return Response.json({
      owner: state.owner,
      epoch: state.epoch,
      in_flight: this.busy || Boolean(state.run && state.run.phase !== "reporting_failed"),
      run: state.run ? {
        id: state.run.id, start: new Date(state.run.start).toISOString(), phase: state.run.phase,
        stations_completed: state.run.offset, stations_planned: state.run.plan?.refs.length ?? null,
        connector_id: state.run.connectorId, receipt_attempted: state.run.receiptAttempted ?? false,
        end: state.run.end ?? null, unsettled_until: state.run.uncertainUntil ?? null,
      } : null,
      last: state.last ?? null,
    });
  }

  async control(action: string, expectedEpoch: number): Promise<Response> {
    if (this.busy) return Response.json({ error: "owner_busy" }, { status: 409 });
    this.busy = true;
    try {
      const state = await this.read();
      if (state.epoch !== expectedEpoch) return Response.json({ error: "stale_epoch" }, { status: 409 });
      if (action === "pause") {
        if (state.owner === "paused") return Response.json({ owner: state.owner, epoch: state.epoch });
        // Transfer the existing run into drain under the new epoch.
        state.owner = "paused";
        state.epoch += 1;
        if (state.run) state.run.epoch = state.epoch;
      } else if (action === "reconcile") {
        if (state.owner !== "paused" || state.run?.phase !== "reporting_failed" || !state.run.reportingFrom) {
          return Response.json({ error: "paused_reporting_failure_required" }, { status: 409 });
        }
        state.run.phase = state.run.reportingFrom;
        state.run.retries = 0;
      } else if (action === "cloud_run" || action === "durable_object") {
        if (state.owner !== "paused" || state.run) {
          return Response.json({ error: "pause_and_drain_required" }, { status: 409 });
        }
        if (action === "durable_object") {
          const config = configuration();
          if (config.mode === "pubsub_only") this.publisher = googlePublisher();
        }
        state.epoch += 1;
        state.owner = action;
      } else {
        return Response.json({ error: "invalid_owner_operation" }, { status: 400 });
      }
      const run = state.run;
      await this.save(state, run && run.phase !== "reporting_failed"
        ? Math.max(Date.now() + 1, run.uncertainUntil ?? 0)
        : undefined);
      return Response.json({ owner: state.owner, epoch: state.epoch });
    } catch (error) {
      return Response.json({ error: safeFailure(error) }, { status: 503 });
    } finally {
      this.busy = false;
    }
  }

  async admit(scheduled: boolean, slot?: number): Promise<Response> {
    if (this.busy) return Response.json({ result: "in_flight" });
    this.busy = true;
    try {
      const state = await this.read();
      if (state.owner === "cloud_run") {
        return Response.json({ result: scheduled ? "cloud_run" : "cloud_run_owner" });
      }
      if (state.owner !== "durable_object") return Response.json({ result: "paused" });
      if (state.run) {
        return state.run.phase === "reporting_failed"
          ? Response.json({ error: "reporting_failed" }, { status: 503 })
          : Response.json({ result: "in_flight" });
      }
      if (scheduled && (!Number.isFinite(slot) || slot! <= (state.lastSlot ?? 0))) {
        return Response.json({ result: "duplicate_or_invalid_slot" });
      }
      const config = configuration();
      if (config.mode === "pubsub_only") this.publisher ??= googlePublisher();
      const start = Date.now();
      state.run = {
        id: crypto.randomUUID(), epoch: state.epoch, start, deadline: start + config.runSeconds * 1000,
        phase: "prepare", connectorId: null, offset: 0, counts: {}, lastObserved: null,
        partial: false, reason: null, retries: 0, maxRequests: 0,
      };
      if (scheduled) state.lastSlot = slot;
      await this.save(state, Date.now() + 1);
      return Response.json({ result: "accepted", run_id: state.run.id }, { status: 202 });
    } catch (error) {
      return Response.json({ error: safeFailure(error) }, { status: 503 });
    } finally {
      this.busy = false;
    }
  }

  async alarm(): Promise<void> {
    if (this.busy) {
      // Another event still owns the object. A kick may safely arrive again.
      if (!await this.ctx.storage.getAlarm()) await this.ctx.storage.setAlarm(Date.now() + 1000);
      return;
    }
    this.busy = true;
    try {
      const state = await this.read();
      const run = state.run;
      if (!run || run.epoch !== state.epoch || state.owner === "cloud_run" ||
        run.phase === "reporting_failed") return;

      if (run.uncertainUntil && Date.now() < run.uncertainUntil) {
        await this.save(state, run.uncertainUntil);
        return;
      }
      run.uncertainUntil = undefined;

      // Arm recovery before I/O. If the isolate dies during a write, the next
      // alarm sees the persisted phase and reconciles or stops that logical run.
      await this.save(state, Date.now() + WATCHDOG_MS);
      try {
        await withSegmentBudget(Date.now() + STATION_SEGMENT_MS, async (budget) => {
          configureServiceEgressMetrics("ingest.blondon_communities");
          try {
            await this.step(state, run, budget);
          } finally {
            await flushServiceEgressMetrics();
          }
        });
      } catch (error) {
        await this.recover(state, run, safeFailure(error));
      }
    } finally {
      this.busy = false;
    }
  }

  private async step(state: State, run: Run, budget: { deadline: number; count: number; exhausted: boolean }): Promise<void> {
    if (run.phase === "finish") return await this.finish(state, run);
    if (run.phase === "working") {
      return await this.stop(state, run, "interrupted_segment");
    }
    if (run.phase === "prepare") {
      if (Date.now() + 11_000 >= run.deadline) return await this.complete(state, run, "failed", "runtime_budget_exceeded");
      const config = configuration();
      const row = await connector();
      const reason = due(row, run.start, config);
      if (reason) return await this.complete(state, run, "skipped", reason);
      run.connectorId = row.id;
      run.phase = "claiming";
      run.uncertainUntil = Date.now() + WATCHDOG_MS;
      await this.save(state, run.uncertainUntil);
      if (await claim(run.start, config.claimMinutes) !== row.id) {
        return await this.complete(state, run, "skipped", "claim_not_acquired");
      }
      run.uncertainUntil = undefined;
      run.phase = "planning";
      return await this.save(state, Date.now() + 1);
    }

    const row = await connector();
    if (!ownsClaim(row, run.connectorId!, run.start)) {
      if (run.phase === "claiming") return await this.complete(state, run, "skipped", "claim_not_acquired");
      throw new Error("communities_claim_lost");
    }
    if (!row.poll_enabled) return await this.stop(state, run, "poll_disabled");
    if (Date.now() + 11_000 >= run.deadline) return await this.stop(state, run, "runtime_budget_exceeded");
    if (run.phase === "claiming" || run.phase === "planning") {
      run.plan = await selectPlan(row, configuration());
      run.phase = run.plan.refs.length > 0 ? "ready" : "finish";
      run.retries = 0;
      return await this.save(state, Date.now() + 1);
    }

    const plan = run.plan!;
    const refs = plan.refs.slice(run.offset, run.offset + SEGMENT_STATIONS);
    if (!refs.length) return await this.stop(state, run, "empty_continuation");
    // Persist intent before source requests and canonical writes. The durable
    // cursor advances only after every mutation in this segment has settled.
    run.phase = "working";
    run.uncertainUntil = Date.now() + WATCHDOG_MS;
    await this.save(state, run.uncertainUntil);
    const config = configuration();
    const { handleCommunitiesRequest } = await import("../../supabase/functions/ingest_breathelondon/ingest.ts");
    const response = await withCommunitiesDatabase(chargeDatabaseConnection,
      Math.min(run.deadline, budget.deadline), () =>
      handleCommunitiesRequest(new Request("https://communities.internal/segment", {
        method: "POST",
        body: JSON.stringify({ ...plan.options, limit: refs.length, station_refs: refs }),
      }), {
        runStartedAt: run.start,
        deadline: Math.min(run.deadline, budget.deadline),
        id: `${run.id}-${run.offset + 1}`,
        googleAccessToken: this.publisher ??= config.mode === "pubsub_only"
          ? googlePublisher()
          : () => Promise.reject(new Error("communities_pubsub_disabled")),
        fetchCount: () => budget.count,
      }),
    );
    const payload = await response.json() as Fields;
    // Ordinary segment completion has returned only after the socket ended.
    // Keep the watchdog delay for failed work with an uncertain remote outcome.
    if (response.ok && !budget.exhausted && !payload.partial && !payload.stopped_reason) {
      run.uncertainUntil = undefined;
    }
    for (const key of COUNT_FIELDS) {
      const value = payload[key];
      if (typeof value === "number" && Number.isSafeInteger(value)) {
        run.counts[key] = (run.counts[key] ?? 0) + value;
      }
    }
    const diagnostics = payload.performance_diagnostics_v1;
    if (diagnostics && typeof diagnostics === "object") {
      mergeDiagnostics(run.diagnostics ??= {}, diagnostics as Fields);
    }
    if (typeof payload.last_observed_at === "string" &&
      (!run.lastObserved || payload.last_observed_at > run.lastObserved)) run.lastObserved = payload.last_observed_at;
    run.maxRequests = Math.max(run.maxRequests, budget.count);
    if (!response.ok || budget.exhausted || payload.stopped_reason) {
      return await this.stop(state, run, budget.exhausted ? "segment_budget_exceeded" :
        payload.stopped_reason ? "runtime_budget_exceeded" : "segment_failed");
    }
    if (payload.partial || payload.warning) {
      run.partial = true;
      run.reason ??= payload.warning ? "station_selection_incomplete" : "segment_partial";
    }
    run.offset += refs.length;
    run.phase = run.offset < plan.refs.length ? "ready" : "finish";
    run.retries = 0;
    await this.save(state, Math.max(Date.now() + 1, run.uncertainUntil ?? 0));
  }

  private async recover(state: State, run: Run, reason: string): Promise<void> {
    if (run.phase === "working") return await this.stop(state, run, reason);
    if (reason === "communities_claim_lost") {
      state.owner = "paused";
      state.epoch += 1;
      return await this.complete(state, run, "failed", reason);
    }
    run.retries += 1;
    if (run.retries <= MAX_RETRIES) {
      return await this.save(state, Math.max(Date.now() + 1000 * 2 ** run.retries, run.uncertainUntil ?? 0));
    }
    if (run.phase === "prepare") return await this.complete(state, run, "failed", reason);
    if (run.phase === "claiming" || run.phase === "finish") {
      run.reportingFrom = run.phase;
      run.phase = "reporting_failed";
      state.last = { id: run.id, status: "failed", reason, end: new Date().toISOString() };
      console.error(JSON.stringify({ connector_code: CONNECTOR, run_id: run.id, run_status: "reporting_failed", reason }));
      return await this.save(state);
    }
    await this.stop(state, run, reason);
  }

  private async stop(state: State, run: Run, reason: string): Promise<void> {
    run.partial = true;
    run.reason = reason;
    run.phase = "finish";
    run.retries = 0;
    await this.save(state, Math.max(Date.now() + 1, run.uncertainUntil ?? 0));
  }

  private async finish(state: State, run: Run): Promise<void> {
    const row = await connector();
    const id = run.connectorId!;
    const skipped = !run.partial && !run.plan?.refs.length;
    const dryRun = [true, "true", "1", 1].includes(run.plan?.options.dry_run as string);
    const status = run.partial ? ((run.counts.observations_upserted ?? 0) ? "partial" : "failed")
      : skipped ? "skipped" : dryRun ? "dry_run" : "succeeded";
    const message = run.reason ?? (skipped ? "no_station_refs" : "ok");
    const end = run.end ??= new Date().toISOString();
    const claimed = ownsClaim(row, id, run.start);
    // A lost finish reply is reconciled against the guarded connector row.
    if (!claimed && !(row.id === id && Date.parse(row.last_run_start ?? "") === run.start &&
      Date.parse(row.last_run_end ?? "") === Date.parse(end) && row.last_run_status === status)) {
      throw new Error("communities_claim_lost");
    }
    if (!await existingReceipt(id, run.start)) {
      // The canonical table has no unique (connector, start) constraint. Issue
      // at most one INSERT and read back after uncertainty to prevent duplicates.
      if (run.receiptAttempted) throw new Error("communities_receipt_unconfirmed");
      run.receiptAttempted = true;
      run.uncertainUntil = Date.now() + WATCHDOG_MS;
      await this.save(state, run.uncertainUntil);
      await insertReceipt({
        connector_id: id,
        connector_code: CONNECTOR,
        run_started_at: new Date(run.start).toISOString(),
        run_ended_at: end,
        run_status: status,
        run_message: message,
        last_observed_at: run.lastObserved,
        stations_updated: run.counts.stations_processed ?? 0,
        observations_upserted: run.counts.observations_upserted ?? 0,
        timeseries_updated: run.counts.timeseries_updated ?? 0,
        series_polled: run.counts.series_polled ?? 0,
        response_status: skipped ? 204 : status === "failed" ? 500 : 200,
        response_payload: {
          ...run.counts,
          partial: run.partial,
          stopped_reason: run.reason,
          performance_diagnostics_v1: run.diagnostics,
          runtime: "cloudflare_worker",
          run_id: run.id,
          stations_planned: run.plan?.refs.length ?? 0,
          stations_completed: run.offset,
          max_segment_requests_reserved: run.maxRequests,
        },
      });
      run.uncertainUntil = undefined;
    }
    if (claimed) {
      run.uncertainUntil = Date.now() + WATCHDOG_MS;
      await this.save(state, run.uncertainUntil);
    }
    if (claimed && !await finishClaim(id, run.start, end, status, message, run.counts.stations_processed ?? 0, dryRun)) {
      throw new Error("communities_claim_lost");
    }
    if (status === "failed" && !run.failureReportAttempted) {
      // An error-log or Dropbox reporting failure cannot replace an already
      // committed terminal receipt. Record one bounded reporting attempt.
      run.failureReportAttempted = true;
      run.uncertainUntil = Date.now() + WATCHDOG_MS;
      await this.save(state, run.uncertainUntil);
      try {
        const { reportCommunitiesRunFailure } = await import("../../supabase/functions/ingest_breathelondon/ingest.ts");
        await reportCommunitiesRunFailure(id, run.id, message);
      } catch {
        console.error(JSON.stringify({ connector_code: CONNECTOR, run_id: run.id, reason: "failure_report_unconfirmed" }));
      }
    }
    await this.complete(state, run, status, message);
  }

  private async complete(state: State, run: Run, status: string, reason: string): Promise<void> {
    state.last = { id: run.id, status, reason, end: run.end ?? new Date().toISOString() };
    delete state.run;
    await this.save(state);
    console.log(JSON.stringify({
      connector_code: CONNECTOR, run_id: run.id, run_status: status, reason, ...run.counts,
      run_started_at: new Date(run.start).toISOString(), run_ended_at: state.last.end,
      max_segment_requests_reserved: run.maxRequests,
    }));
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const { pathname } = new URL(request.url);
    const stub = env.COMMUNITIES.getByName(CONNECTOR);
    if (request.method === "GET" && pathname === "/status") return await stub.status();
    if (request.method !== "POST") return new Response(null, { status: 405 });
    if (pathname === "/manual") return await stub.admit(false);
    if (pathname !== "/control" && pathname !== "/scheduled") return new Response(null, { status: 404 });
    const input = await request.json().catch(() => null) as { action?: string; epoch?: number; slot?: number } | null;
    if (pathname === "/scheduled") return await stub.admit(true, input?.slot);
    if (!input || typeof input.action !== "string" || !Number.isSafeInteger(input.epoch)) {
      return Response.json({ error: "invalid_control_request" }, { status: 400 });
    }
    return await stub.control(input.action, input.epoch!);
  },
};
