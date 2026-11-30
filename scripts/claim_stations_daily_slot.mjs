import { appendFile } from "node:fs/promises";
import { postRpc } from "./report_daily_task_health.mjs";

async function claim() {
  const dueAt = process.env.INPUT_SCHEDULER_DUE_AT ?? "";
  const runId = process.env.GITHUB_RUN_ID ?? "";
  const attempt = process.env.GITHUB_RUN_ATTEMPT ?? "";
  const outputFile = process.env.GITHUB_OUTPUT;
  const supabaseUrl = (process.env.SUPABASE_URL ?? "").trim().replace(/\/+$/, "");
  const serviceRoleKey = (process.env.SUPABASE_SERVICE_ROLE_KEY ?? "").trim();

  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00\.000Z$/.test(dueAt)
      || !Number.isFinite(Date.parse(dueAt)) || new Date(dueAt).toISOString() !== dueAt
      || !/^[1-9]\d{0,19}$/.test(runId) || !/^[1-9]\d{0,9}$/.test(attempt)
      || Number(attempt) > 2_147_483_647 || !outputFile || !supabaseUrl || !serviceRoleKey) {
    throw new Error("Invalid Daily Stations admission inputs");
  }

  // A lost response can leave a committed admission. Never repeat this RPC.
  const admitted = await postRpc({
    supabaseUrl,
    serviceRoleKey,
    rpcName: "uk_aq_rpc_claim_stations_daily_execution",
    body: {
      p_due_at: dueAt,
      p_github_run_id: runId,
      p_github_run_attempt: Number(attempt),
    },
  }, {
    fetchImpl: (url, options) => fetch(url, {
      ...options, signal: AbortSignal.timeout(10_000), redirect: "error",
    }),
  });
  if (typeof admitted !== "boolean") throw new Error("Invalid admission receipt");

  if (admitted) {
    await appendFile(outputFile, `admitted_attempt=${attempt}\n`, "utf8");
  }
  console.log(JSON.stringify({
    event: "stations_daily_slot_admission",
    scheduler_due_at: dueAt,
    disposition: admitted ? "admitted" : "duplicate_suppressed",
  }));
}

try {
  await claim();
} catch {
  console.error(JSON.stringify({
    event: "stations_daily_slot_admission",
    disposition: "admission_unconfirmed",
  }));
  process.exitCode = 1;
}
