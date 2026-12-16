// Operator client. Authentication is loaded from the operator's existing environment.
const [action, epochText] = process.argv.slice(2);
const actions = new Set(["status", "manual", "pause", "cloud_run", "durable_object", "reconcile"]);
const requiresEpoch = !["status", "manual"].includes(action);
const epoch = Number(epochText);
if (!actions.has(action) || (requiresEpoch && (!epochText || !Number.isSafeInteger(epoch) || epoch < 0))) {
  throw new Error("Usage: node control.mjs status|manual|pause EPOCH|cloud_run EPOCH|durable_object EPOCH|reconcile EPOCH");
}
const base = new URL(process.env.BLONDON_COMMUNITIES_OWNER_CONTROL_URL ?? "https://invalid.invalid/");
const secret = process.env.UK_AQ_SCHEDULER_TRIGGER_SECRET;
if (base.protocol !== "https:" || base.pathname !== "/communities/owner" ||
    base.username || base.password || base.search || base.hash || !secret) {
  throw new Error("Set the selected TEST owner control URL and scheduler trigger credential.");
}
const url = new URL(`/communities/${requiresEpoch ? "control" : action}`, base);
const response = await fetch(url, {
  method: action === "status" ? "GET" : "POST",
  headers: {
    "x-uk-aq-scheduler-trigger": secret,
    "Content-Type": "application/json",
  },
  body: requiresEpoch ? JSON.stringify({ action, epoch }) : undefined,
  redirect: "error",
  signal: AbortSignal.timeout(10_000),
}).catch(() => null);
if (!response) throw new Error("Communities owner control unavailable.");
const value = await response.json().catch(() => ({}));
// Output contains only the protected endpoint's operational status fields.
const keys = ["owner", "epoch", "in_flight", "run", "last", "result", "run_id", "error"];
console.log(JSON.stringify(Object.fromEntries(keys.filter((key) => key in value).map((key) => [key, value[key]]))));
if (!response.ok) process.exitCode = 1;
