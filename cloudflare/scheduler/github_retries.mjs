import { logJson, nowIso } from "./shared.mjs";

const MINUTE_MS = 60_000;
const RETRY_MINUTES = [2, 5, 15];
export const GITHUB_RETRY_WINDOW_MS = 30 * MINUTE_MS;
const REQUEST_TIMEOUT_MS = 5_000;
const HISTORY_LIMIT = 100;
const HISTORY_LOOKBACK_MS = 6 * 60 * MINUTE_MS;
const COVERAGE_LOOKBACK_MS = 30 * MINUTE_MS;
const RESPONSE_BODY_LIMIT = 4_096;
export const SLOT_INPUT = "scheduler_due_at";
const TRANSIENT_STATUSES = new Set([500, 502, 503, 504]);

function githubRequestErrorClass(error, signal) {
  if (signal.aborted || error?.name === "TimeoutError" || error?.name === "AbortError") {
    return "timeout_or_abort";
  }
  return error?.name === "NotSupportedError" ? "request_configuration" : "transport_failure";
}

export async function fetchGitHubRequest(url, options, timeoutMs) {
  let signal;
  let request;
  try {
    signal = AbortSignal.timeout(timeoutMs);
    // Workers at our compatibility date support manual mode without a flag.
    request = new Request(url, { ...options, signal, redirect: "manual" });
  } catch {
    return { errorClass: "request_configuration" };
  }
  try {
    return { response: await fetch(request), signal };
  } catch (error) {
    return { errorClass: githubRequestErrorClass(error, signal) };
  }
}

export function isGitHubRedirect(response) {
  return response.status >= 300 && response.status < 400;
}

export async function readGitHubHistory(response, signal) {
  try {
    return { history: await response.json() };
  } catch (error) {
    return { errorClass: error?.name === "SyntaxError" && !signal.aborted
      ? "invalid_history" : githubRequestErrorClass(error, signal) };
  }
}

export function logGitHubRequestFailure(context, phase, errorClass, reason, responseStatus = null) {
  const { scheduler_name, scheduler_run_id, minute_slot, job_key, due_at, dispatch_id, attempt } = context;
  logJson(scheduler_name, "scheduler_github_request_failure", {
    scheduler_run_id, minute_slot, job_key, due_at, dispatch_id, attempt,
    phase, error_class: errorClass, reason, response_status: responseStatus,
  });
}

export function githubRetryPolicy(job) {
  if (!job.github_dispatch_retry_enabled) return null;
  if (job.github_dispatch_retry_enabled !== 1
      || job.job_key !== "uk_uk_aq_stations_daily"
      || job.target_type !== "github_workflow"
      || job.github_workflow_file !== "uk_aq_stations_daily.yml"
      || !/^[a-f0-9]{32}$/.test(job.github_dispatch_retry_generation)
      || Object.hasOwn(job.github_inputs, SLOT_INPUT)) {
    throw new Error("Invalid GitHub dispatch retry policy");
  }
  return job.enabled === 1 && job.dry_run === 0 ? job.github_dispatch_retry_generation : null;
}

function attemptClaim(number, claimedAt) {
  return { attempt: number, claimed_at: claimedAt, disposition: "submission_unconfirmed" };
}

export function initialGitHubRetrySlot(generation, dueAt, claimedAt) {
  return {
    due_at: dueAt,
    retry_generation: generation,
    retry_deadline_at: nowIso(Date.parse(dueAt) + GITHUB_RETRY_WINDOW_MS),
    retry_state: "submitting",
    retry_next_at: nowIso(Date.parse(claimedAt) + MINUTE_MS),
    retry_write_token: crypto.randomUUID(),
    retry_attempts_json: JSON.stringify([attemptClaim(1, claimedAt)]),
    retry_reason: "initial_submission_claimed",
  };
}

function rateLimitDelay(response, nowMs, rateLimited = false) {
  const retryAfter = response.headers.get("retry-after")?.trim() ?? "";
  const delaySeconds = /^\d+$/.test(retryAfter) ? Number(retryAfter) : NaN;
  const retryAt = Number.isNaN(delaySeconds)
    ? (/ GMT$/.test(retryAfter) ? Date.parse(retryAfter) : NaN)
    : nowMs + delaySeconds * 1000;
  const reset = response.headers.get("x-ratelimit-reset") ?? "";
  const remaining = response.headers.get("x-ratelimit-remaining");
  const resetApplies = remaining === "0" || (rateLimited && remaining === null);
  const resetAt = resetApplies && /^\d+$/.test(reset) ? Number(reset) * 1000 : NaN;
  return Math.max(retryAt > nowMs ? retryAt : 0, resetAt > nowMs ? resetAt : 0);
}

async function githubResponseMessage(response) {
  const reader = response.body?.getReader();
  if (!reader) return "";
  const decoder = new TextDecoder();
  let bytes = 0;
  let body = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        const { message } = JSON.parse(body + decoder.decode());
        return typeof message === "string" ? message : "";
      }
      bytes += value.byteLength;
      if (bytes > RESPONSE_BODY_LIMIT) {
        void reader.cancel().catch(() => {});
        return "";
      }
      body += decoder.decode(value, { stream: true });
    }
  } catch {
    return "";
  } finally {
    reader.releaseLock();
  }
}

function isRateLimited(response, message) {
  return response.status === 429 || (response.status === 403 && (
    response.headers.get("x-ratelimit-remaining") === "0"
    || /\b(?:api rate limit exceeded|secondary rate limit|abuse detection mechanism)\b/i.test(message)
  ));
}

async function noGitHubAcceptance(response) {
  const status = response.status;
  const message = await githubResponseMessage(response);
  const rateLimited = isRateLimited(response, message);
  const nowMs = Date.now();
  const uncertain = response.ok || status < 400 || status === 408 || status >= 500;
  return {
    response_status: status,
    response_preview: message === "Failed to run workflow dispatch" ? message : null,
    classification: rateLimited ? "rate_limited"
      : uncertain ? "http_submission_outcome_unknown" : "http_rejected",
    uncertain,
    retryable: rateLimited || TRANSIENT_STATUSES.has(status) || status === 408,
    provider_not_before: Math.max(
      rateLimitDelay(response, nowMs, rateLimited),
      rateLimited ? nowMs + MINUTE_MS : 0,
    ),
  };
}

async function submitGitHubAttempt(request, job, slot, { original = false } = {}) {
  const submittedAt = nowIso();
  if (!original && slot.retry_deadline_at <= submittedAt) {
    return { classification: "deadline_before_submission" };
  }
  const { response, errorClass } = await fetchGitHubRequest(`${request.url}/dispatches`, {
    method: "POST",
    headers: { ...request.headers, "Content-Type": "application/json" },
    body: JSON.stringify({
      ref: job.github_ref,
      inputs: { ...job.github_inputs, [SLOT_INPUT]: slot.due_at },
    }),
  }, REQUEST_TIMEOUT_MS);
  if (errorClass) {
    return {
      submitted_at: submittedAt,
      classification: errorClass === "timeout_or_abort"
        ? "submission_timeout" : "submission_response_unavailable",
      error_class: errorClass,
      uncertain: true,
      retryable: true,
    };
  }

  if (isGitHubRedirect(response)) {
    return {
      submitted_at: submittedAt,
      response_status: response.status,
      classification: "http_submission_outcome_unknown",
      error_class: "unexpected_redirect",
      uncertain: true,
      retryable: false,
    };
  }
  if (response.status === 204) {
    return { submitted_at: submittedAt, classification: "accepted", response_status: 204 };
  }
  return { submitted_at: submittedAt, ...await noGitHubAcceptance(response) };
}

function closedRetry(attempts, reason) {
  const uncertain = attempts.some((attempt) => attempt.uncertain
    || attempt.disposition === "submission_unconfirmed");
  let state = "not_submitted";
  if (uncertain || reason.includes("history_")) state = "needs_operator_review";
  else if (attempts.some((attempt) => attempt.submitted_at)) state = "rejected";
  return { retry_state: state, retry_next_at: null, retry_reason: reason };
}

async function recordGitHubAttempt(store, slot, attempts, result, context) {
  const attempt = attempts.at(-1);
  if (result.error_class) {
    logGitHubRequestFailure({ ...context, dispatch_id: slot.id, attempt: attempt.attempt },
      "dispatch_post", result.error_class, result.classification, result.response_status);
  }
  const nowMs = Date.now();
  const submittedMs = Date.parse(result.submitted_at);
  const dueMs = Date.parse(slot.due_at);
  const minRetryMinutes = RETRY_MINUTES[attempt.attempt - 1];
  const nextMs = Math.max(
    dueMs + minRetryMinutes * MINUTE_MS,
    submittedMs + MINUTE_MS,
    result.provider_not_before ?? 0,
  );

  Object.assign(attempt, {
    submitted_at: result.submitted_at ?? null,
    finished_at: nowIso(nowMs),
    response_status: result.response_status ?? null,
    classification: result.classification,
    uncertain: result.uncertain ?? false,
    disposition: "evaluated",
  });

  let patch;
  if (result.classification === "accepted") {
    patch = { retry_state: "accepted", retry_next_at: null, retry_reason: "github_request_accepted" };
  } else if (!result.retryable) {
    patch = closedRetry(attempts, result.classification);
  } else if (!minRetryMinutes) {
    patch = closedRetry(attempts, "attempt_budget_exhausted");
  } else if (nextMs >= Date.parse(slot.retry_deadline_at) || nowMs >= Date.parse(slot.retry_deadline_at)) {
    patch = closedRetry(attempts, "retry_deadline_elapsed_or_provider_delay");
  } else {
    patch = {
      retry_state: "pending",
      retry_next_at: nowIso(nextMs),
      retry_reason: result.classification,
    };
  }

  Object.assign(attempt, {
    disposition: patch.retry_state,
    next_eligible_at: patch.retry_next_at,
    reason: patch.retry_reason,
  });
  patch.retry_attempts_json = JSON.stringify(attempts);

  if (attempt.attempt === 1) {
    // The legacy fields remain the original receipt, even when a later POST is accepted.
    Object.assign(patch, {
      dispatch_status: patch.retry_state === "accepted" ? "dispatched" : "failed",
      dispatched_at: attempt.submitted_at,
      response_status: attempt.response_status,
      response_preview: result.response_preview ?? null,
      reason: attempt.classification,
    });
  }
  if (!await store.updateGitHubRetry(slot, patch, context)) {
    throw new Error("GitHub submission receipt did not match the durable claim");
  }
  logJson(context.scheduler_name, "scheduler_github_submission_result", {
    ...context,
    dispatch_id: slot.id,
    attempt: attempt.attempt,
    submitted_at: attempt.submitted_at,
    response_status: attempt.response_status,
    disposition: patch.retry_state,
    reason: patch.retry_reason,
    next_eligible_at: patch.retry_next_at,
  });
  return patch.dispatch_status;
}

async function prepareRequest(githubWorkflowRequest, job, env) {
  try {
    return await githubWorkflowRequest(job, env);
  } catch {
    return null;
  }
}

export async function dispatchInitialGitHubAttempt(store, slot, job, env, context, githubWorkflowRequest) {
  const request = await prepareRequest(githubWorkflowRequest, job, env);
  const result = request ? await submitGitHubAttempt(request, job, slot, { original: true })
    : { classification: "dispatch_configuration_invalid_or_unavailable", error_class: "request_configuration" };
  return recordGitHubAttempt(store, slot, JSON.parse(slot.retry_attempts_json), result, context);
}

async function recentGitHubHistory(request, dueAt) {
  const dueMs = Date.parse(dueAt);
  const start = nowIso(dueMs - HISTORY_LOOKBACK_MS).replace(".000Z", "Z");
  const query = new URLSearchParams({ created: `>=${start}`, per_page: String(HISTORY_LIMIT) });
  // Deliberately omit branch, event and status filters.
  const { response, signal, errorClass } = await fetchGitHubRequest(`${request.url}/runs?${query}`,
    { headers: request.headers }, REQUEST_TIMEOUT_MS);
  if (errorClass) return { reason: "history_unavailable", errorClass };

  const responseStatus = response.status;
  if (isGitHubRedirect(response)) {
    return { reason: `history_http_${responseStatus}`, errorClass: "unexpected_redirect", responseStatus };
  }
  if (!response.ok) {
    const message = await githubResponseMessage(response);
    return {
      reason: `history_http_${responseStatus}`,
      errorClass: "history_http_failure",
      responseStatus,
      defer_until: rateLimitDelay(response, Date.now(), isRateLimited(response, message)),
    };
  }
  const { history, errorClass: readError } = await readGitHubHistory(response, signal);
  if (readError) {
    const reason = readError === "invalid_history" ? "history_inconclusive" : "history_unavailable";
    return { reason, errorClass: readError, responseStatus };
  }
  const invalidHistory = { reason: "history_inconclusive", errorClass: "invalid_history", responseStatus };
  const runs = history?.workflow_runs;
  if (!Array.isArray(runs) || runs.length > HISTORY_LIMIT
      || !Number.isSafeInteger(history.total_count) || history.total_count < runs.length) {
    return invalidHistory;
  }

  const title = `UK-AQ Stations Daily Sync · ${dueAt}`;
  const coverageStart = dueMs - COVERAGE_LOOKBACK_MS;
  let plausibleRun;
  let inconclusive = false;
  for (const run of runs) {
    const createdMs = typeof run?.created_at === "string" ? Date.parse(run.created_at) : NaN;
    const updatedMs = typeof run?.updated_at === "string" ? Date.parse(run.updated_at) : NaN;
    if (!Number.isSafeInteger(run?.id) || run.id <= 0 || !Number.isFinite(createdMs)
        || !Number.isFinite(updatedMs) || typeof run.status !== "string") {
      inconclusive = true;
      continue;
    }
    if (run.display_title === title) {
      return { reason: "matching_workflow_run", run_id: String(run.id) };
    }
    if (createdMs >= coverageStart || updatedMs >= coverageStart || run.status !== "completed") {
      plausibleRun ??= run.id;
    }
  }
  if (plausibleRun) return { reason: "plausible_covering_workflow_run", run_id: String(plausibleRun) };
  if (inconclusive || runs.length !== history.total_count || response.headers.has("link")) {
    return invalidHistory;
  }
  return {};
}

export async function processGitHubRetrySlot(store, slot, job, env, context, githubWorkflowRequest) {
  const attempts = JSON.parse(slot.retry_attempts_json);
  if (slot.retry_state === "submitting") {
    // A claimant may have sent the POST before crashing or losing the D1 receipt.
    return { patch: closedRetry(attempts, "submission_receipt_unconfirmed") };
  }
  if (slot.retry_deadline_at <= nowIso()) {
    const reason = slot.retry_reason.startsWith("history_")
      ? `retry_deadline_elapsed_${slot.retry_reason}` : "retry_deadline_elapsed";
    return { patch: closedRetry(attempts, reason) };
  }
  if (!job || githubRetryPolicy(job) !== slot.retry_generation) {
    return { patch: closedRetry(attempts, "retry_policy_changed_or_disabled") };
  }

  const request = await prepareRequest(githubWorkflowRequest, job, env);
  const requestContext = { ...context, dispatch_id: slot.id };
  if (!request) {
    const reason = "dispatch_configuration_invalid_or_unavailable";
    logGitHubRequestFailure(requestContext, "retry_history", "request_configuration", reason);
    return { patch: closedRetry(attempts, reason) };
  }

  const history = await recentGitHubHistory(request, slot.due_at);
  if (history.run_id) {
    return { patch: {
      retry_state: "observed",
      retry_next_at: null,
      retry_reason: history.reason,
      retry_github_run_id: history.run_id,
    } };
  }
  if (history.reason) {
    logGitHubRequestFailure(requestContext, "retry_history", history.errorClass, history.reason, history.responseStatus);
    const next = nowIso(Math.min(Date.parse(slot.retry_deadline_at),
      Math.max(Date.now() + MINUTE_MS, history.defer_until ?? 0)));
    return { patch: next >= slot.retry_deadline_at
      ? { retry_state: "needs_operator_review", retry_next_at: null, retry_reason: history.reason }
      : { retry_next_at: next, retry_reason: history.reason } };
  }

  // Retain the append-only attempt evidence, and charge the budget if we lose
  // the result after this durable claim. Never reclaim an in-flight POST.
  const claimedAt = nowIso();
  if (slot.retry_deadline_at <= claimedAt) {
    return { patch: closedRetry(attempts, "retry_deadline_elapsed") };
  }
  attempts.push(attemptClaim(attempts.length + 1, claimedAt));
  const claim = await store.updateGitHubRetry(slot, {
    retry_state: "submitting",
    retry_next_at: nowIso(Date.parse(claimedAt) + MINUTE_MS),
    retry_attempts_json: JSON.stringify(attempts),
    retry_reason: "retry_submission_claimed",
  }, context, true);
  if (!claim) return {};
  // The caller must stop this invocation's retry pass even if saving the result fails.
  return { submit: async () => {
    const result = await submitGitHubAttempt(request, job, claim);
    return recordGitHubAttempt(store, claim, attempts, result, context);
  } };
}
