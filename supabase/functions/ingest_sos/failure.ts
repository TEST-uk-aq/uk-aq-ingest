export type SosFetchFailureKind =
  | "http"
  | "request_timeout"
  | "runtime_deadline"
  | "network"
  | "unknown";

export type SosFetchFailureInit = {
  kind: SosFetchFailureKind;
  message: string;
  upstreamStatus?: number | null;
  retryable?: boolean;
};

export class SosFetchFailure extends Error {
  readonly kind: SosFetchFailureKind;
  readonly upstreamStatus: number | null;
  readonly retryable: boolean;

  constructor(init: SosFetchFailureInit) {
    super(boundMessage(init.message));
    this.name = "SosFetchFailure";
    this.kind = init.kind;
    this.upstreamStatus = init.upstreamStatus ?? null;
    this.retryable = init.retryable ?? false;
  }
}

export type RuntimeDeadlineFailureSummary = {
  count: number;
  timeseriesSample: number[];
};

export function boundMessage(value: unknown, maxLength = 500): string {
  const message = value instanceof Error ? value.message : String(value);
  const trimmed = message.trim() || "Unknown SOS fetch failure.";
  return trimmed.length <= maxLength
    ? trimmed
    : `${trimmed.slice(0, maxLength - 3)}...`;
}

export function asSosFetchFailure(error: unknown): SosFetchFailure {
  if (error instanceof SosFetchFailure) {
    return error;
  }
  return new SosFetchFailure({
    kind: "unknown",
    message: boundMessage(error),
  });
}

export function connectorHttpStatusForProbe(failure: SosFetchFailure): number {
  if (failure.upstreamStatus !== null) {
    return failure.upstreamStatus;
  }
  if (
    failure.kind === "request_timeout" || failure.kind === "runtime_deadline"
  ) {
    return 503;
  }
  return 500;
}

export function isRuntimeDeadlineFailure(failure: SosFetchFailure): boolean {
  return failure.kind === "runtime_deadline";
}

export function isIndividuallyReportedTimeseriesFailure(
  failure: SosFetchFailure,
): boolean {
  return !isRuntimeDeadlineFailure(failure);
}

export function runtimeBudgetStopObserved(
  poolStoppedBeforeScheduling: boolean,
  runtimeDeadlineFailureCount: number,
): boolean {
  return poolStoppedBeforeScheduling || runtimeDeadlineFailureCount > 0;
}

export function addRuntimeDeadlineFailure(
  summary: RuntimeDeadlineFailureSummary,
  timeseriesId: number,
  sampleLimit = 10,
): void {
  summary.count += 1;
  if (summary.timeseriesSample.length < sampleLimit) {
    summary.timeseriesSample.push(timeseriesId);
  }
}

/** Consecutive failed timeseries that stop native SOS polling for the run. */
export const SOS_FAILOVER_CONSECUTIVE_FAILURE_LIMIT = 10;

/**
 * Native source request abandoned because of a mid-run failover. This is not an
 * upstream failure: it is never retried, logged as a failed timeseries or counted.
 */
export class SosSourceCancelledError extends Error {
  constructor() {
    super("UK-AIR SOS request cancelled by mid-run failover.");
    this.name = "SosSourceCancelledError";
  }
}

/**
 * Counts consecutive failed timeseries in completion order. Reaching the limit
 * keeps the failure that reached it and aborts `signal`; later outcomes are ignored.
 */
export class SosMidRunFailover {
  consecutiveFailures = 0;
  triggerFailure: SosFetchFailure | null = null;
  readonly #controller = new AbortController();
  readonly #isEligibleFailure: (failure: SosFetchFailure) => boolean;

  constructor(isEligibleFailure: (failure: SosFetchFailure) => boolean) {
    this.#isEligibleFailure = isEligibleFailure;
  }

  get signal(): AbortSignal {
    return this.#controller.signal;
  }

  recordResponse(): void {
    if (!this.triggerFailure) this.consecutiveFailures = 0;
  }

  /** Accepts the final outcome of a source fetch, after its retries. */
  recordFetchError(error: unknown): void {
    if (this.triggerFailure || error instanceof SosSourceCancelledError) return;
    const failure = asSosFetchFailure(error);
    if (isRuntimeDeadlineFailure(failure)) return;
    if (this.#isEligibleFailure(failure)) {
      this.consecutiveFailures += 1;
      if (
        this.consecutiveFailures >= SOS_FAILOVER_CONSECUTIVE_FAILURE_LIMIT
      ) {
        this.triggerFailure = failure;
        this.#controller.abort();
      }
    } else if (failure.upstreamStatus !== null) {
      // A completed non-5xx HTTP response shows that the upstream is answering.
      this.consecutiveFailures = 0;
    }
  }
}
