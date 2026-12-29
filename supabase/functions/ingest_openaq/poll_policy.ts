export const OPENAQ_POLICY_RPC = "uk_aq_rpc_observed_property_policy_v1";
export const OPENAQ_SELECT_RPC = "uk_aq_rpc_openaq_select_station_refs_v2";
export const OPENAQ_SERIES_RPC = "uk_aq_rpc_openaq_policy_series_v1";
export const OPENAQ_DUE_RPC = "uk_aq_rpc_openaq_earliest_next_due_at_v2";

// Set only on the handler process spawned by the Cloud Run runner.
export const OPENAQ_LOCAL_RUN_POLICY = "OPENAQ_LOCAL_RUN_POLICY";

type PolicyRow = Readonly<{
  id: number;
  code: string;
  poll_enabled: boolean;
  public_display_enabled: boolean;
}>;

export type OpenaqPolicy = readonly PolicyRow[];
export type OpenaqPolicyScope = {
  p_connector_id: number;
  p_service_ref: string;
  p_policy: OpenaqPolicy;
};

type OpenaqRpc = (
  name: string,
  body: Record<string, unknown>,
) => Promise<unknown>;

export type OpenaqStationRef = { station_id: number; station_ref: string };
type OpenaqSensor = {
  timeseries_id: number;
  timeseries_ref: string;
  active: boolean;
  enabled: boolean;
};
export type OpenaqStation = OpenaqStationRef & { sensors: OpenaqSensor[] };

function object(value: unknown, subject: string): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Invalid OpenAQ ${subject}.`);
  }
  return value as Record<string, unknown>;
}

function positiveId(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

export function openaqDiscoveryEnabled(raw: string | undefined): boolean {
  return ["1", "true", "yes"].includes((raw ?? "").toLowerCase());
}

function sourceRef(value: unknown): value is string {
  return typeof value === "string" && /^[1-9][0-9]*$/.test(value);
}

export function parseOpenaqPolicy(value: unknown): OpenaqPolicy {
  if (!Array.isArray(value) || !value.length) {
    throw new Error("Missing OpenAQ observed-property policy.");
  }
  let previousId = 0;
  const codes = new Set<string>();
  return Object.freeze(value.map((item) => {
    const { id, code, poll_enabled, public_display_enabled } = object(
      item,
      "policy row",
    );
    if (
      !positiveId(id) || id <= previousId || typeof code !== "string" ||
      !code || code !== code.trim() || codes.has(code) ||
      typeof poll_enabled !== "boolean" ||
      typeof public_display_enabled !== "boolean"
    ) {
      throw new Error(
        "Malformed, unordered or duplicate OpenAQ observed-property policy.",
      );
    }
    previousId = id;
    codes.add(code);
    return Object.freeze({ id, code, poll_enabled, public_display_enabled });
  }));
}

export function parseOpenaqStationRefs(value: unknown): string[] {
  if (!Array.isArray(value)) throw new Error("Invalid OpenAQ station_refs.");
  const refs = value.map((ref) => positiveId(ref) ? String(ref) : ref);
  if (!refs.every(sourceRef)) {
    throw new Error("Invalid OpenAQ station reference.");
  }
  return Array.from(new Set(refs));
}

function countedRows(value: unknown): unknown[] {
  const { count, rows } = object(value, "RPC result");
  if (!Array.isArray(rows) || count !== rows.length) {
    throw new Error("Incomplete OpenAQ RPC result.");
  }
  return rows;
}

function stationIdentity(value: unknown): OpenaqStationRef {
  const { station_id, station_ref } = object(value, "station identity");
  if (!positiveId(station_id) || !sourceRef(station_ref)) {
    throw new Error("Invalid OpenAQ station identity.");
  }
  return { station_id, station_ref };
}

function eligibleWork(value: unknown): boolean | null {
  if (typeof value !== "boolean" && value !== null) {
    throw new Error("Missing OpenAQ eligible-work state.");
  }
  return value;
}

export function parseOpenaqSelection(value: unknown, limit: number): {
  stations: OpenaqStationRef[];
  hasEligibleWork: boolean | null;
} {
  const rows = countedRows(value).map(stationIdentity);
  if (
    rows.length > limit ||
    new Set(rows.map((row) => row.station_id)).size !== rows.length ||
    new Set(rows.map((row) => row.station_ref)).size !== rows.length
  ) {
    throw new Error("Invalid OpenAQ station selection.");
  }
  const hasEligibleWork = eligibleWork(
    object(value, "selection").has_eligible_work,
  );
  if (hasEligibleWork === false && rows.length) {
    throw new Error("Inconsistent OpenAQ station selection.");
  }
  return { stations: rows, hasEligibleWork };
}

export function parseOpenaqDue(value: unknown): {
  hasEligibleWork: boolean | null;
  nextDueAt: string | null;
} {
  const result = object(value, "due state");
  const hasEligibleWork = eligibleWork(result.has_eligible_work);
  const nextDueAt = result.next_due_at;
  if (
    nextDueAt !== null &&
    (hasEligibleWork !== true || typeof nextDueAt !== "string" ||
      !Number.isFinite(Date.parse(nextDueAt)))
  ) {
    throw new Error("Invalid OpenAQ next-due timestamp.");
  }
  return { hasEligibleWork, nextDueAt };
}

export async function loadOpenaqPolicyStations(
  rpc: OpenaqRpc,
  scope: OpenaqPolicyScope,
  stationRefs: string[],
): Promise<OpenaqStation[]> {
  const properties = new Map(
    scope.p_policy.map((property) => [property.id, property]),
  );
  const stations = new Map<string, OpenaqStation>();
  const stationIds = new Set<number>();
  const sensorIds = new Set<number>();
  const sensorRefs = new Set<string>();
  // Validate catalogue coverage even when the explicit scope is empty.
  for (let start = 0; start < Math.max(1, stationRefs.length); start += 200) {
    const refs = new Set(stationRefs.slice(start, start + 200));
    const value = await rpc(OPENAQ_SERIES_RPC, {
      ...scope,
      p_station_refs: [...refs],
    });
    for (const row of countedRows(value)) {
      const station = stationIdentity(row);
      const { sensor_count, sensors } = object(row, "station sensor scope");
      if (
        !refs.delete(station.station_ref) ||
        stationIds.has(station.station_id) ||
        !Array.isArray(sensors) || sensor_count !== sensors.length
      ) {
        throw new Error("Incomplete or ambiguous OpenAQ station sensor scope.");
      }
      stationIds.add(station.station_id);
      stations.set(station.station_ref, {
        ...station,
        sensors: sensors.map((item) => {
          const {
            timeseries_id,
            timeseries_ref,
            active,
            enabled,
            property_id,
            property_code,
            // Absent until the database applies the averaging-period rule.
            averaging_excluded = false,
          } = object(item, "sensor identity");
          if (
            !positiveId(timeseries_id) || !sourceRef(timeseries_ref) ||
            typeof active !== "boolean" || typeof enabled !== "boolean" ||
            typeof averaging_excluded !== "boolean" ||
            sensorIds.has(timeseries_id) || sensorRefs.has(timeseries_ref)
          ) {
            throw new Error("Invalid or ambiguous OpenAQ sensor identity.");
          }
          const property = typeof property_id === "number"
            ? properties.get(property_id)
            : undefined;
          if (
            active
              ? !property || property.code !== property_code ||
                enabled !== (property.poll_enabled && !averaging_excluded)
              : property_id !== null || property_code !== null || enabled ||
                averaging_excluded
          ) {
            throw new Error(
              "OpenAQ sensor identity conflicts with the run policy.",
            );
          }
          sensorIds.add(timeseries_id);
          sensorRefs.add(timeseries_ref);
          return { timeseries_id, timeseries_ref, active, enabled };
        }),
      });
    }
    if (refs.size) {
      throw new Error("OpenAQ station scope contains an unresolved station.");
    }
  }
  return stationRefs.map((ref) => {
    const station = stations.get(ref);
    if (!station) throw new Error("OpenAQ station scope is incomplete.");
    return station;
  });
}
