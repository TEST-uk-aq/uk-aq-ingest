export const SOS_POLICY_RPC = "uk_aq_rpc_observed_property_policy_v1";
export const SOS_POLICY_SERIES_RPC = "uk_aq_rpc_sos_policy_series_v1";
export const SOS_POLICY_RECOVERY_RPC = "uk_aq_rpc_sos_policy_recovery_scan_v1";
// Set only on the child spawned by the Cloud Run job. It is not a deploy setting.
export const SOS_LOCAL_RUN_POLICY = "SOS_LOCAL_RUN_POLICY";

export type SosPolicySnapshot = readonly Readonly<{
  id: number;
  code: string;
  poll_enabled: boolean;
  public_display_enabled: boolean;
}>[];

export type SosPolicyScope = {
  p_timeseries_ids: number[] | null;
  p_phenomenon_ids: number[] | null;
};

export function sosRecord(
  value: unknown,
  context: string,
): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Invalid ${context}.`);
  }
  return value as Record<string, unknown>;
}

function isPositiveId(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

export function parseSosPolicy(value: unknown): SosPolicySnapshot {
  if (!Array.isArray(value) || !value.length) {
    throw new Error("SOS observed-property policy is missing or empty.");
  }
  const ids = new Set<number>();
  const codes = new Set<string>();
  return Object.freeze(value.map((item) => {
    const { id, code, poll_enabled, public_display_enabled } = sosRecord(
      item,
      "SOS policy row",
    );
    if (
      !isPositiveId(id) || typeof code !== "string" || !code.trim() ||
      ids.has(id) || codes.has(code) || typeof poll_enabled !== "boolean" ||
      typeof public_display_enabled !== "boolean"
    ) {
      throw new Error(
        "Malformed or duplicate SOS observed-property policy row.",
      );
    }
    ids.add(id);
    codes.add(code);
    return Object.freeze({ id, code, poll_enabled, public_display_enabled });
  }));
}

export function parseSosScopeIds(value: unknown): number[] | null {
  const tokens = scopeTokens(value, "timeseries_ids");
  return tokens === null ? null : [
    ...new Set(tokens.map((token) => {
      const id = Number(token);
      if (!/^\d+$/.test(token) || !isPositiveId(id) || id > 2147483647) {
        throw new Error("Invalid SOS timeseries_ids scope.");
      }
      return id;
    })),
  ];
}

export function parseSosPollutantScope(value: unknown): string[] | null {
  return scopeTokens(value, "pollutants");
}

function scopeTokens(value: unknown, field: string): string[] | null {
  if (value === undefined) return null;
  const tokens = typeof value === "string"
    ? (value.trim() ? value.split(",") : [])
    : Array.isArray(value)
    ? value
    : null;
  if (!tokens) throw new Error(`Invalid SOS ${field} scope.`);
  return tokens.map((item) => {
    if (
      (typeof item !== "string" &&
        !(field === "timeseries_ids" && isPositiveId(item))) ||
      !String(item).trim()
    ) {
      throw new Error(`Invalid SOS ${field} scope.`);
    }
    return String(item).trim();
  });
}

export const SOS_PHENOMENON_FILTER_PROJECTION =
  "id,label,notation,source_label,observed_property:observed_properties(code,display_name)";

// Aliases retain the existing request-filter semantics. Only the SQL canonical
// identity relationship can establish polling eligibility.
export function matchSosRequestedPhenomena(
  value: unknown,
  filters: string[],
): number[] {
  if (!Array.isArray(value)) {
    throw new Error("Invalid SOS phenomenon filter response.");
  }
  const needles = new Set(filters.map((token) => token.toLowerCase()));
  const normalized = (token: string) =>
    token.toLowerCase().replace(/[^a-z0-9]+/g, "");
  const aliases = new Set(filters.map(normalized).filter(Boolean));
  const ids: number[] = [];
  for (const item of value) {
    const row = sosRecord(item, "SOS phenomenon");
    const property = row.observed_property == null
      ? null
      : sosRecord(row.observed_property, "SOS phenomenon property");
    const code = typeof property?.code === "string" ? property.code : "";
    const terms = [
      row.id,
      row.label,
      row.notation,
      row.source_label,
      property?.display_name,
      code,
    ];
    if (
      terms.some((term) =>
        term != null && needles.has(String(term).toLowerCase())
      ) ||
      (code && aliases.has(normalized(code)))
    ) {
      const id = Number(row.id);
      if (!isPositiveId(id)) {
        throw new Error("Invalid SOS phenomenon ID in request filter.");
      }
      ids.push(id);
    }
  }
  return [...new Set(ids)];
}

export function assertSosEligible(
  policy: SosPolicySnapshot,
  row: { observed_property_id?: unknown; observed_property_code?: unknown },
): void {
  const entry = policy.find((item) => item.id === row.observed_property_id);
  if (!entry?.poll_enabled || entry.code !== row.observed_property_code) {
    throw new Error(
      "SOS selected work has an ineligible or inconsistent canonical property.",
    );
  }
}

export function readSosCountedRows(value: unknown): Record<string, unknown>[] {
  const envelope = sosRecord(value, "SOS work response");
  if (
    !Array.isArray(envelope.rows) || envelope.count !== envelope.rows.length
  ) {
    throw new Error("Incomplete SOS work response.");
  }
  return envelope.rows.map((row) => sosRecord(row, "SOS work row"));
}

export function readSosEligibleSeries(
  value: unknown,
  policy: SosPolicySnapshot,
): Record<string, unknown>[] {
  const ids = new Set<number>();
  return readSosCountedRows(value).map((row) => {
    if (!isPositiveId(row.id) || ids.has(row.id)) {
      throw new Error("Invalid or duplicate SOS timeseries ID in policy work.");
    }
    ids.add(row.id);
    assertSosEligible(policy, row);
    return row;
  });
}
