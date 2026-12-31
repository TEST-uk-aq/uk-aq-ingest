// Observed-property polling policy for Breathe London Communities. IngestDB
// observed_properties is the single authority. Any doubt about the snapshot
// fails the run before station selection or a provider request.
export const COMMUNITIES_POLICY_RPC = "uk_aq_rpc_observed_property_policy_v1";

function row(value: unknown, subject: string): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`Invalid Communities ${subject}.`);
  }
  return value as Record<string, unknown>;
}

function identity(value: unknown, subject: string): [number, string] {
  const { id, code } = row(value, subject);
  if (
    typeof id !== "number" || !Number.isSafeInteger(id) || id <= 0 ||
    typeof code !== "string" || !code || code !== code.trim()
  ) {
    throw new Error(`Malformed Communities ${subject}.`);
  }
  return [id, code];
}

// Returns poll_enabled by canonical code. The snapshot must match the whole
// observed-property catalogue, so a truncated or stale read cannot pass.
export function parseCommunitiesPolicy(
  policy: unknown,
  catalogue: unknown,
): ReadonlyMap<string, boolean> {
  if (!Array.isArray(policy) || !policy.length) {
    throw new Error("Communities observed-property policy is missing or empty.");
  }
  if (!Array.isArray(catalogue) || catalogue.length !== policy.length) {
    throw new Error(
      "Communities observed-property policy does not match the catalogue.",
    );
  }
  const catalogueById = new Map(
    catalogue.map((item) => identity(item, "observed-property row")),
  );
  const ids = new Set<number>();
  const enabled = new Map<string, boolean>();
  for (const item of policy) {
    const [id, code] = identity(item, "policy row");
    const { poll_enabled, public_display_enabled } = row(item, "policy row");
    if (
      ids.has(id) || enabled.has(code) || catalogueById.get(id) !== code ||
      typeof poll_enabled !== "boolean" ||
      typeof public_display_enabled !== "boolean"
    ) {
      throw new Error(
        "Malformed, duplicate or conflicting Communities observed-property policy.",
      );
    }
    ids.add(id);
    enabled.set(code, poll_enabled);
  }
  return enabled;
}

export function splitCommunitiesSpecies(
  requested: string[],
  config: Record<string, { observed_property_code: string }>,
  policy: ReadonlyMap<string, boolean>,
): { eligible: string[]; paused: string[] } {
  const eligible: string[] = [];
  const paused: string[] = [];
  for (const species of new Set(requested)) {
    const code = config[species]?.observed_property_code;
    const pollEnabled = code === undefined ? undefined : policy.get(code);
    if (pollEnabled === undefined) {
      throw new Error(
        `Communities species ${species} is missing from the observed-property policy.`,
      );
    }
    (pollEnabled ? eligible : paused).push(species);
  }
  return { eligible, paused };
}
