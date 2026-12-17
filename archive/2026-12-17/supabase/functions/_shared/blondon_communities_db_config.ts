export type CommunitiesDatabaseTransactionMode = "legacy" | "optimised";

export type CommunitiesOptimisedDatabaseConnection = {
  host: string;
  port: 6543;
  database: "postgres";
  user: string;
  password: string;
};

const LEGACY_ROLE = "uk_aq_gcp_cloud_run_runtime";
const OPTIMISED_ROLE = "uk_aq_blondon_communities_runtime";
const SUPABASE_PROJECT_REF = /^[a-z0-9]{20}$/;
const SUPABASE_POOLER_HOST =
  /^aws-[0-9]+-[a-z0-9]+(?:-[a-z0-9]+)*\.pooler\.supabase\.com$/;

export function resolveCommunitiesDatabaseTransactionMode(
  raw: string | undefined,
): CommunitiesDatabaseTransactionMode {
  if (raw === undefined) return "legacy";
  if (raw === "legacy" || raw === "optimised") return raw;
  throw new Error(
    "BLONDON_COMMUNITIES_DB_TRANSACTION_MODE must be exactly legacy or optimised.",
  );
}

export function resolveCommunitiesExpectedDatabaseRole(
  mode: CommunitiesDatabaseTransactionMode,
  raw: string | undefined,
): string {
  if (mode === "optimised") {
    if (raw !== OPTIMISED_ROLE) {
      throw new Error(
        `BLONDON_COMMUNITIES_DB_EXPECTED_ROLE must be ${OPTIMISED_ROLE} in optimised mode.`,
      );
    }
    return OPTIMISED_ROLE;
  }
  if (raw !== undefined && raw !== LEGACY_ROLE) {
    throw new Error(
      `BLONDON_COMMUNITIES_DB_EXPECTED_ROLE must be ${LEGACY_ROLE} in legacy mode.`,
    );
  }
  return LEGACY_ROLE;
}

export function validateCommunitiesOptimisedDatabaseConfiguration(input: {
  writeProfile: string;
  expectedRole: string;
  databaseUrl: string;
  supabaseUrl: string;
}): CommunitiesOptimisedDatabaseConnection {
  if (input.writeProfile !== "all_database") {
    throw new Error(
      "Optimised Communities database mode requires BLONDON_COMMUNITIES_WRITE_PROFILE=all_database.",
    );
  }
  if (input.expectedRole !== OPTIMISED_ROLE) {
    throw new Error(
      `BLONDON_COMMUNITIES_DB_EXPECTED_ROLE must be ${OPTIMISED_ROLE} in optimised mode.`,
    );
  }

  try {
    if (/[?#]/.test(input.supabaseUrl) || /[?#]/.test(input.databaseUrl)) {
      throw new Error("URL query or fragment is not supported");
    }
    const projectUrl = new URL(input.supabaseUrl);
    const projectHostname = projectUrl.hostname.toLowerCase();
    const projectMatch = /^([a-z0-9]{20})\.supabase\.co$/.exec(projectHostname);
    if (
      projectUrl.protocol !== "https:" || projectUrl.username ||
      projectUrl.password || (projectUrl.port && projectUrl.port !== "443") ||
      projectUrl.search || projectUrl.hash ||
      (projectUrl.pathname !== "" && projectUrl.pathname !== "/") ||
      !projectMatch || !SUPABASE_PROJECT_REF.test(projectMatch[1])
    ) {
      throw new Error("invalid project identity");
    }

    const databaseUrl = new URL(input.databaseUrl);
    const hostname = databaseUrl.hostname.toLowerCase();
    const username = decodeURIComponent(databaseUrl.username);
    const password = decodeURIComponent(databaseUrl.password);
    const identityParts = username.split(".");
    const databaseName = decodeURIComponent(databaseUrl.pathname.slice(1));
    if (
      !["postgres:", "postgresql:"].includes(databaseUrl.protocol) ||
      databaseUrl.port !== "6543" ||
      !SUPABASE_POOLER_HOST.test(hostname) ||
      identityParts.length !== 2 ||
      identityParts[0] !== OPTIMISED_ROLE ||
      identityParts[1] !== projectMatch[1] ||
      !password || databaseName !== "postgres" || databaseUrl.search ||
      databaseUrl.hash
    ) {
      throw new Error("invalid database endpoint");
    }

    return {
      host: hostname,
      port: 6543,
      database: "postgres",
      user: username,
      password,
    };
  } catch {
    throw new Error(
      "Optimised Communities database configuration must identify the configured Supabase project through its role-scoped transaction pooler URL, database postgres, and port 6543, with no URL parameters.",
    );
  }
}
