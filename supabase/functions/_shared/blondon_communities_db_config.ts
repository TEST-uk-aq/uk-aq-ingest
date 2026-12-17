export type CommunitiesDatabaseTransactionMode = "legacy" | "optimised";

export type CommunitiesOptimisedDatabaseConnection = {
  host: string;
  port: 6543;
  database: "postgres";
  user: string;
  password: string;
  caCertificatePem: string;
};

const LEGACY_ROLE = "uk_aq_gcp_cloud_run_runtime";
const OPTIMISED_ROLE = "uk_aq_blondon_communities_runtime";
const SUPABASE_PROJECT_REF = /^[a-z0-9]{20}$/;
const SUPABASE_POOLER_HOST =
  /^aws-[0-9]+-[a-z0-9]+(?:-[a-z0-9]+)*\.pooler\.supabase\.com$/;
const STANDARD_BASE64 =
  /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

export function decodeCommunitiesIngestDbCaBase64(
  encoded: string | undefined,
): string {
  const invalid = () =>
    new Error(
      "UK_AQ_INGESTDB_CA_BASE64 must contain a single-line standard Base64 PEM certificate.",
    );
  if (
    !encoded || encoded.length % 4 !== 0 || !STANDARD_BASE64.test(encoded)
  ) {
    throw invalid();
  }

  let binary: string;
  try {
    binary = atob(encoded);
  } catch {
    throw invalid();
  }
  if (btoa(binary) !== encoded) throw invalid();

  let pem: string;
  try {
    pem = new TextDecoder("utf-8", { fatal: true }).decode(
      Uint8Array.from(binary, (character) => character.charCodeAt(0)),
    );
  } catch {
    throw invalid();
  }

  const normalizedPem = pem.trim();
  const blockPattern =
    /-----BEGIN CERTIFICATE-----([\s\S]*?)-----END CERTIFICATE-----/g;
  const blocks = [...normalizedPem.matchAll(blockPattern)];
  if (
    blocks.length === 0 ||
    normalizedPem.replace(blockPattern, "").trim() !== ""
  ) {
    throw invalid();
  }
  for (const block of blocks) {
    const certificateBase64 = (block[1] ?? "").replace(/\s/g, "");
    if (
      !certificateBase64 || certificateBase64.length % 4 !== 0 ||
      !STANDARD_BASE64.test(certificateBase64)
    ) {
      throw invalid();
    }
    try {
      const certificateBinary = atob(certificateBase64);
      if (!certificateBinary || btoa(certificateBinary) !== certificateBase64) {
        throw invalid();
      }
    } catch {
      throw invalid();
    }
  }
  return normalizedPem;
}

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
  ingestDbCaBase64: string | undefined;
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

  const caCertificatePem = decodeCommunitiesIngestDbCaBase64(
    input.ingestDbCaBase64,
  );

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
      caCertificatePem,
    };
  } catch {
    throw new Error(
      "Optimised Communities database configuration must identify the configured Supabase project through its role-scoped transaction pooler URL, database postgres, and port 6543, with no URL parameters.",
    );
  }
}
