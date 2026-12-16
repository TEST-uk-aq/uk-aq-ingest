import { required } from "./runtime.ts";

const TOKEN_URL = "https://oauth2.googleapis.com/token";
const encoder = new TextEncoder();

function base64Url(bytes: Uint8Array): string {
  return btoa(String.fromCharCode(...bytes)).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
}

export function googlePublisher() {
  // Snapshot's configured service-account OAuth assertion, scoped here to publishing.
  let identity: { type?: string; client_email?: string; private_key_id?: string; private_key?: string };
  try {
    identity = JSON.parse(required("BLONDON_COMMUNITIES_GOOGLE_SERVICE_ACCOUNT_JSON"));
    if (identity.type !== "service_account" ||
        !/^[a-z0-9][a-z0-9-]*@[a-z0-9][a-z0-9-]*\.iam\.gserviceaccount\.com$/.test(identity.client_email ?? "") ||
        !/^[a-f0-9]{40}$/.test(identity.private_key_id ?? "") ||
        !identity.private_key || identity.private_key.length > 4096 ||
        !/^-----BEGIN PRIVATE KEY-----\s+[\sA-Za-z0-9+/=]+-----END PRIVATE KEY-----\s*$/.test(identity.private_key)) {
      throw new Error();
    }
  } catch {
    throw new Error("invalid_BLONDON_COMMUNITIES_GOOGLE_SERVICE_ACCOUNT_JSON");
  }
  const keyBytes = Uint8Array.from(atob(identity.private_key.replace(/-----[^-]+-----|\s/g, "")), (c) => c.charCodeAt(0));
  const algorithm = { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" };
  let token: string | undefined;
  let expiry = 0;
  return async () => {
    if (token && expiry > Date.now()) return token;
    const key = await crypto.subtle.importKey("pkcs8", keyBytes, algorithm, false, ["sign"]);
    const issued = Math.floor(Date.now() / 1000);
    const header = { alg: "RS256", typ: "JWT", kid: identity.private_key_id };
    const claims = {
      iss: identity.client_email,
      scope: "https://www.googleapis.com/auth/pubsub",
      aud: TOKEN_URL,
      iat: issued,
      exp: issued + 300,
    };
    const unsigned = [header, claims].map((object) => base64Url(encoder.encode(JSON.stringify(object)))).join(".");
    const signature = await crypto.subtle.sign(algorithm, key, encoder.encode(unsigned));
    const response = await fetch(TOKEN_URL, {
      method: "POST",
      body: new URLSearchParams({
        grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer",
        assertion: unsigned + "." + base64Url(new Uint8Array(signature)),
      }),
    });
    if (!response.ok) {
      await response.body?.cancel();
      throw new Error(`google_token_http_${response.status}`);
    }
    const result = await response.json() as { access_token?: string; expires_in?: number; token_type?: string };
    if (!result.access_token || !/^[A-Za-z0-9._~+\/=-]+$/.test(result.access_token) ||
        result.token_type?.toLowerCase() !== "bearer" ||
        !Number.isSafeInteger(result.expires_in) || Number(result.expires_in) < 60) {
      throw new Error("invalid_google_token_response");
    }
    token = result.access_token;
    expiry = Date.now() + (Math.min(3600, Number(result.expires_in)) - 30) * 1000;
    return token;
  };
}
