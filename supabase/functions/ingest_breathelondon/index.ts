import "../_shared/fetch_egress_patch.ts";
import { serve } from "https://deno.land/std@0.224.0/http/server.ts";
import { handleCommunitiesRequest, requireCronSecret } from "./ingest.ts";
import { legacyCommunitiesOwner } from "./ownership.ts";

const localIngestPort = Deno.env.get("BLONDON_COMMUNITIES_LOCAL_PORT");
serve(async (req) => {
  if (!localIngestPort && req.method === "POST") {
    const controlUrl = Deno.env.get("BLONDON_COMMUNITIES_OWNER_CONTROL_URL");
    if (controlUrl) {
      if (!Deno.env.get("SB_UK_AQ_CRON_SECRET")) {
        return Response.json({ error: "communities_legacy_auth_unconfigured" }, { status: 503 });
      }
      const authorization = requireCronSecret(req);
      if (authorization) return authorization;
      if (!await legacyCommunitiesOwner(controlUrl, Deno.env.get("UK_AQ_EDGE_UPSTREAM_SECRET"))) {
        return Response.json({ error: "communities_owner_fenced" }, { status: 503 });
      }
    }
  }
  return await handleCommunitiesRequest(req);
}, localIngestPort ? { hostname: "127.0.0.1", port: Number(localIngestPort) } : undefined);
