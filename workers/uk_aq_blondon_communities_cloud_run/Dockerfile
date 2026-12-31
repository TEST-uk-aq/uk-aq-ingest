FROM denoland/deno:2.9.9@sha256:e67caa938875cd44bfa65eb1eca61b5a3f8468da63180d0bdbec293523af3458

# The protected candidate deploy gate remains closed pending independent runtime isolation assurance.

WORKDIR /app

COPY deno.json /app/deno.json
COPY deno.lock /app/deno.lock

# Cloud Run service runner
COPY workers/uk_aq_blondon_communities_cloud_run/run_job.ts /app/workers/uk_aq_blondon_communities_cloud_run/run_job.ts
COPY workers/uk_aq_blondon_communities_cloud_run/run_service.ts /app/workers/uk_aq_blondon_communities_cloud_run/run_service.ts
COPY workers/uk_aq_blondon_communities_cloud_run/observs_publish_broker.ts /app/workers/uk_aq_blondon_communities_cloud_run/observs_publish_broker.ts
COPY workers/shared/dropbox_error_log.ts /app/workers/shared/dropbox_error_log.ts

# Reuse existing BL ingest implementation + shared helpers.
COPY supabase/functions/ingest_breathelondon/index.ts /app/runtime/ingest_blondon_communities/index.ts
COPY supabase/functions/ingest_breathelondon/ingest.ts /app/runtime/ingest_blondon_communities/ingest.ts
COPY supabase/functions/ingest_breathelondon/ownership.ts /app/runtime/ingest_blondon_communities/ownership.ts
COPY supabase/functions/ingest_breathelondon/ownership.ts /app/supabase/functions/ingest_breathelondon/ownership.ts
COPY supabase/functions/ingest_breathelondon/breathelondon_database.ts /app/runtime/ingest_blondon_communities/breathelondon_database.ts
COPY supabase/functions/ingest_breathelondon/poll_policy.ts /app/runtime/ingest_blondon_communities/poll_policy.ts
COPY supabase/functions/ingest_breathelondon/cloud_run_ingest.ts /app/runtime/ingest_blondon_communities/cloud_run_ingest.ts
COPY supabase/functions/ingest_breathelondon/cloud_run_node_postgres_adapter.ts /app/runtime/ingest_blondon_communities/cloud_run_node_postgres_adapter.ts
COPY supabase/functions/ingest_breathelondon/performance_diagnostics.ts /app/runtime/ingest_blondon_communities/performance_diagnostics.ts
# ingest.ts is copied to /app/runtime/ingest_blondon_communities, so its
# ../../../shared import resolves to /shared inside the image.
COPY shared/blondon_communities_reference.mjs /shared/blondon_communities_reference.mjs
COPY supabase/functions/_shared/retention.mjs /app/runtime/_shared/retention.mjs
COPY supabase/functions/_shared/cache.ts /app/runtime/_shared/cache.ts
COPY supabase/functions/_shared/fetch_egress_patch.ts /app/runtime/_shared/fetch_egress_patch.ts
COPY supabase/functions/_shared/egress_metrics.ts /app/runtime/_shared/egress_metrics.ts
COPY supabase/functions/_shared/service_egress_metrics.ts /app/runtime/_shared/service_egress_metrics.ts
COPY supabase/functions/_shared/observs_client.ts /app/runtime/_shared/observs_client.ts
COPY supabase/functions/_shared/ingestdb_observation_writer.mjs /app/runtime/_shared/ingestdb_observation_writer.mjs
COPY supabase/functions/_shared/ingest_retention.ts /app/runtime/_shared/ingest_retention.ts
COPY supabase/functions/_shared/blondon_communities_db_config.ts /app/runtime/_shared/blondon_communities_db_config.ts
COPY supabase/functions/_shared/fetch_egress_patch.ts /app/supabase/functions/_shared/fetch_egress_patch.ts
COPY supabase/functions/_shared/egress_metrics.ts /app/supabase/functions/_shared/egress_metrics.ts
COPY supabase/functions/_shared/service_egress_metrics.ts /app/supabase/functions/_shared/service_egress_metrics.ts
COPY supabase/functions/_shared/blondon_communities_db_config.ts /app/supabase/functions/_shared/blondon_communities_db_config.ts

ENV PORT=8080
ENV BLONDON_COMMUNITIES_LOCAL_PORT=8000
ENV DENO_DIR=/deno-dir

RUN deno cache \
  --no-config \
  --lock=/app/deno.lock \
  --frozen \
  /app/runtime/ingest_blondon_communities/index.ts \
  /app/runtime/ingest_blondon_communities/breathelondon_database.ts \
  /app/runtime/ingest_blondon_communities/cloud_run_ingest.ts \
  /app/runtime/ingest_blondon_communities/cloud_run_node_postgres_adapter.ts \
  /app/workers/uk_aq_blondon_communities_cloud_run/run_job.ts \
  /app/workers/uk_aq_blondon_communities_cloud_run/run_service.ts

RUN test -f /app/uk_aq_approved_graph.json || deno info --json --no-config --lock=/app/deno.lock --frozen \
  /app/runtime/ingest_blondon_communities/index.ts > /app/uk_aq_approved_graph.json

RUN deno info --json --no-config --lock=/app/deno.lock --frozen \
  /app/runtime/ingest_blondon_communities/index.ts > /tmp/uk_aq_candidate_graph.json && \
  deno eval --no-config --lock=/app/deno.lock --frozen \
  'const read = (path) => JSON.parse(Deno.readTextFileSync(path)); const baseline = read("/app/uk_aq_approved_graph.json"); const candidate = read("/tmp/uk_aq_candidate_graph.json"); if (!Array.isArray(baseline.modules) || !Array.isArray(candidate.modules) || baseline.modules.length === 0 || candidate.modules.length === 0 || candidate.modules.some((item) => !new Set(baseline.modules.map((entry) => entry.specifier)).has(item.specifier) || item.error)) throw new Error("Candidate import graph exceeds reviewed baseline or contains errors");'

RUN deno info --json --no-config --lock=/app/deno.lock --frozen \
  /app/runtime/ingest_blondon_communities/cloud_run_ingest.ts > /tmp/uk_aq_cloud_run_candidate_graph.json && \
  deno info --json --no-config --lock=/app/deno.lock --frozen \
  /app/runtime/ingest_blondon_communities/cloud_run_node_postgres_adapter.ts > /tmp/uk_aq_node_postgres_adapter_graph.json && \
  deno eval --no-config --lock=/app/deno.lock --frozen \
  'const read = (path) => JSON.parse(Deno.readTextFileSync(path)); const bootstrap = read("/tmp/uk_aq_cloud_run_candidate_graph.json"); const adapter = read("/tmp/uk_aq_node_postgres_adapter_graph.json"); const bootstrapModules = bootstrap.modules ?? []; const adapterModules = adapter.modules ?? []; const packages = Object.keys(adapter.npmPackages ?? {}); const hasPinnedPg = (modules) => modules.some((item) => item.specifier === "npm:/pg@8.23.1"); if (!bootstrapModules.length || bootstrapModules.some((item) => item.error) || !hasPinnedPg(bootstrapModules) || !adapterModules.length || adapterModules.some((item) => item.error) || !hasPinnedPg(adapterModules) || !packages.includes("pg@8.23.1") || packages.some((name) => name === "pg-native" || name.startsWith("pg-native@"))) throw new Error("Cloud Run import graph is incomplete or contains an unapproved PostgreSQL adapter");'

CMD ["deno", "run", "--cached-only", "--no-config", "--lock=/app/deno.lock", "--frozen", "--no-prompt", "--allow-env", "--allow-net", "--allow-run=deno,sh", "/app/workers/uk_aq_blondon_communities_cloud_run/run_service.ts"]
