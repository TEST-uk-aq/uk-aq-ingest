FROM denoland/deno:2.5.0

WORKDIR /app

COPY deno.json /app/deno.json

# Cloud Run runner (service invokes run_job.ts per request)
COPY workers/uk_aq_openaq_cloud_run/run_job.ts /app/workers/uk_aq_openaq_cloud_run/run_job.ts
COPY workers/uk_aq_openaq_cloud_run/run_service.ts /app/workers/uk_aq_openaq_cloud_run/run_service.ts
COPY workers/shared/dropbox_error_log.ts /app/workers/shared/dropbox_error_log.ts

# Reuse existing OpenAQ ingest implementation + shared helpers.
COPY supabase/functions/ingest_openaq/poll_policy.ts /app/runtime/ingest_openaq/poll_policy.ts
COPY supabase/functions/ingest_openaq/poll_policy.ts /app/supabase/functions/ingest_openaq/poll_policy.ts
COPY supabase/functions/ingest_openaq/index.ts /app/runtime/ingest_openaq/index.ts
COPY supabase/functions/ingest_openaq/ingestdb_observation_write.mjs /app/runtime/ingest_openaq/ingestdb_observation_write.mjs
COPY supabase/functions/ingest_openaq/openaq_budget_database.ts /app/runtime/ingest_openaq/openaq_budget_database.ts
COPY supabase/functions/_shared/retention.mjs /app/runtime/_shared/retention.mjs
COPY supabase/functions/_shared/cache.ts /app/runtime/_shared/cache.ts
COPY supabase/functions/_shared/fetch_egress_patch.ts /app/runtime/_shared/fetch_egress_patch.ts
COPY supabase/functions/_shared/egress_metrics.ts /app/runtime/_shared/egress_metrics.ts
COPY supabase/functions/_shared/observs_client.ts /app/runtime/_shared/observs_client.ts
COPY supabase/functions/_shared/ingestdb_observation_writer.mjs /app/runtime/_shared/ingestdb_observation_writer.mjs
COPY supabase/functions/_shared/ingest_retention.ts /app/runtime/_shared/ingest_retention.ts
COPY supabase/functions/_shared/fetch_egress_patch.ts /app/supabase/functions/_shared/fetch_egress_patch.ts
COPY supabase/functions/_shared/egress_metrics.ts /app/supabase/functions/_shared/egress_metrics.ts

ENV PORT=8000
ENV OPENAQ_LOCAL_PORT=8000
ENV OPENAQ_SHARED_BUDGET_TRANSPORT=database

RUN deno cache \
  --config=/app/deno.json \
  --no-lock \
  /app/runtime/ingest_openaq/index.ts \
  /app/runtime/ingest_openaq/openaq_budget_database.ts \
  /app/workers/uk_aq_openaq_cloud_run/run_job.ts \
  /app/workers/uk_aq_openaq_cloud_run/run_service.ts

CMD ["deno", "run", "--allow-env", "--allow-net", "--allow-read", "--allow-write", "--allow-run", "/app/workers/uk_aq_openaq_cloud_run/run_service.ts"]
