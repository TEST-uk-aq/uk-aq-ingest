# Breathe London Communities Worker and Durable Object

This is the TEST implementation of the [Communities Cloudflare migration contract](https://github.com/TEST-uk-aq/uk-aq-system-docs/blob/aedce57bee7bd68cc937874bf0b7baee0ff437f9/system_docs/ingest/blondon_communities_cloudflare_durable_object_contract.md). Its original approval is `d4e017ca01b1741905532bcfcdd5d0a1d8abcaa3`. The commands below require separate operator authority and an explicitly selected TEST account, IngestDB, GCP project, Dropbox root and scheduler.

## Runtime and ownership

The existing Ingest scheduler job retains its D1 job key, cron and Cloud Run destination. With the `COMMUNITIES_INGEST` service binding, dispatch follows the private object's durable owner record. An explicit `cloud_run` result is the only binding result that dispatches to Cloud Run. The private Worker has no public route, preview URL or separate cron. The scheduler protects the operator routes with its existing trigger credential and the non-mutating ownership lookup with its existing upstream credential.

There is one SQLite object named `blondon_communities` per Worker namespace. It starts paused. The owner and epoch survive restarts. Pausing closes admissions to both runtimes and lets an admitted run finish. Changing owners requires a paused, empty object and the current epoch. The Cloud Run service, Edge entry point and standalone Python runner consult the same owner gate when configured. The operator must install the guard on every legacy write entry point and verify that earlier revisions, jobs and operator invocations have drained before enabling the DO. The legacy connector's `google_cloud_run` scheduler configuration is retained for rollback. The SQLite owner record decides which runtime may accept work.

A run claims the connector once and takes one ordered station selection from the existing RPC. Each work alarm takes at most two station references from that selection and loads current reference and checkpoint state. The TypeScript connector maintains station and species attempts, per-batch observation and progress commits, secondary delivery, latest values, and final checkpoints. Each DO segment runs with its own direct transaction-pooler socket. The DO stores the plan, cursor, run totals and bounded receipt state. Observation and raw source data are kept in request memory. Dropbox log and raw uploads, when configured, use the existing folders and link the separate parts using the run UUID and station offset. The regular downstream writer continues to own delivery receipts.

Preparation, planning, station work and final reporting use separate alarms. A watchdog persisted before remote mutations protects recovery after eviction. An interrupted station segment stops that logical run after its unsettled window. The next eligible run uses committed checkpoint state and the existing source overlap. It can replay those observations idempotently. The DO does not advance the station cursor for the interrupted segment. It will make at most one INSERT attempt for an IngestDB run receipt, since the current table has no unique connector/start key. A retry reads back the receipt and conditionally finishes the connector claim. The operator's status shows `reporting_failed` if the receipt outcome or claim cannot be reconciled.

## Bindings and permissions

Use environment-local values and the same effective configuration as the current TEST Cloud Run owner. Supply non-secret settings via an operator-reviewed Wrangler configuration or Worker variables. Bind the following values through the existing protected TEST secret mechanism.

| Purpose | Required bindings |
| --- | --- |
| Primary ingestion | `SUPABASE_URL`, `SB_SECRET_KEY`, `UK_AQ_GCP_CLOUD_RUN_DATABASE_URL`, `INGESTDB_RETENTION_DAYS` |
| Source and transport | `BLONDON_COMMUNITIES_API_KEY`, `BLONDON_COMMUNITIES_BASE_URL`, `BLONDON_COMMUNITIES_CONNECTOR_CODE=blondon_communities`, `BLONDON_COMMUNITIES_WRITE_PROFILE=all_database`, `BLONDON_COMMUNITIES_TIMESERIES_READ_TRANSPORT=database` |
| Environment and Dropbox | `UK_AQ_ENV_NAME`, `UK_AQ_DROPBOX_ROOT`, `DROPBOX_APP_KEY`, `DROPBOX_APP_SECRET`, `DROPBOX_REFRESH_TOKEN`, `BLONDON_COMMUNITIES_DROPBOX_UPLOAD_SOURCE=cloudflare_worker`. Set the existing Communities raw and error Dropbox allowlist URLs to their current TEST values where used. |
| Existing secondary mode | Set `OBSERVS_WRITE_MODE` explicitly. For `pubsub_only`, bind `GCP_PROJECT_ID`, `GCP_OBSERVS_PUBSUB_TOPIC` and `BLONDON_COMMUNITIES_GOOGLE_SERVICE_ACCOUNT_JSON`. For `direct`, bind `OBS_AQIDB_SUPABASE_URL` and `OBS_AQIDB_SECRET_KEY`. `outbox_only` uses the existing IngestDB outbox. |
| Existing polling and monitoring overrides | Copy applicable Cloud Run polling, request-payload, service, schema, secondary chunk/retry and egress-metric settings. With service egress metrics enabled, bind the existing environment-local metrics endpoint and scoped key. |
| Service binding and legacy fence | The Ingest scheduler gets `COMMUNITIES_INGEST`, targeting the exact private TEST Worker in the same account. Preserve `SCHEDULER_DB`, `UK_AQ_SCHEDULER_TRIGGER_SECRET` and `UK_AQ_EDGE_UPSTREAM_SECRET`. Cloud Run, the Communities Edge function and approved standalone invocations receive `BLONDON_COMMUNITIES_OWNER_CONTROL_URL` set to the scheduler's HTTPS `/communities/owner` endpoint, and its existing upstream credential. |

Use the existing TEST function-only database role on port 6543, with TLS certificate verification and named prepared statements disabled. Keep the existing REST permissions for connector state, station selection, references, health, reads and reporting. The runtime expects the deployed canonical RPCs and grants. This change needs no PostgreSQL schema or permission expansion. For Pub/Sub, use the same topic and existing subscriber. The Worker-specific Google identity needs only `roles/pubsub.publisher` on that topic. The OAuth assertion uses the configured service-account key and short-lived Google access tokens, following the Latest Snapshot pattern. Use an approved key lifecycle and a Worker secret. Preserve the Cloud Run identity and grants for rollback.

## Provision and deploy in TEST

Run from the Ingest repository root. Set the following operator variables to exact reviewed TEST resource names. `CF_COMMUNITIES_WORKER` is the private Worker name, `TEST_COMMUNITIES_SECRETS_JSON` is an operator-protected JSON file containing only this Worker's secret bindings, and `TEST_SCHEDULER_D1` is the current Ingest scheduler database name. Set the usual Wrangler authentication using the operator's Free account and scoped Workers Scripts permissions. D1 configuration changes require D1 write permission. Keep normal GCP deploy and publisher credentials separate.

1. Verify the TEST schema grants for the Communities timeseries read, compact v1 observation write, compact latest-value update, and station and species checkpoint RPCs. Verify the pooler hostname is reachable from Workers TCP egress, presents a publicly trusted certificate and does not require a fixed source IP or channel binding. Compare shared account quota headroom before provisioning.
2. If a dedicated publisher is required, create or select it and grant topic-local publisher access. The service account and topic below are names, supplied from reviewed TEST configuration. Prepare the service-account secret through the approved key procedure.

   ```bash
   gcloud iam service-accounts create "$COMMUNITIES_PUBLISHER_NAME" --project "$GCP_PROJECT_ID"
   gcloud pubsub topics add-iam-policy-binding "$GCP_OBSERVS_PUBSUB_TOPIC_ID" \
     --project "$GCP_PROJECT_ID" \
     --member "serviceAccount:$COMMUNITIES_PUBLISHER_EMAIL" \
     --role roles/pubsub.publisher
   ```

3. Copy the Worker TOML and add a `[vars]` table with the reviewed non-secret values. Put the rendered file next to `wrangler.toml` in a private operator workspace or give it an absolute entry point. Run Wrangler from the application directory so the custom build resolves its local package. Retain the `new_sqlite_classes` migration, no public routes, no preview URLs and no cron. Use the reviewed name consistently for future deployments.

   ```bash
   npm --prefix workers/uk_aq_blondon_communities_do ci
   wrangler deploy --cwd workers/uk_aq_blondon_communities_do \
     --config "$TEST_COMMUNITIES_WRANGLER_CONFIG" --name "$CF_COMMUNITIES_WORKER" \
     --secrets-file "$TEST_COMMUNITIES_SECRETS_JSON"
   ```

4. Render the existing TEST scheduler Wrangler configuration with its current Worker name, entry point, D1 binding, cron, routes and secrets. Include the following service binding, replacing the service with the reviewed private TEST Worker. Record the exact target in the TEST `BLONDON_COMMUNITIES_WORKER_NAME` variable so the scheduler deploy workflow retains the binding. The checked-in scheduler job configuration continues to describe the current cadence and Cloud Run rollback target.

   ```toml
   [[services]]
   binding = "COMMUNITIES_INGEST"
   service = "<reviewed private TEST Worker name>"
   ```

   ```bash
   wrangler deploy --config "$TEST_INGEST_SCHEDULER_WRANGLER_CONFIG" --keep-vars
   node workers/uk_aq_blondon_communities_do/control.mjs status
   ```

   Expect `owner=paused`, `in_flight=false` and `run=null` on first deployment. The client reads `BLONDON_COMMUNITIES_OWNER_CONTROL_URL` and `UK_AQ_SCHEDULER_TRIGGER_SECRET` from its process environment. Use its returned epoch for each subsequent control call. No calls to the source or databases are required to read this status.

5. In the paused window, stop legacy manual invocations and any workflow that can deploy or call an ungated image. Confirm the outgoing run and invocations have drained. Build and deploy the gated Cloud Run image using the existing artifact repository and retain the previous revision details. The update preserves the service configuration; pin the image by digest if the repository allows tag reuse. Keep existing IAM and the upstream secret binding.

   ```bash
   docker build --platform linux/amd64 -f workers/uk_aq_blondon_communities_cloud_run/Dockerfile -t "$TEST_COMMUNITIES_GATED_IMAGE" .
   docker push "$TEST_COMMUNITIES_GATED_IMAGE"
   gcloud run services update "$GCP_BLONDON_COMMUNITIES_SERVICE_NAME" \
     --project "$GCP_PROJECT_ID" --region "$GCP_REGION" \
     --image "$TEST_COMMUNITIES_GATED_IMAGE" \
     --update-env-vars "BLONDON_COMMUNITIES_OWNER_CONTROL_URL=$BLONDON_COMMUNITIES_OWNER_CONTROL_URL" \
     --no-traffic
   gcloud run services update-traffic "$GCP_BLONDON_COMMUNITIES_SERVICE_NAME" \
     --project "$GCP_PROJECT_ID" --region "$GCP_REGION" \
     --to-revisions "$TEST_COMMUNITIES_GATED_REVISION=100" --clear-tags
   ```

   Set the same owner URL for subsequent Communities Cloud Run deployments via the TEST variable inventory. Use the approved TEST launcher or secret store to provide the existing `BLONDON_COMMUNITIES_OWNER_CONTROL_URL`, `UK_AQ_EDGE_UPSTREAM_SECRET` and `SB_UK_AQ_CRON_SECRET` in the process environment. Run these commands from the Ingest repository root for an existing Edge deployment. Provisioning validates the cron credential before updating any bindings. Deploy only this Edge function with its existing JWT configuration.

   ```bash
   python3 scripts/uk_aq_set_edge_secrets.py "$TEST_INGEST_PROJECT_REF" \
     BLONDON_COMMUNITIES_OWNER_CONTROL_URL UK_AQ_EDGE_UPSTREAM_SECRET &&
     supabase functions deploy ingest_breathelondon --project-ref "$TEST_INGEST_PROJECT_REF"
   ```

   Verify authenticated legacy mutation calls are fenced while paused and the gated revision reports no in-flight work. Verify any earlier Cloud Run jobs or tagged routes and standalone scripts cannot admit mutations. For standalone scripts, require the gated checkout and owner URL in the approved launcher or suspend the launcher. Allow outstanding requests their full provider/app timeout and verify IngestDB has no active Communities claim before starting the incoming runtime. A paused scheduler alone cannot establish this.

## Cut over and roll back

The existing D1 job can remain enabled after the guard is installed. For an explicit scheduling hold, use the following one-row command and retain its original enabled value.

```bash
wrangler d1 execute "$TEST_SCHEDULER_D1" --remote --config "$TEST_INGEST_SCHEDULER_WRANGLER_CONFIG" \
  --command "UPDATE scheduler_jobs SET enabled = 0 WHERE job_key = 'uk_aq_blondon_communities';"
```

While paused, verify the actual scheduler destination and both owners' mutation fences. For the first transition, the gated Cloud Run revision can first be enabled with `control.mjs cloud_run EPOCH` and verified through one existing scheduled run. Pause and drain it again before enabling the DO.

```bash
node workers/uk_aq_blondon_communities_do/control.mjs status
node workers/uk_aq_blondon_communities_do/control.mjs pause "$CURRENT_EPOCH"
node workers/uk_aq_blondon_communities_do/control.mjs status
node workers/uk_aq_blondon_communities_do/control.mjs durable_object "$PAUSED_EPOCH"
```

Enable only when the gate reports paused and empty, Cloud Run and other legacy invocations are drained, an authenticated legacy run is denied, and the IngestDB claim has ended. A 409 `owner_busy` on pause means the current segment is still settling. Retry the pause with the latest reported epoch. Restore the original D1 job enabled value after exclusive ownership is confirmed. If it was `1`, use the same D1 command with `SET enabled = 1`. Leave the job cron and URL as they were. A manual due-checked TEST admission is `node workers/uk_aq_blondon_communities_do/control.mjs manual`. Expect `accepted` or an explicit skipped state. Admission and completed ingestion are separate; inspect the durable status and IngestDB run receipt.

For rollback, pause using the current epoch, wait for `run=null` and `in_flight=false`, verify the authoritative claim and settle any out-of-process effects, then enable the known-good **gated** Cloud Run revision. Ensure it is the sole serving revision and restore the original scheduler job enabled value.

```bash
node workers/uk_aq_blondon_communities_do/control.mjs pause "$CURRENT_EPOCH"
node workers/uk_aq_blondon_communities_do/control.mjs status
node workers/uk_aq_blondon_communities_do/control.mjs cloud_run "$PAUSED_EPOCH"
```

If the status reports `reporting_failed`, leave admissions paused. Check `uk_aq_core.connectors` and `uk_aq_core.uk_aq_ingest_runs` for the returned connector and run start. Check that all in-flight work has ended. An authorised `control.mjs reconcile EPOCH` repeats the bounded claim/receipt read-back while paused. If an unconfirmed receipt insert left no row, the object remains blocked until the operator establishes the missing outcome and reconciles the authoritative record. Preserve the evidence and the current checkpoints; do not reset them or switch to an ungated revision to clear the error.

## Real TEST acceptance

Capture the existing Cloud Run baseline and account usage over comparable periods. After cutover, verify real busy and quiet scheduled runs, a due-checked manual run, current checkpoint recovery/catch-up and restoration to Cloud Run. Confirm selection order, species and windows, source request volume, observation eligibility, primary and progress commits, final attempts and latest values. Reconcile observations, secondary publication, writer acknowledgements and ObsAQIDB receipts by identity and timestamp. Check the Dropbox raw/log parts and error reports, and the single logical run status, metrics and health records.

Exercise eviction or restart between completed segments and interruption during a segment on approved TEST traffic. Confirm the cursor resumes only from a committed segment, an uncertain segment becomes partial or failed, and another owner cannot write before the interrupted work settles. Verify Worker/DO requests, per-invocation CPU and subrequests, simultaneous connections, memory, alarms, row writes, duration and account headroom. Compare aggregate cost and workload with the previous owner across comparable billing windows, including Pub/Sub, Dropbox operation frequency and pooler churn. These are operational acceptance steps for the separately authorised deployment.
