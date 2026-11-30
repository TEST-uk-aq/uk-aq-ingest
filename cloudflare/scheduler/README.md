# UK AQ Ingest Cron Scheduler

This directory contains the generic D1-backed Cloudflare scheduler for ingest
Cloud Run services and Daily Stations.

## Runtime

- Worker: `uk-aq-cron-scheduler-ingest`
- D1 database: `uk_aq_cron_scheduler_ingest_db`
- D1 binding: `SCHEDULER_DB`
- Cloudflare cron: `* * * * *`
- Dispatch lead: 30 seconds
- Worker secrets: `UK_AQ_EDGE_UPSTREAM_SECRET` and
  `UK_AQ_SCHEDULER_TRIGGER_SECRET`

The Worker reads enabled jobs from `scheduler_jobs`, claims each `(job_key,
due_at)` once, and records scheduler runs and dispatch results in D1. Cloud Run
requests include `x-uk-aq-dispatch-secret`; secret values are never read from
`jobs.toml` or D1.

Cloudflare cron and authenticated `POST /run-if-due` calls share an atomic D1
UTC-minute claim. A duplicate trigger returns a bounded `already_claimed`
response and does not evaluate jobs or dispatch targets.

Ingest recovers from the latest finished scheduler evaluation window. If that
window contains multiple missed slots for one job, it selects only the latest
slot for that job in the recovery run.

## Configuration

`jobs.toml` is the reviewed desired configuration. D1 is the runtime source.
The config-sync workflow validates pull requests and applies idempotent upserts
after changes reach `main`. Deployment-managed Cloud Run URLs are preserved by
normal config syncs and are reconciled by each service deployment.

## Local validation

```bash
python3 cloudflare/scheduler/scripts/sync_jobs.py \
  --jobs-file cloudflare/scheduler/jobs.toml \
  --sql-file /tmp/ingest_scheduler_jobs.sql \
  --json-file /tmp/ingest_scheduler_jobs.json
node --test tests/cloudflare_scheduler_ingest.test.mjs
python3 -m unittest tests/test_cloudflare_scheduler_ingest_jobs_sync.py
```

No local validation command writes to remote D1.

## D1 schema ownership

`schemas/cloudflare_d1/ingest_scheduler.sql` in
[TEST Schema](https://github.com/TEST-uk-aq/uk-aq-schema) is the clean database
definition. Apply it to an empty Ingest D1, then sync the environment's
`jobs.toml`. The local numbered SQL migrations and seed describe historical
bootstrap and upgrade paths. Existing Ingest D1 databases that already
received migrations 0001–0004 use the additive upgrade below. The deploy
workflow verifies prerequisites without applying DDL.

## Bounded Daily Stations dispatch retries in TEST

This runbook operates the
[Ingest scheduler reliability contract](https://github.com/TEST-uk-aq/uk-aq-system-docs/blob/14ae76fc6ace7b2da650adc22c7879be22bfdd7d/system_docs/scheduling/ingest_scheduler_reliability_contract.md).
Only the existing 03:00 UTC `uk_uk_aq_stations_daily` job supports
`github_dispatch_retry_enabled = true`. Omission disables retries. The
workflow ref configured for this job must contain the slot input and
admission job before enabling the policy. Leave the input empty for an
ordinary manual run.

### Apply, deploy and activate

1. Merge the reviewed TEST Schema PR. From the TEST Ingest repository root,
   with the approved TEST Cloudflare credentials and reviewed Schema checkout
   beside it, confirm the Ingest D1 has historical migrations 0001–0004 and
   apply the additive migration once.

   ```bash
   npx --yes wrangler@4.121.0 d1 migrations list uk_aq_cron_scheduler_ingest_db \
     --remote --config cloudflare/scheduler/wrangler.toml
   npx --yes wrangler@4.121.0 d1 execute uk_aq_cron_scheduler_ingest_db \
     --remote --config cloudflare/scheduler/wrangler.toml \
     --file ../uk-aq-schema/schemas/migrations/20261130_003_cloudflare_d1_ingest_github_dispatch_retries.sql
   npx --yes wrangler@4.121.0 d1 execute uk_aq_cron_scheduler_ingest_db \
     --remote --config cloudflare/scheduler/wrangler.toml \
     --command "select job_key, github_dispatch_retry_enabled, github_dispatch_retry_generation from scheduler_jobs where job_key = 'uk_uk_aq_stations_daily'; select claim_token, retry_state, retry_attempts_json, next_reconcile_at, reconcile_stage from scheduler_dispatches limit 0;"
   ```

   Check that the four historical migrations are applied before proceeding
   with the upgrade command. The Daily Stations row should show `0` and
   `NULL` after the upgrade.

2. Set `TEST_OBS_AQIDB_ADMIN_URL` to the approved administrative connection
   for TEST ObsAQIDB. Apply the new admission migration and verify its grants.

   ```bash
   psql "$TEST_OBS_AQIDB_ADMIN_URL" -X -v ON_ERROR_STOP=1 \
     -f ../uk-aq-schema/schemas/migrations/20261130_004_obs_aqidb_stations_daily_admission.sql
   psql "$TEST_OBS_AQIDB_ADMIN_URL" -X -v ON_ERROR_STOP=1 \
     -c "select to_regclass('uk_aq_ops.stations_daily_execution_claims'), has_function_privilege('service_role', 'uk_aq_public.uk_aq_rpc_claim_stations_daily_execution(timestamptz,text,integer)', 'EXECUTE'), has_function_privilege('authenticated', 'uk_aq_public.uk_aq_rpc_claim_stations_daily_execution(timestamptz,text,integer)', 'EXECUTE');"
   ```

   Expect the table, `t`, and `f` respectively. The migration requests a
   PostgREST schema cache refresh.

3. Merge the reviewed TEST Ingest PR after both schemas are ready. The merge
   publishes the fenced workflow on `main` and triggers the scheduler deploy
   and disabled baseline sync. Check the deployment for the merge SHA
   completed successfully. If a manual deploy is needed, use
   `gh workflow run uk_aq_cloudflare_scheduler_ingest_deploy.yml --repo TEST-uk-aq/uk-aq-ingest --ref main`.
4. After a successful deploy, run baseline verification with
   `gh workflow run uk_aq_cloudflare_scheduler_ingest_config_sync.yml --repo TEST-uk-aq/uk-aq-ingest --ref main`.
   Verify the policy is still off, URLs match their deployment-owned values,
   and ordinary scheduler minutes continue.
5. In a separately authorised TEST configuration PR, add
   `github_dispatch_retry_enabled = true` only under
   `[jobs.uk_uk_aq_stations_daily]` in TEST `jobs.toml`. Its merge triggers
   sync. Verify the Daily Stations D1 policy is `1` with a 32-character
   generation and all Cloud Run policies are `0`. An unchanged sync retains
   the enabled generation. Disablement or a change to the configured job
   invalidates pending eligibility.

### Real TEST acceptance

Use distinct 03:00 UTC slots for these exercises. Record the Worker version,
original due time, D1 dispatch and attempt evidence, Actions run IDs, claim
row, and actual Daily Stations outcome.

1. Let a normal slot run after activation. Match the D1 initial 204 and one
   attempt to `UK-AQ Stations Daily Sync · <due_at>` in Actions. Verify an
   `admitted` log and one claim row for that run. Check reference stages,
   allowed source-specific warning gates, restoration of SOS and OpenAQ
   polling where paused, final IngestDB-to-ObsAQIDB reference mirror and
   ordinary Daily Task Health producer records.
2. On a separate day, use a temporary reviewed TEST-only Worker build to
   return a synthetic HTTP 503 instead of the outgoing fetch for
   `submitGitHubAttempt` in `github_retries.mjs`, scoped to the exact
   `slot.due_at` and the first attempt (`original === true`). Keep later
   POSTs and history reads real. To deploy that branch use
   `gh workflow run uk_aq_cloudflare_scheduler_ingest_deploy.yml --repo TEST-uk-aq/uk-aq-ingest --ref "$TEST_FAULT_BRANCH"`.
   Verify the original 503 is retained, a retry becomes eligible at or
   after 03:02, and a real subsequent POST is accepted and admits one
   producer. Re-deploy the reviewed `main` Worker after the exercise.
3. For accepted-response loss, use the same one-slot, first-attempt scope on
   a different day. Forward the original POST and throw a simulated
   transport error after the real 204. Leave history reads real. Expect an
   unknown original submission and either a matching/plausible run
   observation or a fenced retry if listing visibility lags. Verify one
   admitted producer. After the admitted run completes, separately
   dispatch a second TEST workflow with the exact same slot:

   ```bash
   gh workflow run uk_aq_stations_daily.yml --repo TEST-uk-aq/uk-aq-ingest \
     --ref main -f scheduler_due_at="$TEST_SLOT_DUE_AT"
   ```

   Expect `duplicate_suppressed`, a skipped `sync-stations` job, and no
   health row for that second run. Restore the reviewed Worker.
4. To check exhaustion, return 429 locally for every POST of one exact
   slot, without forwarding to GitHub. Expect four attempts at the
   bounded offsets and terminal `rejected` with `attempt_budget_exhausted`.
   If exercising a longer `Retry-After`, confirm the stored timestamp or
   terminal disposition when it exceeds the deadline. To check
   inconclusive history on another slot, use a local initial 503 and
   make only that slot's history requests unavailable. Expect bounded
   deferrals and `needs_operator_review`, with no retry POST. Restore
   the reviewed Worker after each exercise.
5. Confirm ordinary Cloud Run connector requests, including those due
   at the same time, keep their existing cadence and dispatch receipts.
   Inspect any Breathe London Nodes waiting-response and staged outcomes
   that occur naturally. Confirm Daily Task Health still reflects actual
   producer rows and the existing Missing deadline. Record which failure
   classes occurred during acceptance.

Example queries for the selected slot and UTC date:

```sql
-- TEST Ingest D1
select id, due_at, dispatch_status, response_status, response_preview,
       retry_state, retry_reason, retry_next_at, retry_deadline_at,
       retry_github_run_id, retry_attempts_json
from scheduler_dispatches
where job_key = 'uk_uk_aq_stations_daily' and due_at = '<due_at>';

-- TEST ObsAQIDB admin connection
select due_at, claimed_at, github_run_id, github_run_attempt
from uk_aq_ops.stations_daily_execution_claims
where due_at = '<due_at>'::timestamptz;

select scheduled_for_date, platform_run_id, status, started_at, finished_at
from uk_aq_ops.daily_task_runs
where task_key = 'ingest.stations_daily'
  and scheduled_for_date = '<UTC date>'::date
order by started_at;
```

### Rollback

1. Remove the opt-in or set it to `false` in TEST TOML and sync. To pause
   immediately while the config change is pending, run this from TEST
   Ingest and avoid syncing stale enabled TOML.

   ```bash
   npx --yes wrangler@4.121.0 d1 execute uk_aq_cron_scheduler_ingest_db \
     --remote --config cloudflare/scheduler/wrangler.toml \
     --command "update scheduler_jobs set github_dispatch_retry_enabled = 0, github_dispatch_retry_generation = null where job_key = 'uk_uk_aq_stations_daily';"
   ```

2. Verify the policy is off. An in-flight POST may still arrive. If
   necessary, restore the previous approved Worker version with
   `npx --yes wrangler@4.121.0 rollback "$PREVIOUS_TEST_WORKER_VERSION" --config cloudflare/scheduler/wrangler.toml`.
3. Retain the workflow fence, both additive schemas, and dispatch and
   admission records for queued runs and Actions reruns. Review those
   records and the actual producer status before starting any manual
   reconciliation.
