# UK AQ ingest coding-agent rules

## Credential security and confidentiality

These mandatory rules apply to all agents, tasks and environments (TEST, LIVE and shared infrastructure), including local/editor, cloud and controller-managed sessions. They apply before any repository search, configuration inspection or diagnostic command.

- Never expose actual secrets or credential values in agent-visible tool input/output, transcripts, prompts, reports, logs, screenshots, code, Git history or other artefacts. This includes passwords, API keys, access/refresh tokens, private keys, signing secrets, credential-bearing URLs, cookies and authentication headers. Do not repeat partial secret values or fingerprints as a substitute for redaction.
- Never read or display populated `.env` files, credential stores, secret-bearing configuration, shell environment dumps or raw authentication responses into agent context. Do not use unrestricted recursive searches, `cat`, `printenv`, `env`, shell tracing or verbose diagnostics that could expose secrets. Being Git-ignored does not make a file safe to inspect.
- Restrict discovery to known safe, explicitly selected paths or tracked source and reviewed non-secret metadata; exclude populated `.env*` files, local/private configuration, credential files, backups, logs, transcripts and archives from broad searches. Use variable names from reviewed configuration templates, `env-vars-master.csv`, environment-target mappings and documented configuration interfaces instead. Do not assume tracked files or templates are automatically secret-free.
- If credential presence or authentication must be checked for an authorised operation, use a narrowly scoped process that reports only non-sensitive variable names, configured/missing status, success/failure and safe diagnostics. Filter or suppress stdout and stderr before they reach the agent or transcript; never rely on redaction after exposure. If safe output cannot be guaranteed, stop that inspection and request operator assistance.
- Authorised application processes may consume credentials through existing environment variables, secret stores or bindings and send them only to their intended authenticated provider as necessary. Never interpolate credential values into agent-generated commands, command-line arguments, URLs or tool requests; do not broaden access or transfer secrets across environments. These rules do not authorise any new operational access.
- If an accidental disclosure occurs, stop the offending operation immediately, report the affected credential names, environment, exposure surface and known scope without reproducing any values, and recommend appropriate containment/rotation to the operator. Do not independently rotate credentials, delete evidence or resume unsafe inspection.

These protections take precedence over general search and diagnostic instructions. The cross-system policy is recorded in `system_docs/documentation_contract.md` in TEST System Docs.

## Local UK AQ Luna development workflow

Use Luna MCP delegation when it is enabled and available, in accordance with the applicable delegation contracts. If Luna MCP is disabled (enabled = false) or unavailable, perform the task directly within the current session without attempting to reconnect, re-enable or troubleshoot Luna. Continue to use dev-toolbox independently for supported deterministic operations.

- Follow the authoritative TEST System Docs, starting with `system_docs/overnight_development/README.md` and its linked deterministic toolbox and two-Mac contracts for Luna-specific behaviour. These instructions do not override this repository's active domain, archive, credential or Git rules.
- When an archive is required, use local `archive_ensure` once for the exact bounded batch of eligible source paths before editing; a complete `{"status":"done"}` is sufficient. No routine status or verification call afterwards. Request additional paths before editing them. Do not create archives for exempt files. Where the tool is absent, not yet enabled, or cannot support the repository's archive convention/scope, use the existing authorised repository archive procedure. If it reports an integrity, pre-change evidence or conflict failure, resolve that failure before editing; never bypass a failed safety check or replace an existing first copy.
- Sol owns the original user task: understand requirements, design, maximise sensible delegation to the sole Pro Luna executor, independently review and complete the task. Prefer Luna for eligible implementation, investigation, authorised TEST operations and corrective rework wherever reliable and efficient; direct Sol work is the exception and should have a concise reason. Discover actual available capabilities from MCP and current contracts. Use only installed, enabled and operationally accepted capabilities or the authorised manual path; do not assume future capabilities are available.
- Apply the same verified task-specific TEST authority to Sol and delegated Luna. Delegation itself neither grants new authority nor requires extra routine approval. Preserve existing explicit authorisation for Git publication, deployments and remote mutations, and all credential, environment and repository restrictions. Do not self-register, expand scope or bypass missing approval.
- After successful delegated launch, use one blocking deterministic `job_wait` call for up to 1800 seconds (30 minutes). While waiting, do no model-driven polling, repeated status/report calls or unrelated work for this task. If still running on timeout, wait again as needed or return control; do not resubmit or edit the delegated checkout. If busy before launch, report it and permit an explicit later attempt. No automatic retry queue.
- Keep local and delegated edits uncommitted and unstaged unless separately authorised. Leave a delegated repository to Luna until confirmed invocation exit and verified handover. Independently review actual changes and applicable operational evidence; avoid duplicating successful checks without reason. The operator coordinates single-writer use; different repositories can be developed independently and local deterministic work does not require the Pro.
- This preference creates no new executor, archive, remote, provider, Git or LIVE authority. Do not launch a model for deterministic work or use the manager MCP to bypass controller-managed or Codex Cloud restrictions.

This file is the active repository-level agent instruction set. `AGENTS_BASE.md` is retained as older reference material and is **not** a mandatory/default read. Where it differs, this file and active `system_docs/` contracts take precedence.

## Scope and authority

- This is a UK AQ TEST repository. Do not inspect, modify or propagate changes to LIVE unless the user explicitly asks for LIVE work.
- Keep work bounded to the requested connector/subsystem.
- Before implementation read:
  1. this file;
  2. the `TEST-uk-aq/uk-aq-system-docs` repository in the current multi-repository workspace, starting at `system_docs/SYSTEM_OVERVIEW.md`;
  3. the relevant area `README.md` selected by that router;
  4. only the broad/narrow contracts selected by that router;
  5. the implementation files actually in scope.
- Do not recursively preload all system docs, legacy docs, plans, drafts or archive material.
- Active `system_docs/` contracts are authoritative. Report conflicts with code/user requests rather than silently overriding them.
- Coding agents may read authoritative `system_docs/` in `TEST-uk-aq/uk-aq-system-docs` but MUST NOT edit/move/rename/delete it. If that repository is unavailable in the current workspace, report the missing prerequisite rather than using a copied fallback. Provide a concise Chat-mode documentation handover when implementation changes require contract updates.

## Default operating mode

Default is focused code/schema/non-system-doc implementation only.

Unless permitted by the environment-specific Git rules below or explicitly authorised for that specific operation, do **not**:

- create/amend commits, push, create branches or PRs except as permitted by the environment-specific Git rules below;
- execute SQL or apply migrations against TEST/LIVE databases;
- deploy Supabase functions, Cloud Run, Workers or workflows;
- run backfills, reconciliations, bulk/long-running jobs or destructive data operations;
- change GCP, Supabase, Cloudflare, R2, Dropbox or GitHub settings;
- run broad external-API fetches or repeatedly inspect cloud logs.

When external work is required but not authorised, make repository changes only and provide exact manual commands, expected output, rollback notes and real TEST validation steps.

## Git and pull-request authorisation

The permitted Git workflow depends on where the agent is running.

### Local/editor agents

For agents operating in a local checkout, including VS Code Codex:

- A request to implement, fix, change or update code authorises the required bounded TEST working-tree edits without further confirmation.
- Leave implementation changes uncommitted in the local working tree for the user to inspect.
- Do not create or amend commits.
- Do not push any local commit or branch to GitHub.
- Do not create a pull request from the local checkout.
- Do not push directly to `main`.
- Fetching from remotes, inspecting remote branches and checking out an existing branch are permitted when needed for the requested task, provided unrelated local work is not overwritten or discarded.
- If the user explicitly requests a particular local Git operation in the current task, perform only that named operation. A request to implement code alone never authorises commit or push.

### Controller-managed overnight agents

<!-- uk-aq-overnight-authority: system_docs/overnight_development/contract.md -->

- Only an explicitly operator-authorised controller-managed overnight run uses this mode. The ordinary interactive local/editor defaults above remain unchanged, including interactive VS Code work on Ingest.
- Read the future Overnight Development contract via the authoritative system overview and `system_docs/overnight_development/README.md` before implementing or operating this mode.
- Where the current run explicitly authorises the named TEST repository and branch creation, commits, pushes and PRs, the agent may perform those operations on its dedicated overnight development branch and open/update a PR targeting TEST `main`. No direct push to main, force push, merge or LIVE operation.
- Explicitly authorised bounded classes of TEST deployments and operational actions may be performed within that run without repeated approval; do not infer remote-operation authority from code or Git authority. Candidate-branch deployment must be supported and authorised.
- Keep the execution boundary and run-specific permissions required by the contract. If an approach is blocked, record it and continue other compliant work; do not weaken any active domain contract or edit authoritative system docs.
- This mode is future TEST operational authority, not permission to activate unattended operation before its applicable local and provider-side execution boundaries are demonstrated. Preserve the active ingest contracts, including checkpoint durability, source quotas and recovery semantics.

### Codex Cloud agents

For agents operating in Codex Cloud:

- A request to implement, fix, change or update TEST code authorises the bounded cloud working-tree edits needed for that task without further confirmation.
- For completed implementation work, create a working branch, commit the intended changes, push that branch and create a pull request targeting the TEST repository's `main` branch.
- If the task is already associated with an open pull request, update that existing PR branch instead of creating another PR.
- No separate post-implementation confirmation is required to create or update the PR.
- Never push directly to `main`.
- Never merge the pull request.
- Never deploy as a consequence of creating or updating the pull request.
- Stop after the PR has been created or updated and report the PR, branch and commit details.

### ChatGPT in Chat mode

For ChatGPT operating in Chat mode with repository/GitHub tools:

- A request to implement, fix, change or update TEST code, configuration or documentation authorises the bounded repository edits and commits needed for that task without further confirmation.
- **Whenever ChatGPT in Chat mode commits and pushes to an online repository, it MUST commit and push to that repository's `main` branch, irrespective of change size.** This is the user's standing project instruction; never create or push a non-`main` branch for ChatGPT's own commits.
- A bounded user request to update TEST code, configuration or authoritative documentation authorises the necessary Chat-mode GitHub edits and direct-`main` commits without separate confirmation. Preserve existing safeguards for repository scope, high-risk implementation, pre-change reports and operational actions.
- Do not create a pull request by default. Create a PR only when the user explicitly asks for one in the current task. If a requested change cannot safely be committed directly to `main`, stop and report the blocker rather than silently switching to a different branch.
- Never merge a pull request unless the user explicitly asks for the merge in the current task.
- Never deploy or perform remote operational/data mutations merely because repository changes were requested.

### Common restrictions

Local/editor agents and Codex Cloud agents must not push directly to `main` unless the user explicitly authorises that specific action in the current task.

ChatGPT in Chat mode uses `main` for every authorised GitHub commit/push, including substantial changes. This standing project instruction does not authorise merging PRs, deploying, altering LIVE or performing remote operational/data mutations; those actions remain separately gated.

No agent may merge a PR, deploy, modify LIVE, or perform remote operational/data mutations unless the user explicitly authorises that specific action in the current task.

The user may explicitly narrow the permitted Git behaviour for the current task; a narrower current-task instruction takes precedence over these defaults.

Authorisation from an earlier task does not carry forward for exceptional operations such as larger direct-`main` writes, merging, deployment, LIVE work or remote operational mutation.

## Validation policy

Before deployment, run only the smallest fast local checks needed for structural viability, such as syntax/type parsing or one directly relevant deterministic check.

Do not create tests or run broad suites by default. A targeted pre-deployment check is justified only for a specific high-risk boundary that normal TEST operation cannot safely expose, such as destructive schema/data behaviour or message acknowledgement.

Functional validation happens after deployment through real TEST operations. Do not add speculative fixture programmes, shadow comparisons, soak tests or exhaustive edge-case suites unless explicitly requested.

## Archive safety

- Archive paths are retired for active execution; never add archive fallbacks to active scripts/workers/default runners.
- Before a substantial or high-risk change to active non-test implementation code, preserve the exact pre-change in-scope code under the repository's existing dated `archive/` convention, preserving relative paths where practical.
- Archive each source file at most once per calendar day and reuse today's copy.
- Do not create code-style archives for system/non-system documentation, tests/fixtures/test data, generated output, logs, caches, build/dependency artefacts or other non-code files.
- Existing archive files are reference/rollback only and MUST NOT be modified or executed.

## Schema and environment configuration

- Canonical SQL DDL belongs in sibling `TEST-uk-aq-schema/schemas/`; existing-database migrations belong in its active `schemas/migrations/` structure. Do not make ingest-local SQL the sole canonical definition.
- Reuse existing environment variables/secrets/configuration before creating new names.
- When an ingest environment variable is added/removed/renamed, keep both the ops `env-vars-master.csv` and this repo's `config/uk_aq_github_env_targets.csv`/environment sync tooling aligned as applicable.
- New/changed Supabase edge functions must remain represented in the active deploy workflow.
- Supabase PostgreSQL 17 in this project does not support TimescaleDB; do not propose TimescaleDB/hypertables as an implementation path.

## Repository terminology

- Preserve `UK-AIR SOS` as the external service name.
- Use `timeseries` rather than `sensors` for code/data identities.
- Prefer `uk_aq` naming for project-owned files/code. Connector/network identity and source-prefix rules are governed by the active ingest contracts, not duplicated here.

## Reporting

After implementation report:

- files changed;
- relevant contract behaviour changed or preserved;
- structural checks run;
- manual schema/deploy/run commands if required;
- post-deployment real TEST validation;
- rollback considerations;
- documentation handover needed, if any.

If no implementation files changed, say so.

## Search

Prefer `grep` for text search/file discovery; do not use `rg` unless explicitly requested.
## Model and operational execution efficiency

Follow the common authority in `system_docs/documentation_contract.md#model-and-operational-execution-efficiency`; these bullets summarise its application here.

- Minimise unnecessary model inference during deterministic execution and waiting. Prefer deterministic scripts and tools for repetitive operations, evidence collection, calculations and log summaries.
- Do not repeatedly query remote storage, databases or other services just to establish routine progress. Use persistent logs and durable completion results for long-running deterministic work wherever practical.
- Prefer blocking waits or completion notifications. If neither is available, leave at least 30 minutes between routine AI-driven progress checks. Use shorter intervals only when needed for safety, failure investigation or timely operator intervention, and state the reason. This interval does not apply to deterministic health checks, lock heartbeats, allowance monitoring or other existing safety mechanisms.
- Keep tool output compact and relevant. Extract summaries and changes deterministically instead of repeatedly loading complete inventories, logs or reports into model context. Do not repeat completed inspections, investigations or preparation without a specific reason. Prefer a fresh conversation with a concise handover for a distinct major work stage where practical.

### Luna delegation efficiency

Follow `system_docs/overnight_development/contract.md#delegation-efficiency-and-future-refinements-18-december-2026` for Luna-specific authority and refinements.

- Delegate only when there is a reasonable expectation of reducing interactive model work or improving the result.
- After launch, use the existing blocking `job_wait` mechanism, normally with a 1,800-second timeout. Do not parallel-poll while it is active. If it returns while the job is still running, inspect status once and continue the bounded wait as appropriate.
- Preserve single-writer checkout ownership; do not duplicate delegated work. Independently review Luna's handover and investigate only specific outstanding evidence gaps.
- Do not automatically increase reasoning effort or turn limits after an unsuccessful delegated job. Report actual delegation outcomes and measured usage when available; do not invent savings.


## ProjMem and Development Tracker

**ProjMem project ID:** `uk-aq`

Use ProjMem when its MCP server is available, regardless of the coding agent or client being used.

- At the start of development tasks, retrieve the relevant project and repository context using `memory_brief`.
- Use `memory_tracker` to retrieve relevant Development Tracker tasks, `memory_search` for additional context and `memory_get` for individual records.
- Maintain existing task records using `memory_save` whenever meaningful progress, decisions, blockers, validation results or next actions change.
- Add agreed new tasks and update relevant task records before concluding development work or handing over to another agent.
- Update existing records rather than creating duplicate tasks. The Development Tracker index is generated from individual task records.
- Distinguish planning, implementation, structural validation, TEST deployment, TEST operational acceptance, LIVE promotion and LIVE operational verification.
- Never mark tasks complete without appropriate evidence.
- Distinguish verified findings, operator-reported outcomes and unverified assumptions.
- Record relevant commit references, workflow runs, dependencies, outstanding issues and next actions where available.
- ProjMem supplements but never overrides authoritative System Docs contracts, repository code or operational evidence.
- Never store credentials, secret values or sensitive configuration values. Explicitly non-sensitive configuration references may be retained with clear TEST/LIVE attribution, subject to the System Docs confidentiality policy.
- ProjMem access does not grant authority to modify application code, deploy services or perform LIVE operations.
- If ProjMem is unavailable or an update fails, explicitly report this in the handover. Never claim an unsuccessful update succeeded.
