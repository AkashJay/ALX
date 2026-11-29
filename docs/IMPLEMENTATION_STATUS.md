# Implementation status — 2026-11-25

## Outcome
A working, durable synthetic end-to-end implementation is available and tested. Cloud
adapters and parameterized serverless deployment resources are implemented but **not
executed or validated in Azure**. The user confirmed that Azure resources are not yet
available and will be configured later. Production acceptance remains open.

Read before implementation: AGENTS.md, CODEX_START_PROMPT.md, README, every technical
specification in docs/ (including archived v1), all pipeline/config YAML, source and output
schemas, prompt and sample fixtures. Initial scaffolding contained no functioning ETL.
Initial assumptions and execution plan were recorded here before implementation:
M0 foundation/local slice → M1 receipt/quarantine → M2 CDC/interactions → M3 ledger/LLM
→ M4 facts/metrics → M5 deployment/operations. Synthetic UTC, revision ordering, mock
inference and fail-closed ambiguity were used; no production facts or credentials invented.

## Milestone evidence

| Milestone | Implemented | Verification / remaining gate |
|---|---|---|
| M0 foundation | Package tooling, typed configuration, environment precedence, pipeline behavior allowlists, source registry, SQL identifier validation, synthetic revisions, local CLI | Local tests/type/lint/wheel pass. Pipeline config cannot override global security/storage; fixed behavior changes fail validation. |
| M1 Bronze | Atomic local file receipts/checkpoints, immutable-file mutation detection, original payload/metadata, rescue and quarantine; one pure Auto Loader dataset per feed | Local replay/schema/duplicate/malformed tests pass. ADLS checkpoint restart and managed state pending cloud. |
| M2 Silver/interactions | Latest revision state, tombstones, conflicts, duplicate identity detection, parent integrity, conservative turn/fallback segmentation, bridge, source hashes, changed keys; CDF-based bounded cloud coordinator | Local update/delete/late/conflict/parent/sequence/revocation tests pass. CDF and Spark execution pending cloud. |
| M3 enrichment | Mock and Entra Azure adapters, strict structured output, minimized input, schema/taxonomy/evidence validation, revisioned identities, lease fencing, supersession, retry/refusal/rate limits, conditional Delta adapter | Local ledger and mocked Azure transport tests pass; Delta CAS logic tested using a memory model, **not a real Delta engine**. Endpoint and concurrency behavior pending cloud. |
| M4 Gold | Reconciled fact constellation, dimensions and topic/equipment bridges, null-aware metrics, no raw text, schema-only AI-quality evaluation; atomic cloud publication + typed serving views | Synthetic end-to-end and privacy/count assertions pass. Actual SQL view execution and BI authorization pending cloud. Physical layout uses ADR-008 snapshots/views rather than separate fact tables. |
| M5 operations | Paused hourly UTC DAG, dev/stg/prod bundle targets, wheel deployment references, thin wrappers, CI validation, restricted contract views, task audit, unfinished-work recovery and runbook | Static YAML/DAG tests and wheel build pass. CLI is absent; bundle validate/deploy and live smoke tests are **NOT RUN**. Operational acceptance incomplete. |

## Commands and measured results
- `python3 -m venv .venv` — passed; host Python **3.14.2**. CI matrix targets 3.11/3.12
  but those hosted runs have not executed here.
- `.venv/bin/python -m pip install -e '.[dev]'` — sandbox DNS failed; approved network
  retry succeeded. Additional type/build tools installed after the same network boundary.
- Initial milestone checkpoint: **18 pytest tests passed**, then **34**, final **35**.
- `.venv/bin/pytest -q` — **35 passed**.
- `.venv/bin/ruff check src tests` — passed.
- `.venv/bin/ruff format --check src tests` — passed.
- `.venv/bin/mypy src` — passed, **29 source files**. Missing platform import packages
  are ignored; untyped function bodies are checked. This is not strict typing of Spark/SDK APIs.
- `.venv/bin/python -m build --wheel --no-isolation` — passed;
  artifact `dist/equiprag_system2-0.1.0-py3-none-any.whl`.
- Two consecutive `python -m equiprag_system2.local --state /tmp/equiprag-synthetic-validation.sqlite`
  invocations at the first checkpoint: first **4 receipts / 1 conversation / 2 messages /
  1 validated interaction**, replay **0 receipts / 0 model calls**, unchanged counts.
  Automated e2e tests repeat the same checks against fresh temporary databases after changes.
- `command -v databricks` — unavailable. **No claim of CLI bundle validation.**
- `git status` — not available because the supplied folder has no `.git` repository.

Tests exercise immutable-file changes, cross-file duplicates, late/out-of-order revisions,
conflicting updates, edits and deletion, two logical turns, parent recovery, malformed JSON,
rescued unknown columns, denied-content invalidation, fallback/duplicate order, unchanged
export metadata, prompt changes, schema/taxonomy/evidence attacks, unsupported resolution,
lease expiry and fencing, persisted retry/rate budgets, refusals, 429/503/400/401 categorization,
no raw Gold text, metric counts and static bundle/view contracts. They do not simulate
Databricks Spark internals, UC permissions, networking, or actual LLM inference.

## Implementation map
- `common/config_loader.py`, `state.py`, `delta.py`, `contract_views.py`: shared validated
  configuration, SQLite/Delta state and restricted typed projections.
- `contracts/events.py`: executable proposed synthetic event validation.
- `pipelines/conversation_ingestion/`: local receipt and pure Auto Loader modules.
- `pipelines/silver_processing/`: pure canonical reducer and bounded cloud CDF coordinator.
- `pipelines/interaction_processing/`: deterministic episodes, bridge and changed keys.
- `pipelines/llm_enrichment/`: provider, validator, local/Delta ledgers and bounded workers.
- `pipelines/gold_processing/`: constellation/reconciliation and governed SQL definitions.
- `local.py`, `cloud.py`: explicit orchestration; notebook wrappers contain no business logic.
- `databricks.yml`, `resources/jobs/`, `resources/pipelines/`, `.github/workflows/`: deployment
  candidates and local/manual-cloud CI. `docs/RUNBOOK.md` contains setup and incident steps.

## Explicit deviations and limitations
ADR-006 fixes synthetic missing revisions and sequence types. ADR-007 allows unknown
booleans as null rather than false and requires review for resolution/guidance assertions.
ADR-008 documents bounded cloud processing and atomic per-conversation Delta documents
with typed fact/dimension views. These preserve logical grains but are **not separately
materialized Delta fact tables**. Source and serving owner approval is still required.

Cloud collects only bounded CDF batches/affected histories. Oversized commits/conversations
fail closed; automated large-scale backfill partitioning and historical archival are not
implemented. The local adapter rebuilds synthetic history and is not a scaling benchmark.
Only one cloud orchestrator is supported. Malformed identifiable source history blocks
that entity until reviewed remediation. Complex/voice turns enter quarantine; the safe
fallback only accepts alternating user/assistant pairs. Exact source owner turn semantics
remain unapproved. Regex minimization is not a complete production PII policy. Retention,
erasure automation, role grants and human-review approval workflow are not implemented
without their governing policies. Costs are not invented; provider usage is recorded when
returned. Exactly-once external API billing is not promised.

## External gates and next step
Azure workspace/serverless/UC/ADLS setup, producer immutability and CDC semantics, approved
endpoint/model/API version and Entra identity, quotas, taxonomy, privacy/retention, reporting
owners and least-privilege principals remain unavailable. Current official Microsoft
references were consulted for bundle/serverless, Auto Loader text and structured-output
interfaces; links and a concrete acceptance checklist are in `docs/RUNBOOK.md`.

When Azure is configured: validate CLI/resources, deploy paused dev with approved synthetic
files, run the full cloud smoke suite, verify permissions and throughput, then enable live
inference and promote only after source/security signoff. No deployment was attempted.

## Manual-first follow-up
User deferred jobs/bundles until manual pipeline validation. Added a thin, cell-by-cell
Databricks source notebook at `notebooks/manual/validate_pipeline.py`, typed widget settings,
dev-only explicit write opt-in, ordered/retryable manual session and imperative Auto Loader
AvailableNow ingestion using independent durable feed checkpoints. Extracted the pure Bronze
reader for reuse by both manual and declarative paths; downstream logic remains shared.
No credentials or Azure resource values were committed. See ADR-009 and
`docs/MANUAL_VALIDATION.md`. Manual ordering, retry and invalid-setting tests were added.
Cloud/manual execution is still pending the user's future workspace configuration.
Validation after this follow-up: `.venv/bin/pytest -q` **42 passed**;
Ruff check/format passed; `.venv/bin/mypy src` passed on **32 source files**.
No bundle, jobs or cloud resources were created or deployed.

## Selective dev publication preparation
User requested a dev branch containing only Databricks manual-validation deliverables.
Remote heads inspection found the GitHub repository empty. Selected the intact Python
package, pyproject, runtime config/contracts/prompts, manual notebook, synthetic samples,
README and manual/runbook/decision documentation. Tests, CI, bundles/resources, developer
instructions and this local status history are deliberately outside the initial commit.
Added ignores for macOS metadata and environment files. No existing remote work to replace.
Selective publication result: local dev root commit `b0f52eb` contains 63 reviewed files.
Staged-only temporary export passed synthetic execution/replay; 42 local tests, Ruff and
mypy passed. `git push -u origin dev` failed: GitHub rejected the configured HTTPS username/
token (password authentication unsupported). Nothing was pushed. User must authenticate
GitHub through a credential manager/CLI or IDE and retry. Excluded files remain local.
User completed GitHub authentication and pushed dev. Remote verification succeeded:
origin refs/heads/dev matches local b0f52ebccabfbd80eafff86ef35e1f0ef5ce8bfb.
Only the selected 63-file commit was published; excluded files remain untracked locally.

## 2026-11-26 — Free Edition manual compatibility
Verified user screenshots: dev at b0f52eb, no Databricks changes; workspace catalog,
five equiprag_ schemas, managed landing/checkpoint volumes created. Added managed-volume
landing validation to the dev manual adapter, safe path/overlap checks, and project-specific
dev schema mappings (ADR-010). Production Azure ingestion unchanged. Updated manual guide.
Local verification: 54 pytest tests passed; Ruff check/format passed. New tests remain
local per user's selective publication request. Real Databricks run remains unverified.

## 2026-11-26 — Databricks hosted inference integration
User-reported workspace outputs now verify package imports, managed-volume Bronze ingestion
(1 conversation, 2 messages, 1 feedback), retained per-feed checkpoints and unchanged Bronze
replay. Silver, interactions and requests succeeded for C1001: 1 interaction, 2 bridge rows,
no reported rejects, one PENDING mock request. These are user-observed Free Edition results,
not Azure ADLS/identity acceptance. A separate live hosted-model smoke request completed
with finish_reason=stop and JSON equipment=hydraulic pump. Full enrichment/Gold remain
unverified in the workspace.

ADR-011 adds a dev-only Databricks adapter using the demonstrated OpenAI-compatible gateway.
It shares strict JSON/refusal/error handling and the existing bounded workers/evidence
validation. Runtime tokens remain outside widget/config serialization. Endpoint validation
precedes authentication. Provider/model/endpoint provenance separates requests; workers
reject mismatched queued provenance before inference. New identities require replay through
requests, preserving supersession history. Added optional inference dependency and thin
notebook authentication wiring. No live calls or commits/pushes were made by this change.
Local tests use injected fake transports; user will commit/push the runtime files.
Validation for this change: `.venv/bin/pytest -q` — **77 passed**;
`.venv/bin/ruff check src tests` and `.venv/bin/ruff format --check src tests` — passed;
`.venv/bin/mypy src` — passed on **33 source files**. Tests cover structured string/text
block responses, refusal/truncation/malformed JSON, scrubbed transient/auth errors, trusted
endpoint validation, runtime credential dispatch, provenance isolation, wrong-provenance
queue rejection, non-dev rejection and full-schema synthetic transport/replay. No actual
Databricks adapter pipeline call, Gold SQL validation or Azure integration was executed.


## Automated validation v2 — user-authorized policy correction
User verified live Free Edition pipeline stages through audit, with Gold counts 1
conversation / 2 messages / 0 interactions under the old review gate. User then explicitly
requested automated extraction/publication without a human approver. ADR-012 supersedes
that gate. No technical advice correctness assessment has been introduced.

Implemented prompt v2 and validator revision v2; false booleans mean not observed in the
supplied episode, null means indeterminate, true requires evidence (resolution requires a
user quote). Guidance concerns need evidence but no approval. Gold projects concern flags
and reported symptoms. Invalid extraction moves to RETRYABLE_FAILED then VALIDATION_FAILED
at the existing attempt cap. Retries occur on later pipeline passes after backoff, not
in a blocking same-pass repair loop. Valid records still publish. Failed candidate attempts
are retained in restricted Delta request history/local state. No jobs/schedules added.
Existing review statuses migrate through normal requests-stage supersession after a new
run using prompt/validator v2. No manual status updates, data deletion or checkpoint resets.

Validation: `.venv/bin/pytest -q` — 86 passed; `.venv/bin/ruff check src tests`,
`.venv/bin/ruff format --check src tests`, `.venv/bin/mypy src` — passed (33 source files).
New tests cover false/null/true semantics, user resolution evidence, concern evidence,
Gold concern publication and replay, local retry recovery/exhaustion and candidate audit,
and cloud validation retry/exhaustion via a fake store (not Spark execution). Initial new
cloud tests failed due to a missing interaction_id in the fixture; corrected fixture and
reran the full suite successfully. Full updated live pipeline remains to be run by user.

Runtime changes for selective publication:
- pipelines/llm_enrichment/pipeline.yaml
- prompts/enrich_interaction_v2.md (new)
- src/equiprag_system2/cloud.py and local.py
- src/equiprag_system2/pipelines/llm_enrichment/{validation,worker,cloud,ledger,provenance}.py
- src/equiprag_system2/pipelines/gold_processing/{transform,views}.py
- docs/{decisions,MANUAL_VALIDATION,RUNBOOK}.md
Local-only test/spec/status changes: tests/unit/test_automated_validation.py (new),
tests/unit/test_enrichment.py, tests/unit/test_failures.py, tests/e2e/test_pipeline.py,
docs/LLM_ENRICHMENT.md, docs/IMPLEMENTATION_BLUEPRINT.md and this status file.
Existing notebook authentication diff was present before this work and was left untouched.
No commits or pushes performed; user owns publication.

User subsequently authorized staging, committing and pushing this change. Published 14
selected runtime/documentation files as dev commit af1660f (Automate enrichment validation
and Gold publication); git push origin dev succeeded. The pre-existing notebook change,
local tests, specifications/status and deployment scaffolding were not included. Staged
whitespace validation passed; preceding 86-test/lint/type results remain applicable.

## 2026-11-29 — Universal ingestion research and design
User requested research into a reusable notebook-configured platform for SharePoint,
JDBC and external APIs, upstream of existing analytics. Reviewed official Airbyte/dlt,
Microsoft Graph and Databricks documentation. Added UNIVERSAL_INGESTION_DESIGN.md with
conditional required/optional settings, notebook interaction contract, source capability
matrix, state/commit/replay semantics, serverless UC JDBC requirements, SharePoint delta,
file/list/version/attachment boundaries, API extensibility and milestone acceptance tests.
This is a researched design only: NO universal connector implementation or live validation
is claimed. Existing EquipRAG pipeline/notebook unchanged. No credentials or source endpoints
were supplied for live testing. Free Edition network/commercial/runtime limits remain relevant.
No commits or pushes performed. Existing source tests were not rerun for documentation-only
work. Next implementation milestone is typed config/core state engine/fake-source tests,
then HTTP, SharePoint and JDBC capabilities as separately verified increments.

## 2026-11-29 — Universal ingestion development started
Implementation scope: working bounded core, typed notebook settings, SQLite test store,
recoverable UC Delta batch storage, REST pagination/incremental reads, SharePoint Graph
list/drive delta with optional file downloads, UC JDBC snapshot/watermark reads. Advanced
protocols remain explicit unsupported capabilities rather than placeholder implementations.
Plan: configuration/contracts -> shared HTTP/engine/storage -> connectors/notebook ->
synthetic recovery tests and existing regression suite -> user review before push/deploy.

## 2026-11-29 — Universal ingestion bounded release prepared for dev
Implemented reusable configuration, HTTP/auth, REST/SharePoint/JDBC connectors,
checkpoint/recovery engine, SQLite test storage and UC Delta storage adapter, thin
notebook, configuration schema/examples and offline demo. Automated validation:
`.venv/bin/pytest -q` — 126 passed (including existing regression tests).
This is bounded Python extraction with Spark JDBC/Delta access, not a fully distributed
high-volume ingestion engine. JDBC collects bounded results; API/file extraction runs
on the driver. Larger distributed extraction is deferred by user agreement.
Live Databricks Delta, Graph and JDBC integration remains unvalidated. Automatic stale
Graph token resync, SharePoint discovery/history/attachments, JDBC log CDC and large
partitioned reads are not implemented. Raw receipt history can overlap across polls.
User authorized selectively staging and committing the implementation on dev; pushing
and deployment remain separate future steps. Existing manual notebook edit excluded.
