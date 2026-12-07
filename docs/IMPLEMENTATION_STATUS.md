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

## 2026-12-01 — Live API evidence and ingestion chat handoff
User reported a successful Free Edition serverless API run against JSONPlaceholder:
100 records/1 page, no errors, raw view count 100, registered state with 1 committed
page and matching configuration. This validates that specific live API/Delta path;
SharePoint, JDBC, live incremental changes and crash recovery remain unvalidated.
Added UNIVERSAL_INGESTION_HANDOFF.md with code ownership, published commit, exact
non-secret demo settings/results, bounded-extraction limits and the next PostgreSQL
connectivity question. Documentation-only update; tests not rerun. No commit/push.

## 2026-12-04 — Actual chat analytics POC milestone 1
User approved management dashboard sections and asked this chat to own landed JSONL ->
Gold facts/dimensions/KPI views and dashboard. Added CHAT_ANALYTICS_POC_SPEC.md defining
source mapping, snapshot conflict semantics, metric denominators/unknowns, proposed Gold
grains, restricted explorer, enrichment context and validation gates. Existing Gold strips
most timing/reference/procedure fields and only publishes enriched interactions: extensions
are required; separate observed-turn metrics will preserve operational coverage.
Read-only profiling confirmed 154 messages/77 pairs/2 sessions, text/voice-workflow median
supplied latency 5755.5/2063 ms, citation versus source_refs differences, 41 procedure and
2 terminal observations. No new runtime code, live inference or cloud run. No tests rerun
for documentation-only work; git diff --check used. Raw sample files remain untracked and
were not staged or uploaded. Ingestion-chat scope and user notebook edit left untouched.
Next: source adapter and Bronze development with synthetic structural fixtures.

## 2026-12-04 — Actual chat POC milestone 2: adapter and Bronze
Implemented conversation_ingestion/chat_adapter.py (pure actual-export parser, scoped keys,
lossless accepted nested metadata, warnings and quarantine) and chat_bronze.py (typed
layered settings, atomic SQLite local receipt/checkpoint harness, independent text/voice
Auto Loader streams and restricted quarantine view). Added chat_exports.yaml contract,
thin ingest_chat_exports notebook, CHAT_EXPORTS_BRONZE.md guide and ADR-014. New code
is isolated from the old revision-based event feeds and the universal ingestion platform.
Silver snapshot reconciliation is NOT implemented in this milestone. Dashboard will live
in a separate dashboards/ repository folder in its later milestone, as requested.

Executed `.venv/bin/pytest -q`: 148 passed (22 new adapter/Bronze tests relative to 126
baseline). Ruff checks/format and targeted mypy passed. Actual files validated in temporary
local landing directories: 154 received/accepted, 0 quarantined, 154 distinct message keys,
2 conversations, 77 turns, 0 warnings; replay 0 receipts. Temporary copies removed by
TemporaryDirectory. Tests cover malformed/invalid structures, nested metadata preservation,
scoped identity, same-file replay, changed-file rejection, retained re-export observations,
changed-payload identity, invalid UTF8 byte preservation, config/write gates and fake cloud
writer wiring for separate checkpoints/targets. Fake Spark tests are not cloud execution.

Open live gate: package install, user upload, Auto Loader/UDF runtime verification, raw
counts 8/146, quarantine count 0 and no count growth on same-file replay. No live LLM calls,
no source uploads, commits or pushes. Existing user notebook changes preserved. Source
files remain untracked; never include them in publication by default. Cloud text decoding
of non-UTF8 data is not verified; valid UTF8 JSONL is the contract. Namespace/adapter/path
changes require explicit checkpoint migration; automatic migration not implemented.

## M2 live acceptance — user-reported Databricks results
Actual chat adapter/Bronze milestone is complete for the agreed sample acceptance scope.
User installed commit 1265bfa, verified adapter chat-snapshot-v1, configured workspace /
equiprag_bronze and uploaded text_chat_log.jsonl (20060 bytes) and voice_chat_log.jsonl
(126204 bytes) beneath the managed landing volume chat_exports/text and chat_exports/voice.
Checkpoint root: /Volumes/workspace/equiprag_ops/equiprag_checkpoints/actual_chat_v1.
First ingest_cloud run SUCCEEDED: chat_text_raw=8, chat_voice_raw=146, quarantine=0.
A second run with unchanged files/configuration SUCCEEDED and returned the same counts:
8 / 146 / 0. This confirms same-file replay did not append duplicate receipts in this
workspace. Serverless emitted a UDF eval-type inference warning, but both runs completed.
Evidence supplied by user; no direct workspace inspection by this agent. This acceptance
does not claim cloud malformed-input, crash-recovery or changed-file tests, nor Silver/Gold
adaptation. Next milestone: canonical snapshot Silver with deduplication, conflict handling,
metadata preservation and session/message reconciliation. Documentation update only;
no runtime changes, test rerun, commit or push for this acceptance record.

## 2026-12-04 — M3 actual chat Silver development complete; live gate pending
Added silver_processing/chat_snapshots.py pure canonicalization, chat_manual.py typed config
and bounded atomic Delta publication, pipeline chat_snapshots.yaml, thin Silver notebook,
CHAT_EXPORTS_SILVER.md and ADR-015. Canonical scoped sessions/messages deduplicate identical
payloads, retain source metadata/null semantics, block conflicting payload versions, and
expose order/gap issues plus reference/tool/image/procedure children. No invented revisions,
deletes, closure, channel or consent. Legacy event processing and ingestion platform unchanged.
Full-history driver reconciliation is explicitly bounded to 10k receipts/16MB by default;
not production distributed incremental state. One writer required. New objects are chat_*
Silver views over a single atomic publication, not Gold objects.

Validation: `.venv/bin/pytest -q` 160 passed; Ruff check/format and targeted mypy passed.
12 new synthetic tests cover duplicate/scoped keys, ordering independence, conflicts,
metadata/child preservation, absent vs null, source hash integrity, invalid adapters,
no inferred deletes, order/gap flags, byte/receipt bounds before writes, write gate and
fake-Spark publication SQL. Read-only actual-sample validation: 154 canonical messages,
2 sessions, 77 turn keys; 68 references, 84 tool links, 15 images, 41 procedures; zero
conflicts/rejections/issues. Repeated input retained 154 canonical messages; reverse input
produced identical output. No real conversation fixtures committed. No LLM calls/cloud
execution, commits or pushes. Next gate: user package install/config, live Silver run,
2/154 and child-count reconciliation, then repeat-run snapshot-hash/count stability.

## M3 live acceptance — user-reported Databricks results
M3 is complete for the agreed actual-sample validation scope. User pulled commit 865c132,
installed the package and verified Silver imports. Configuration: workspace catalog,
equiprag_bronze -> equiprag_silver, max_receipts=10000, max_input_bytes=16000000.
Write-enabled run SUCCEEDED: 154 receipts/accepted observations/distinct source messages/
canonical messages, 2 conversations, 0 rejected receipts and 0 conflicted messages.
User queried all published views: conversations=2, messages=154, references=68, tools=84,
images=15, procedures=41, conflicts=0, rejected=0, issues=0. A second unchanged-input run
SUCCEEDED with the same counts and snapshot hash comparison returned True.
Evidence is user-provided output, not direct workspace inspection. This proves the tested
publication/view/replay path; live conflict and failure scenarios remain covered locally
only. M4 interaction/contextual enrichment adaptation and Gold/dashboard remain pending.
Documentation-only acceptance update; no runtime changes, tests rerun, commit or push.

## 2026-12-04 — M4 contextual interactions/enrichment development; live gate pending
Added interaction_processing/chat_context.py (observed turns, pair eligibility, bounded
past-only context, bridges and context-dependent hashes). Added llm_enrichment/chat_context.py
(strict nullable signal/evidence schema, mock provider, validation and fenced worker) and
chat_manual.py (typed config, isolated Delta request/episode tables, bounded serial calls,
current-source status/observation/bridge views). Added prompt chat_context_v1, YAML/JSON
contracts, thin enrich_chat_exports notebook, guide CHAT_CONTEXT_ENRICHMENT.md and ADR-016.
Legacy inference and universal ingestion untouched; Gold/dashboard still later milestones.

Actual source local experiment: 77 observed/eligible turns, 0 excluded, 154 message links;
max selected context/current content 5401 characters. Temporary SQLite ledger mock run:
77 VALIDATED results (mostly null semantics by design), replay zero calls. No live model
used; no semantic-quality claim from mock output. All actual data remained local.
`.venv/bin/pytest -q`: 174 passed. Targeted Ruff and mypy passed; notebook AST checked.
14 new tests cover context/invalidation, eligibility, evidence roles/schema, redaction,
replay/supersession, retry exhaustion/audit, refusal and fake-cloud stage/batch/staleness.
Initial mypy annotations failed and were fixed before final passing run.

Live acceptance pending: user publish/pull/install, interactions 77/77/0 and bridge 154,
small mock run, explicit hosted-model/content configuration, three live requests and
label/evidence inspection, then remaining sample and zero-call replay. Default max_calls=3,
allow_live_content=false. Single orchestrator; bounded POC scans and simplified regex PII
minimization, not production-scale/privacy completeness. No commits or pushes this turn.

## M4 live subset and semantic refinement
User reported interaction stage 77 observed/eligible, 0 excluded, bridge count 154 and
77 PENDING requests. After installing missing openai SDK, hosted enrichment made 3 calls:
3 VALIDATED, attempts=1, validation_reasons=[]. User supplied the three candidates. They
used bounded earlier context, left unexpressed outcomes null, but mixed assistant invitation/
instruction/user continuation for follow_up_present and varied equivalent equipment/topics.
M4 full live acceptance therefore remains pending; paused further sample inference.

Implemented v2 prompt/current-user+context follow-up evidence checks, chat_labels.py and
explicit chat_label_aliases.yaml. Original candidates/evidence retained; normalized label
projection adds raw/canonical/mapped plus revision. Unmapped and null remain unchanged.
Provenance includes v2 policy/prompt and full alias hash; new request identities supersede
old ones on interactions rebuild. No automatic old-result overwrite or Gold change.
Validation: 177 tests passed, targeted Ruff and mypy passed. Three new tests cover follow-up
role/context checks, normalization/raw/unknown preservation and v2 provenance. No model calls,
commits/pushes or cloud execution during this refinement. Next live gate is a new three-call
subset after publication/install/rebuild, with inspection of normalized labels and evidence.

## 2026-12-05 — M4 v2 inspection and v3 feedback correction
User reported v2 rebuild 77/77/0 and 3 live calls all VALIDATED. Normalized labels confirmed
consistent Wiesheu steam reducer / Steam reducer installation grouping across the three
results. Follow-up now cites current user plus preceding context. Remaining semantic error:
readiness to start phase one labelled positive_feedback=true, intent supported only by an
earlier installation question. Full-sample execution remains paused.
Added chat_context_v3 prompt, chat-evidence-v3 provenance, current-user intent evidence check,
and narrow English acknowledgement/navigation-only positive-feedback rejection. Explicit
appraisals with navigation retained when appraisal evidence is supplied. No claims of general
semantic/negation/multilingual validation. Invalid outputs retry via existing mechanism;
no silent data correction. Tests: 180 passed; targeted Ruff and mypy passed. Three added
regression tests cover acknowledgements, mixed appraisal and current intent. No live calls,
commit or push. Next gate: publish/install/rebuild and inspect three v3 live requests.

## 2026-12-07 — M4 v4 clarification/progress contract and corrective retries
User-reported v3 live run: 77 calls initially yielded 48 validated/29 retryable; second
attempt yielded 13 additional validated, leaving 61 validated/16 retryable. This is validator
coverage, not semantic accuracy. Inspected four diagnostic rows: turn 5 transient provider
error, turn 9 user clarification conflicting with assistant-only contract, turn 31 missing
claim-specific preceding evidence, turn 37 wrong-role intent plus step/overall ambiguity.
Actual source excerpts/IDs are not added as repository fixtures.

Implemented ADR-019, versioned v4 prompt/policy and strict schema: separate clarification
actors, user-reported step completion and explicit resolution scope with consistency check.
Bounded minimized corrective candidate/errors are sent on validation retries. No silent
candidate rewriting. Existing history, fencing, attempt caps and supersession retained.
Added synthetic regression tests for role separation, step/overall scope, corrective retries,
context bounds/minimization and schema synchronization. Thin notebook unchanged.

Validation: `.venv/bin/pytest -q` — 184 passed; targeted Ruff check/format and mypy for
chat_context.py/chat_manual.py passed. No v4 live Databricks or LLM validation performed.
M4 remains open: publish by user request, reinstall, rebuild identities for all 77 turns,
validate three calls, inspect semantics, expand coverage, and verify unchanged replay.
Scope is model-interpreted: a false overall_goal label can pass consistency validation;
exact quotations still do not establish entailment. Gold/dashboard implementation pending.

## 2026-12-07 — M4 v5 incomplete responses and evidence hygiene
User confirmed clean-installed v4 runtime (new fields and corrective retries). First three
validated; remaining 74 yielded 41 validated, 22 retryable, 11 permanent INCOMPLETE_RESPONSE.
Totals: 44 validated/22 retryable/11 permanent. Old diagnostics did not retain finish reason;
output-token exhaustion is suspected, not established. Initial mixed installed module was
corrected by clean temporary package build; future live steps must verify loaded code.

Implemented explicit length-finish bounded retries (existing max_attempts/backoff), terminal
refusal/content_filter and unsupported finish handling. ProviderError carries allowlisted
finish reason, basic token counts and sanitized request ID; actual-chat worker preserves
provider_failures per cloud request, or provider_failure snapshots locally. No partial body
or refusal text is persisted. Shared provider behavior also applies to legacy callers;
new detailed failure persistence is in the actual-chat worker only.

V5 prompt/schema/policy caps evidence at 32 entries, rejects identical duplicate evidence
and evidence attached to null claims. No automatic token growth, reset of terminal rows or
live calls. New version requires rebuilding all request identities, preserving old history.
Validation: 191 pytest tests passed; targeted Ruff format/check and mypy passed. Added tests
for truncation retry exhaustion, diagnostics persistence/privacy, refusal, unsupported finish,
evidence caps/duplicates/null claims. No v5 cloud validation. M4 remains open; publish only
on user instruction, clean-install/restart/verify, rebuild, run three calls and inspect before
expanding. Structural validation still does not establish semantic correctness.

## 2026-12-07 — Zero-call evidence cleanup and demo delivery priority
User-reported v5 first pass: 37 validated, 40 retryable (32 validation, 6 length, 2 transient).
Second pass: 17 additional validated => 54/77 validated, 23 retryable at attempt 2. Breakdown:
15 clutter-only, 2 clutter plus missing follow-up evidence, 4 incomplete, 1 invalid schema,
1 invalid equipment evidence. Recovery estimates are not actual revalidation results.

Implemented chat_cleanup.py: bounded structurally checked intake, duplicate/null-claim
removal only, unchanged interpretation fields, separate cleaned candidate and revision/hash
plus cleanup counts. Raw candidate and attempts preserved. Existing semantic/source/role
checks run on cleaned projection. New inference uses cleanup; existing v5 identities can
be revalidated through execute(..., "revalidate") with calls=0 and no provider construction.
Current episode/source/config guards, CAS, in-flight/superseded exclusion and revision/hash
replay guard apply. API attempt counts remain unchanged. Existing serving view projects
cleaned validated output. Thin notebook includes optional zero-call cell; no notebook logic.

Tests: `.venv/bin/pytest -q` — 195 passed. Targeted Ruff and mypy passed after type fixes.
Synthetic tests cover raw preservation, unchanged labels, malformed/unbounded evidence,
unsupported claims still rejected, zero-call cloud recovery, no-op replay and preserved
attempt/history. Live recovery not yet executed. No commit/push in this development step.

DEMO PRIORITY: after one zero-call recovery/coverage validation, proceed to M5 Gold facts,
dimensions and KPI views with partial enrichment. Then implement local dashboards/ app
reading governed Databricks tables/views. Operational counts/latency retain all observations;
interpretation KPIs expose validated/unknown coverage. Do not spend further rounds trying
to force every LLM request to pass. Gold/dashboard are not implemented by this cleanup change.

## 2026-12-07 — M4 coverage accepted; M5 actual-chat Gold implemented locally
User confirmed zero-call cleanup: examined 77, updated 73, recovered 15, still_invalid 4,
unchanged 4, conflicts 0. Current live status view: VALIDATED 69, RETRYABLE_FAILED 8.
Proceed with partial enrichment for the demo; no further inference investigations block Gold.

Implemented ADR-022 and pipelines/gold_processing/chat_analytics.yaml with explicit typed
object contracts. Pure chat_analytics.py builds privacy-limited facts, dimensions and bridges;
chat_metrics.py computes fact-grain KPI scopes and exact percentiles; chat_manual.py performs
bounded guarded reads, atomic idempotent Delta snapshot publication and typed serving views.
Thin publish_chat_analytics.py notebook invokes typed config/run only. Details and deployment
limits in docs/CHAT_ANALYTICS_GOLD.md. Legacy synthetic Gold/universal ingestion untouched.

Facts: conversations, messages, all observed interactions, validated enriched interactions,
procedure observations. Quality evaluation is empty schema only. Dimensions date/project/
equipment/topic/intent/input mode/export stream/document. Bridges avoid context membership
and reference fanout inflation. KPI scopes ALL/PROJECT/DATE/PROJECT_DATE; rates expose unknowns,
validated coverage and denominators, p95 recomputed at each scope. No unrestricted raw text.

Local actual-file mock structural check: 2/154/77 and 41 procedure observations; mock enriched
77 (NOT the live 69). Reference-bearing assistant messages43, tools77, image-bearing11;
median response2.118573 s,p958.3196774 s. Actual data not committed as tests or copied into Gold
artifacts on disk. New synthetic tests cover partial coverage, schema fields, FK failures,
source/provenance mismatch, raw privacy, dedup/fanout, null/false rates, cohort/activity dates,
percentiles, config rejection, snapshot limits, replay and concurrent-source change abort.

Cloud SQL/Delta execution remains pending. Facts/dimensions/KPIs are typed SQL views backed
by a single managed Delta snapshot, not individual physical tables. Bounded driver POC,
serialized writer; source-current guard hides stale Silver/episode publication, but later
inference progress requires rerunning Gold. Raw drill-down remains restricted upstream.
Dashboard implementation intentionally follows user validation of this milestone.

M5 final local commands: `.venv/bin/pytest -q` — 209 passed; targeted `ruff check`
and `mypy` on the three new Gold modules passed; `git diff --check` passed.
No commit/push or Databricks execution performed in this development turn.
