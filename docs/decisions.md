# Architecture Decision Log

- ADR-001 — Adopt Azure Databricks Serverless, Lakeflow Spark Declarative Pipelines and Lakeflow Jobs hourly UTC for v1.
- ADR-002 — Separate `pipelines/` (contracts/config), `src/` (business logic), `notebooks/` (thin entrypoints), `resources/` (deployment).
- ADR-003 — Use immutable ADLS JSONL exports and Auto Loader for Bronze; explicit revision-based Silver current state.
- ADR-004 — Use bounded Azure OpenAI Python adapter for versioned evidence-linked enrichment. Publish validated candidates only.
- ADR-005 — Use Bronze/Silver/Gold Delta in Unity Catalog with separate conversation/message/interaction fact grains.

Open decisions are in `docs/OPEN_DECISIONS.md`; these are agreed development defaults, not verified live source contracts.

## ADR-006 — Executable synthetic contract and local state
Synthetic fixtures explicitly carry positive source_revision and event_id. Correct the
illustrative message schema sequence_no to integer. Require revisions for this adapter;
missing revision is quarantined rather than inventing ordering. Conflicting payloads at
the same revision block the entity until a newer unambiguous revision arrives.
SQLite is the durable local test adapter only, never a substitute for cloud Delta.
Imperative Silver jobs are selected because ambiguous revisions must block publication;
managed AUTO CDC alone does not implement that policy.

## ADR-007 — Current-active publication and conservative semantics
Gold represents current active entities. A changed or deleted source immediately removes
stale derived eligibility, retaining restricted historical candidates. An unchanged valid
interaction remains available during unrelated inference outages. Unknown boolean claims
use null (the initial schema incorrectly forced unknown to false); true and false both
require evidence. Potential guidance issues and resolution assertions enter review, never
automatically become correctness claims. Only explicitly supported mock labels are emitted.
Fallback segmentation accepts strictly alternating user/assistant pairs; complex or partial
turns are quarantined. Production turn reliability remains a source-owner decision.

## ADR-008 — Bounded cloud coordinator and atomic serving snapshots
Initial cloud job reads Bronze Delta CDF and rebuilds only affected conversations, with
hard configured collection bounds. Exceeding a bound fails before cursor advancement;
this is a bounded pilot implementation, not a demonstrated high-volume distributed engine.
Restricted intermediate Delta documents retain receipts, canonical state and request
histories. One atomic publication row per conversation contains the fact constellation;
typed Gold SQL views expose its explicit grains, dimensions and bridges. This avoids
pretending multi-table Delta writes are atomic. Views suppress publications whose Silver
hash is stale and interactions whose request is no longer validated. Physical separately
materialized fact tables are deferred until a measured workload requires them. No claim
of full production readiness follows from local tests. Single scheduled job is the only
writer; multiple independent orchestrators are unsupported. SDK remote retries are disabled;
ledger controls attempts. Failed calls retry on later runs after exponential backoff.

## ADR-009 — Manual cloud validation before automation
User requests notebook-driven validation before jobs/bundles. Add an imperative Auto Loader
AvailableNow adapter sharing the Bronze reader with the declarative implementation, with
explicit durable per-feed checkpoints. Manual runtime settings are typed and supplied in
notebook widgets, never committed credentials. An explicit dev-only write opt-in overrides
dry_run for this manual session; normal job configuration remains unchanged. Do not run
manual and declarative ingestion against the same targets/checkpoints concurrently.

## ADR-010 — Free Edition manual validation storage and project schema names
For the user's existing Free Edition workspace, permit managed Unity Catalog `/Volumes/`
landing paths in the dev-only manual adapter alongside ADLS. Validate volume identity and
reject traversal, credentials/query strings and overlapping input/checkpoint directories.
Dev schema mappings use equiprag_bronze, equiprag_silver, equiprag_enrichment, equiprag_gold
and equiprag_ops. Workspace/catalog/volume paths remain runtime parameters, not customer
paths in source code. Production Azure ingestion remains unchanged; mock validation on
Free Edition does not validate Azure identity, ADLS or live inference.

## ADR-011 — Databricks hosted inference for manual dev validation
The user selected a hosted Databricks model and verified a strict JSON smoke response.
Permit provider=databricks only in dev as an alternative to mock for synthetic manual
validation. Production remains Azure OpenAI. Reuse the bounded worker, strict output
contract, minimization and evidence/taxonomy validation. Runtime notebook credentials
stay outside serialized configuration and widgets. Accept only HTTPS Databricks gateway
URLs; no embedded credentials or query strings. Record provider, deployment and endpoint
hash in request provenance so switching providers supersedes old requests. This changes
request identities once for existing runs; replay requests before enrichment. A supplied
model revision is an operator label, not proof that a hosted model alias is immutable.
The smoke response is not full-schema or end-to-end pipeline acceptance.

## ADR-012 — Automated extraction validation, no human publication gate
User explicitly requires automated analytics without a manual approver. This supersedes
ADR-007's automatic review gates for guidance concerns and reported resolution. A guidance
concern remains an unverified model interpretation, published only with valid source
references. The existing output value REVIEW_REQUIRED is retained for compatibility as a
conversation attribute; it never assigns a review task. Request statuses use VALIDATED,
RETRYABLE_FAILED or VALIDATION_FAILED for extraction validation, not REVIEW_REQUIRED.
Boolean false means the event is not observed in the supplied episode (not proof it never
happened). It needs no positive excerpt. Null means indeterminate; true requires source
quotes, and reported resolution must cite a user message. Quoted evidence establishes
traceability, not semantic entailment or domain truth. Other schema/taxonomy/evidence
checks remain. Failed extraction is retried on later pipeline passes after backoff under
the existing shared attempt/rate limits; exhaustion is terminal VALIDATION_FAILED. Valid
interactions continue to publish. Preserve failed candidate attempts for audit. Revision
changes create new identities and supersede old review statuses through normal replay.

## ADR-013 — Reusable source ingestion upstream of conversation analytics
The user authorizes a new universal_ingestion pipeline with a thin notebook and reusable
Python connectors. It is independent of the existing conversation feed contracts. This
extends ADR-003: external API/SharePoint/JDBC retrieval may write raw UC records directly;
existing Auto Loader conversation ingestion is not replaced. V1 is a bounded manual batch
engine with typed source capabilities, durable state and recoverable raw batch publication.
No inference or source-system mutations. UC JDBC connections supply database credentials.
Only supported modes are accepted; unsupported advanced protocols fail closed. Single
registration/writer per dataset is the initial operating contract; lease fencing protects
resumed work. Live integration and expanded SharePoint/API protocols remain acceptance gates.

## ADR-014 — Actual chat snapshot Bronze adapter (2026-12-04)
Accept manual application JSONL snapshots as a separate, versioned chat-export contract.
Keep independent text/voice-export raw tables and checkpoints, preserving all original
fields and invalid receipts. Adapter identities include project/session scope; export
stream is provenance, not inferred microphone input. Missing source revision/deletion/
permission fields are not fabricated. This path does not yet feed the old revision-based
Silver engine. Later milestones implement snapshot reconciliation and contextual analytics.
Pure parsing may execute as a Spark UDF; no remote calls or side effects inside it.
The user will implement the dashboard from this repository in a separate dashboards/
folder in its own milestone. No dashboard implementation is claimed by this adapter work.

## ADR-015 — Snapshot Silver and bounded atomic POC publication
Actual chat Silver groups scoped message keys across all retained Bronze observations.
Identical source payloads deduplicate; differing payloads without source revision ordering
block that key and produce conflict metadata. No ingest-time winner, inferred deletions,
formal session end or permission is invented. Source-order issues are retained as flags
for the interaction milestone; messages remain available for raw activity reporting.
Separate chat_* views preserve compatibility with legacy event Silver. For this bounded
POC a single current Delta publication row serves all related typed views; the driver
reads no more than configured receipt/byte bounds and fails before publishing if exceeded.
One writer and serialized initial registration are required. This is a full-history POC
reconciliation, not production incremental distributed processing. Namespace/adapter and
Bronze source set must remain stable; new authoritative snapshots/deletion protocols will
require a subsequent ADR. Raw text/metadata views are restricted, not aggregate BI grants.

## ADR-016 — Contextual actual-chat interactions and evidence-backed signals
Separate observed turns from eligible/validated enrichment so incomplete turns or inference
failures do not erase activity counts. Context is bounded preceding turns only, with no
future messages or silent truncation of a current turn. Conversation source conflicts/order
issues conservatively block inference. Content hashes include exact selected context and
policy limits; contextual changes invalidate dependent identities. Signals concern the
current turn; explicit feedback/resolution/correction requires current user evidence.
Interpretations are candidates, not technical correctness or physical work verification.
Use isolated chat Delta request/episode tables with the existing fenced ledger primitives,
bounded serialized calls, retries, attempt evidence and provider provenance. Live hosted
Databricks content sending requires runtime opt-in; default mock makes no remote requests.
Existing Azure/legacy enrichment remains unchanged. Single orchestrator/initial registration
required for this POC. No claim of exactly-once remote billing. Dashboard code deferred to
its own dashboards/ folder and Gold milestone.

## ADR-017 — Follow-up semantics and explicit demo label aliases
Live M4 subset exposed ambiguous follow_up_present and synonymous model labels. Define
follow-up as current-user continuation with preceding-context evidence, not an assistant
invitation/instruction. Preserve raw candidate and exact source evidence; publish separate
versioned canonical topic/equipment labels using explicit full-label aliases only. Unknown
labels are not forced into demo categories. Include alias content hash in request provenance
alongside v2 prompt/evidence policy to prevent stale semantic reuse; supersede old requests
without deleting their audit history. Gold grouping will consume canonical labels later.

## ADR-018 — Explicit assistance feedback and current-user intent
After v2 live inspection, agreement/readiness cannot count as positive feedback. Add v3
prompt definitions and a conservative English acknowledgement-only rejection guard, not
a general sentiment classifier or silent label rewrite. Require current-user intent evidence
rather than inherited topic alone. Preserve null for unexpressed feedback and raw candidates
for audit; use existing bounded retries on invalid results. No change to label alias rules.

## ADR-019 — Separate clarification actors, resolution scope and corrective retries
User-approved M4 refinement (2026-12-07). Replace ambiguous clarification_requested
in the actual-chat v4 schema with user_clarification_requested and
assistant_clarification_requested. Add step_completed (user-reported) and resolution_scope
(individual_step or overall_goal, nullable). resolution_confirmed=true requires overall_goal;
step completion alone must not imply overall success. These remain model interpretations,
not semantic or physical verification. Legacy synthetic contracts are unchanged.
Retries receive bounded minimized prior candidate/errors as untrusted correction context;
source messages remain the only evidence authority. Version prompt/schema/policy, supersede
old requests without deleting audit history; revalidation of all 77 turns is required,
not merely the remaining 16. No automatic live calls or manual approval workflow.

## ADR-020 — Bounded truncation retry and evidence hygiene
Keep INCOMPLETE_RESPONSE category but retry only explicit length finish reason within
existing attempt limits. Refusal/content_filter and unsupported finish reasons stay terminal.
Persist allowlisted provider finish reason/token counts/request ID without response bodies.
Version actual-chat prompt/policy to v5; cap evidence, reject duplicates and evidence for
null claims. No automatic token-budget growth or reset of old failed requests. New provenance
supersedes previous requests; live validation starts with three calls after publication.

## ADR-021 — Deterministic evidence projection and zero-call revalidation
Approved 2026-12-07 to unblock demo Gold/dashboard. Keep generation provenance v5 stable:
cleanup does not change model input, prompt, schema or semantic validation rules. Record a
separate validation revision chat-evidence-cleanup-v1 and raw-candidate hash. Preserve raw
candidate and all prior attempts; publish a separate cleaned_candidate only after validation.
Only remove exact duplicate triples and evidence for explicitly null claims. Never change
labels/booleans, fabricate evidence or remove unsupported populated claims. Validate raw
structure with a bounded 256-entry intake, then enforce the existing 32-entry serving schema.
Revalidate only current episode request keys with matching source/config; skip PROCESSING
and SUPERSEDED, use compare-and-swap, preserve attempt budget. No provider construction or
calls. Replay of same revision/raw hash is a no-op. Failures remain visible in coverage.
Gold/dashboard proceed with partial enrichment; no 100% coverage gate for demo activity KPIs.

## ADR-022 — Actual-chat Gold snapshot and partial-enrichment demo
Use isolated chat_* names in configured Gold schema; do not overwrite legacy synthetic
facts. Follow M3's bounded POC publication pattern: one managed Delta snapshot row containing
privacy-limited fact/dimension/bridge/KPI arrays, with typed SQL serving views. An atomic
snapshot avoids inconsistent multi-table publications. These are dimensional views backed
by Delta, not independently materialized Delta tables. Replays are content-hash idempotent.
Reject source/episode mismatch and concurrent changes before publishing; require one writer.
No LLM calls. Keep all observations; only validated, evidence-checked candidates populate
enrichment facts. Preserve unknown signals and enrichment coverage. No raw transcripts,
quotes, prompts, URLs, asset paths or original payloads in Gold. Restricted source drill-down
remains in Silver/enrichment with existing permissions, not an automatic BI grant.
KPI snapshots include ALL, PROJECT, DATE, PROJECT_DATE scopes. Each percentile is recomputed
from underlying observations, not averaged. Dashboard must select exactly one scope; custom
filters use facts and recompute. Unknown dates remain separate null buckets. Gold is a
point-in-time snapshot; enrichment progress requires rerunning Gold. Views hide snapshots
when upstream Silver or interaction episode changes. Operational facts remain despite LLM
failures; no 100% enrichment gate. Large-volume distributed incremental Gold is deferred.
