# M4 — actual-chat interactions and contextual enrichment

Development/local tests complete; live Databricks validation pending. Do not substitute
mock validation counts for real semantic quality results. No Gold changes in this milestone.

## Implementation

interaction_processing/chat_context.py builds observed turn rows, eligible inputs and the
interaction-message bridge from the M3 Silver snapshot. Stable interaction IDs derive from
conversation/turn keys. Ordered roles user+assistant define an eligible complete pair;
unanswered user messages remain incomplete observations, complex turns invalid. Source
conflicts/order issues and noncontiguous turns block inference. Negative latency is invalid.
Observed latency is computed from timestamps, independently of the model.

Default input: current pair plus up to 3 immediately preceding turns, at most 24,000 content
characters. Whole older turns are omitted when necessary; oversized current turns remain
observed but are excluded from inference. No future context. This is a character budget,
not a tokenizer guarantee. Long-range context may be missing: the model must use null rather
than invent labels. Selected context, current content/roles/IDs and limits affect the hash.
Context edits invalidate affected requests, not all historical turns automatically.

llm_enrichment/chat_context.py defines strict Candidate/Evidence models, nullable fields,
validation, mock provider and claim execution. Extracted fields: topic, intent, equipment,
reported_symptom; positive_feedback, negative_feedback, resolution_confirmed,
user_correction, repeated_unmet_request, clarification_requested and follow_up_present.
Non-null false values require evidence too. Null means unexpressed/unknown, not failure.
Schema and excerpts/IDs are validated. Current-user evidence is required for feedback,
resolution, correction and repeated unmet requests; repetition needs two user messages.
Current-assistant evidence is required for clarification. Exact excerpt validation proves
source traceability, not semantic entailment or technical correctness. Manual spot checks
of the first live subset are validation, not a production human-approval workflow.

Only minimized messages/IDs/roles and context/current membership reach the model. Existing
email/phone/credential regex minimization is reused; it is not comprehensive PII detection.
Raw restricted ledgers still hold source context. Do not grant BI readers raw ledger access.

llm_enrichment/chat_manual.py uses isolated Delta tables chat_requests and chat_episodes
in configured enrichment schema, reusing conditional leases/supersession from DeltaLedger.
Requests include provider, model/deployment revision, endpoint, prompt/schema hashes,
taxonomy/evidence policy revisions, generation/context limits. Validated identities are
reused on replay. Failures retry after bounded exponential backoff on later invocations;
refusals/nonretryable failures are terminal. max_attempts defaults 3. Expired claims can be
retried; remote charges may repeat after a crash. Attempts retain candidate/errors/usage
and provider request ID; request transitions retained. Max calls defaults 3 per invocation,
not a global lifetime budget. Concurrency=1, default rate=1 request/second. Serial orchestration
and stable Silver during a run are required. No distributed inference or remote Spark UDFs.

## Contract and notebook

pipelines/llm_enrichment/chat_context.yaml and chat_context.schema.json;
prompts/chat_context_v1.md. Typed config precedence defaults chat_enrichment -> environment
chat_enrichment -> pipeline defaults -> notebook overrides. Unknown parameters rejected.
Notebook: notebooks/interaction_processing/enrich_chat_exports.py.

Stages:
1. interactions: build observed/eligible turns, reconcile all desired request identities,
   publish episode document, install current-source views. No inference.
2. enrich: verify source/provenance still matches episodes; process at most max_calls due
   requests using mock or Databricks provider. Inspect outcomes even when stage succeeds.

Default provider=mock, allow_writes=false, allow_live_content=false. For hosted inference,
set approved endpoint/model/model_revision, allow_live_content=true, max_calls=3 initially.
Authentication comes from notebook dbutils context or DATABRICKS_TOKEN, not widgets/Git.
Install the repository inference extra/openai dependency for live use. No Azure model
integration was added to this POC entrypoint; existing legacy AzureProvider is unchanged.

## Views for validation/future Gold

In configured enrichment schema:
- chat_interaction_observations: all observed turns, eligibility/reasons, latency, IDs and
  content hash, request key if eligible.
- chat_interaction_message_bridge: current-turn membership only; context IDs retained on
  observations/request inputs, not counted as current messages.
- chat_enrichment_status: LEFT JOIN observations to requests; status, attempt count,
  validation reasons; candidate JSON exposed only when VALIDATED.

Views join episode Silver hash to current Silver publication and hide stale episodes.
Old candidates remain in the ledger for audit, not current validated publication. Build
interactions again after source or model/prompt/config changes. New model revision creates
new requests and supersedes old identities. Do not reuse legacy interaction/enrichment views.
Source snapshot and request scans are bounded POC operations; large-volume partitioning is
future work. Source snapshot row is collected before byte validation; M3 bounds its size.

## Validation completed locally

Full suite: 174 tests passed at this milestone. Targeted Ruff and mypy checks passed.
Synthetic tests cover context selection/no future leakage, dependent hash invalidation,
oversize/incomplete/source issues, schema and evidence rejection, current-role constraints,
repetition evidence, minimization, durable replay/supersession, retries/exhaustion/refusal,
and fake-cloud staged execution/batching/stale-source guard. SQL serving views require
actual Databricks validation, not established by fake store tests.

Actual samples: 77 observed/eligible turns, 0 excluded, 154 bridge links. Largest selected
input 5,401 content characters. Mock processed 77 validated requests; unchanged replay made
zero extra calls. Mock outputs mostly null and do not identify actual conversation outcomes.
Temporary local ledger removed after test; actual source data not committed as fixtures.

## Next live gates, one step at a time

User reviews/publishes files; pull/install/restart/import; configure mock with writes off;
validate configuration, then enable writes and build interactions. Expected 77/77/0 and
154 bridge links. Check a metadata-only context sample before any inference. Run 3 mock
requests, inspect statuses, then opt into live provider with explicit model revision and
approved content handling. Rebuild requests for that provider and run 3 calls; inspect
excerpts and labels. Only then increase call budget for remaining sample and verify replay.
M4 is not complete until those live checks and coverage/replay results are recorded.

## Live subset findings and v2 refinement
User confirmed 77 eligible turns, 154 bridge links and 77 pending requests in Databricks.
Three hosted GPT OSS 120B requests validated on their first attempts. Inspection showed
inconsistent equipment/topic labels and ambiguous follow_up_present usage (assistant
invitation, instruction and user continuation mixed together). No full-sample inference
was authorized/executed during this refinement.

Active prompt is now chat_context_v2.md; evidence policy chat-evidence-v2. follow_up_present
means a CURRENT USER continuation of an earlier exchange, with both current-user and
preceding-context excerpts required for true. Assistant invitations/instructions alone
are rejected. Initial turns without context should be null. This remains a model
interpretation, not a semantic guarantee from string-match validation. Navigation requests
should prefer procedure_navigation rather than treating every procedural turn as installation.

chat_label_aliases.yaml contains explicitly curated demo equipment/topic aliases, matched
by trimmed casefolded full label. No substring/fuzzy merging or default equipment assignment.
The raw validated candidate and its evidence remain unchanged. normalized_labels_json on
chat_enrichment_status exposes raw/canonical/mapped fields and alias revision only for
validated requests. Unmapped values remain original; null remains null. Future Gold must
use this canonical projection for grouping while retaining provenance and mapping coverage.

Prompt/policy and full alias mapping hash participate in request identity; rerunning the
interactions stage supersedes old identities and prepares new requests. This conservative
POC reruns inference for alias changes too; a later normalization-only migration could
avoid that cost. Keep max_calls=3 for the next validation. Never delete previous requests.
Pull/install/restart/reload configuration, rebuild interactions, then run three calls and
inspect current-user/context evidence plus normalized_labels_json. No Bronze/Silver rerun.

## v3 feedback/intent refinement (2026-12-05)
The user confirmed all three v2 normalized equipment/topic labels mapped consistently,
with original labels retained. Follow-up evidence improved, but turn 2 classified agreement
to start phase one as positive feedback and cited earlier context for installation intent.

Active prompt: chat_context_v3.md; evidence policy: chat-evidence-v3. Positive feedback
requires an explicit evaluation of the assistance, not politeness/readiness/step completion.
Unexpressed feedback remains null. Intent now requires exact CURRENT USER evidence.
A conservative English full-excerpt/message guard rejects known acknowledgement/navigation-
only positive claims (e.g. yes, thanks, let's start, done/what's next). Mixed explicit appraisal
plus navigation is allowed when the evidence quotes the appraisal. The guard is deliberately
narrow: it is not comprehensive sentiment analysis, does not guarantee negation/sarcasm or
multilingual correctness, and does not silently rewrite candidates. Invalid candidates use
the existing bounded retry/validation-failure path. Semantic interpretation still requires
live subset inspection. Alias mapping unchanged; no new model calls performed locally.
Prompt/policy revision changes request identity, preserving v2 history on reconciliation.

## Active v4 signal contract and corrective retries (2026-12-07)
Supersedes v1–v3 definitions above. Active prompt chat_context_v4.md and policy
chat-evidence-v4. clarification_requested is replaced by user_clarification_requested
(current-user evidence) and assistant_clarification_requested (current-assistant evidence).
User confusion/repetition requests are useful signals, not automatically negative feedback.
An assistant offer to show a diagram or advance is not a request for missing information.
step_completed is an explicit current-user report of an individual step, not verified work.
resolution_scope is nullable individual_step/overall_goal; resolution_confirmed=true requires
overall_goal. Prompt examples distinguish local step progress from overall resolution.
This consistency check does not prove semantic entailment: the model can still incorrectly
label scope overall_goal. Inspect representative outputs, including validated outcomes,
before interpreting KPI values. No technical correctness or physical success guarantee.

On validation failure, the next attempt receives correction_context with the prior candidate
and validator errors. It is untrusted data, not source evidence. Generated text is minimized
again, candidate context is omitted above 12,000 characters, errors capped at 32. Original
message evidence remains the sole validation authority. Provider errors without a candidate
receive no fabricated correction. Existing backoff, attempt caps, leases and audit remain.

Migration: pull/install/restart after user publication; keep existing source/config/model.
Rebuild interactions to create v4 identities for ALL 77 eligible turns and supersede v3
identities without deleting their audit history. Run max_calls=3 and inspect new fields,
then expand only after live review. Do not simply retry the 16 v3 failures. No Bronze/Silver
rerun needed. No v4 live execution has been performed by this local implementation.

## Active v5 response handling and evidence hygiene
Active prompt chat_context_v5.md, policy chat-evidence-v5. V4 signal names remain unchanged.
Evidence list is limited to 32; duplicate (claim, message_id, excerpt) triples and evidence
for null claims fail validation. Short excerpts and only necessary evidence are requested.
Explicit finish_reason=length is retryable within the configured attempt budget; refusal,
content_filter and other unsupported finish reasons remain terminal. There is no automatic
output-token escalation. INCOMPLETE_RESPONSE without historical diagnostics cannot establish
truncation retrospectively. New failed calls retain provider_failures entries with attempt,
error, finish_reason, basic usage counts and sanitized provider_request_id in the restricted
chat_requests payload. Partial generated content and refusal text are not retained.

Rebuild interactions after loading v5; old request history remains, current identities change.
Start max_calls=3 and verify loaded schema evidence maxItems=32 and policy v5 after a clean
package install/restart. Do not reset prior terminal rows manually. Live acceptance pending.

## Evidence cleanup projection — no new inference (chat-evidence-cleanup-v1)
Generation policy remains chat-evidence-v5. No prompt/model/schema/request-key change;
DO NOT rebuild interactions or change token settings for this update. New separate
validation revision records deterministic evidence cleanup, not a new generation version.
Raw candidate and attempt history remain intact. cleaned_candidate removes only identical
evidence triples and entries for explicitly null claims. It never changes interpretation
fields or repairs a quote/ID. Raw structure is validated with a bounded 256-entry intake;
cleaned output must pass the existing strict 32-entry schema, exact source, role and context
checks. Invalid populated claims still fail. New inference also follows this same projection.
The status view publishes cleaned_candidate when available, otherwise legacy validated raw
candidate. Raw records remain restricted. Normalized labels derive from cleaned output.

After publishing, clean-install and restart, verify chat_cleanup.REVISION equals
chat-evidence-cleanup-v1. Restore the SAME v5 runtime configuration (including token budget)
and run only `execute(spark, root, config, "revalidate")`. This stage requires writes but
constructs no provider and needs no live authentication/content opt-in. It checks current
Silver/episode/provenance first, visits only current episode request keys, skips in-flight
and superseded rows, and uses compare-and-swap. Conflicts are reported for later replay.
It preserves API attempt counts and provider error history. Raw hash plus cleanup revision
makes repeated revalidation a no-op. Rows with no candidate (e.g. truncated provider output)
cannot be recovered by cleanup. No fallback to older generations or older candidate attempts.

Output: calls=0, examined/updated/recovered/still_invalid/unchanged/conflicts. `unchanged`
includes no-candidate and already-processed rows, not necessarily validated rows. Check the
current chat_enrichment_status distribution afterwards; no predicted recovery guarantee.
Tests include synthetic fake-Delta recovery/replay and no-provider construction; actual
Databricks CAS/view behavior remains a live gate.

Demo next: publish Gold observations for every eligible observed turn, and enrich only from
VALIDATED cleaned candidates. Failed enrichment must not erase conversation/message/latency
metrics. Expose coverage and unknown outcomes. Do not block Gold/dashboard on 100% enrichment.
