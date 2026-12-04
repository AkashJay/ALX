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
