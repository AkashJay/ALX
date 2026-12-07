# Actual-chat Gold and KPI serving contract

Local implementation complete; Databricks SQL/Delta validation pending. Dashboard is the
next milestone after live reconciliation. This pipeline performs no LLM calls and does not
require 100% enrichment coverage. Current user-confirmed baseline: 2 conversations, 154
messages, 77 observed turns, 69 validated enrichments and 8 retryable requests.

## Run and storage

Thin notebook: notebooks/gold_processing/publish_chat_analytics.py.
Modules: gold_processing/chat_analytics.py (pure constellation), chat_metrics.py (pure KPIs),
chat_manual.py (typed config, bounded reads, publication and views).
Contract: pipelines/gold_processing/chat_analytics.yaml (defaults and explicit typed fields).
Config precedence: config/defaults.yaml chat_gold -> environment chat_gold -> pipeline defaults
-> typed runtime overrides. Unknown overrides/unsafe identifiers rejected. No credentials.

Use the same catalog/Silver/enrichment schemas as the validated chat runs and choose the
project Gold schema (demo: workspace.equiprag_gold). Schema must exist; runner does not
create catalogs, schemas, grants or external locations. Require USE CATALOG/SCHEMA, SELECT
on input snapshots/ledger, and CREATE/MODIFY/view privileges for the Gold destination.
Run allow_writes=false to inspect config; run() refuses writes until enabled.

One serialized writer only. No ingestion, Silver, interactions or enrichment rerun needed.
For the demo, call load_settings(root, "dev", overrides), then run(spark, root, config).
Default limits: 10,000 source messages/turns/current requests, 64 MB serialized input/output.
This is bounded driver processing for this POC, not distributed incremental production Gold.
A single source snapshot row is materialized before its byte check; upstream bounds apply.

Managed Delta table chat_gold_publication holds one atomic current snapshot. Typed
chat_fact_*, chat_dim_*, chat_bridge_* and chat_kpi_* objects are SQL VIEWS backed by this
Delta snapshot, not individual Delta tables. This follows the Silver POC publication pattern
and avoids inconsistent cross-table writes. Later materialization can preserve these grains.
Content/contract/source hashes make unchanged replay a no-op at the Delta data-write level;
view definitions are reapplied. published_at stays unchanged on an unchanged replay.

Current Silver hash must match the interaction episode. Requests must match the current
interaction content/provenance, not superseded history. Recheck all inputs immediately before
publication and abort if changed. This is not distributed multi-writer transaction control.
Views hide the snapshot after a Silver or episode change. Enrichment-only progress is an
as-of snapshot: rerun Gold to update it. chat_publication_status exposes publication time,
source_current and lineage hashes. Failure before merge preserves the prior publication;
view-creation failure after merge requires rerunning the same command.

## Facts and dimensions

All object names below have chat_ prefix in the configured Gold schema.

| Object | Grain |
|---|---|
| fact_conversation | One observed session; cohort date is first observed UTC date |
| fact_message | One canonical message; role, UTC activity date/time, lengths and metadata flags |
| fact_interaction_observation | Every observed source turn, eligibility, pairing state, latency and enrichment status |
| fact_interaction | One VALIDATED interpretation per eligible turn, with request/content/model/policy lineage |
| fact_procedure_observation | One message's source-supplied procedure coordinates; not proof of performed work |
| fact_quality_evaluation | Empty schema only, pending approved technical evidence and rubric; no scoring implemented |

Dimensions: dim_date, dim_project, dim_equipment, dim_topic, dim_intent, dim_input_mode,
dim_export_stream and dim_document. Null foreign keys represent unknown labels/dates/modes;
no invented technician, microphone channel, session closure or success. Label grouping uses
explicit equipment/topic aliases. Project/document IDs are scoped; document filename aliases
select a deterministic representative display value. No SCD history is inferred from samples.

Bridges: bridge_interaction_message (current membership only, one membership per message),
bridge_message_stream, bridge_message_document, bridge_message_tool, bridge_message_image.
Document references deduplicate identical message/document/kind/record/page/section/match
rows; distinct citation and source_ref kinds are preserved. Messages with both are counted
only once in reference coverage. Tool associations are not invocation counts. Image bridge
exposes opaque IDs only, never asset URLs/paths. Do not join bridges into fact counts without
first reducing to the required fact grain.

No transcripts, message excerpts, original payload JSON, prompts, source URLs or asset paths
are published. Model topic/equipment/symptom labels and allowlisted document descriptors are
analytical attributes, still requiring appropriate access. Raw conversation exploration
remains in restricted Silver/enrichment; this change creates no unrestricted raw-text view.

## KPI views and filtering

Each KPI view has explicit scope: ALL, PROJECT, DATE, PROJECT_DATE (source-quality is global).
Select exactly one scope. For PROJECT/PROJECT_DATE select project_key; for DATE/PROJECT_DATE
select date_key. Never sum ALL plus scoped rows. A null date_key in a DATE scope is an unknown
date bucket, not the ALL scope. Custom date ranges or equipment/channel filters must query
facts and recompute metrics. Never average daily medians/p95s. Dashboard must implement these
filter rules; broad unrestricted filtering of the precomputed rows would be incorrect.

| View | Dashboard purpose |
|---|---|
| chat_kpi_overview | Cohort conversations vs active conversations, messages, turns and validated coverage |
| chat_kpi_response_experience | Median/p95/max stored response seconds; timed/unknown counts, incomplete/invalid turns |
| chat_kpi_signals | Explicit feedback, user/assistant clarification, step completion, reported overall resolution, corrections, repetition, follow-up |
| chat_kpi_user_needs | Topic/equipment/intent keys and counts, unknown labels, shares among validated turns |
| chat_kpi_documentation | Citation/source-ref presence, metadata coverage, tool/image presence and first-speech availability |
| chat_kpi_document_usage | Distinct assistant messages per document/page/reference kind; join dim_document for display |
| chat_kpi_procedures | Observed procedures, repeated coordinate observations, terminal flags; not repair completion |
| chat_kpi_pipeline | Enrichment status distribution including unvalidated observations |
| chat_kpi_source_quality | Silver receipts, rejections, accepted observations, conflicts and canonical counts |

Signal true_rate_among_assessed = true/(true+false); unknown/null is not false. Each row
exposes true/false, assessed, unknown_validated, unvalidated and total observed counts plus
assessment coverage. Step completion is separate from overall resolution; model claims
remain unverified interpretations. Enrichment coverage = validated/all observed turns.
A zero denominator yields null, not 0%. Labels in user-needs may be unknown for validated
turns; overall enrichment gaps are shown in overview/pipeline rather than fabricated labels.

Reference rate = assistant messages with citations OR source_refs / assistant messages with
at least one non-null metadata field. Empty [] is known absence; absent/null is unknown.
Both metadata coverage and unknown counts are exposed. This is recorded-reference usage,
not correctness or grounding accuracy. First-speech timing is source-supplied, not inferred.
Response percentiles use linear interpolation p*(n-1) directly over observed nonnegative
latencies, including turns whose enrichment failed. Conversation duration is observed span,
not labor time. All date semantics are UTC and timestamp strings retain UTC offsets.

## Live acceptance — one step at a time

1. User publishes/pulls, clean-installs the package and restarts Python. Import Gold settings/run.
2. Configure the existing schemas, enable writes, run Gold once. Expect 2/154/77/69 main facts
   if source/ledger are unchanged, 41 procedure observations, zero quality-evaluation rows.
3. Query counts and overview: select * from workspace.equiprag_gold.chat_kpi_overview
   where scope='ALL'. Expected validated coverage 69/77, unvalidated_turns=8.
4. Inspect response/documentation/signals; values must reconcile with source and coverage.
   Look at unknown counts rather than interpreting null as negative. Check dimension joins.
5. Repeat Gold and compare snapshot_hash; unchanged input must give the same hash/counts.
6. Proceed to local dashboards/ implementation reading governed Gold views. No new model
   calls are required for these acceptance steps or to show operational metrics.

Local actual-file mock check: 2 conversations,154 messages,77 turns,41 procedure rows;
77 mock validated outputs (not the live 69). Median observed latency 2.118573 s, p95
8.3196774 s; 43/77 assistant messages have references (4 citations,39 source_refs), 11 have
images,77 have tools,73 have first-speech timing. These are structural local checks, not
executed Databricks Gold results or actual semantic enrichment assertions.
