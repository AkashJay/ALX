# Actual chat exports — analytics POC specification

Status: dashboard sections approved by user on 2026-12-04; implementation pending.
This is the milestone 1 specification, not a claim that new tables/views exist.

## Objective and boundary

Convert landed application chat JSONL into Bronze, canonical Silver, interactions,
evidence-backed enrichment and dashboard-ready Gold. Management should understand user
needs, response experience, observable progress/difficulties and documentation usage.
Universal ingestion is owned by the separate chat. Assume immutable uniquely named files
arrive in configurable managed-volume folders. No source extraction changes in this work.
Existing synthetic event pipeline remains a regression target. No automatic publication
of actual source files to GitHub or use of actual conversations as committed test fixtures.

Approved dashboard sections: overview, user needs, response experience, progress and
difficulties, documentation usage, procedure assistance, restricted conversation explorer.
No numerical answer-correctness score, physical repair success inference or human approval
workflow. Manual PDF availability does not itself authorize technical quality scoring.

## Source truth and landing

Actual source is per-project SQLite; provided JSONL is a manual export, not a recurring
production feed. A final export protocol, ordering/revisions and deletion signals remain
unagreed. This POC treats files as observed message snapshots, not authoritative inventories.

Default demo landing root (override through validated config):
/Volumes/workspace/equiprag_bronze/equiprag_landing/chat_exports/
- text/text_chat_<unique_export_id>.jsonl
- voice/voice_chat_<unique_export_id>.jsonl

Only JSONL enters these folders. Markdown and PDF are reference material. Use independent
Auto Loader checkpoint/schema state per export stream. Folder labels identify export stream,
not proof of microphone input. Immutable source records and original nested fields stay in
restricted Bronze with source filename, ingestion time, stream and payload hash.

## Mapping and snapshot rules

- Conversation key: deterministic hash of source namespace, project_id, session_id.
- Message key: deterministic hash of source namespace, project_id, session_id, message_id.
  Retain original identifiers alongside canonical keys.
- Turn key: conversation plus turn_index; validate consistent contiguous message ordering.
- timestamp_utc -> message timestamp; message_index -> supplied order, not filename order.
- role/content -> restricted canonical message content. Preserve project and stream context.
- input_mode -> source input mode; absent stays unknown, not inferred microphone/text input.
- Session summary: first/last observed message and observed span. No fabricated title,
  technician, formal session close, feedback rating, source revision or modified timestamp.
- Exact duplicate keys + payloads: one canonical message. Retain receipt history.
- Same key + different payload with no authoritative ordering: conflict/quarantine, not
  arbitrary last-ingested-wins. Affected metrics expose exclusion counts.
- Missing records in another file are NOT deletions. Explicit deletion protocol deferred.
- Validate lengths/timestamps/indexes, nonnegative timing, source linkage and nested types.
- content_permission is a configured handling policy, never fabricated source consent.
  Existing source-content gate must be respected when adapting actual data for live LLM use.
- Preserve citations, source_refs, images, tools_used, procedure, spoken_text/segments,
  first_speech_ms, source_match and diagram_closed with explicit provenance.
- JSON null, empty list and absent field remain distinguishable for coverage metrics.

## Proposed Gold grains (new/extended, not yet implemented)

fact_conversation: one canonical observed session; project/date keys, observed span,
counts and stream/input-mode coverage. Session cohort date is first observed activity.
fact_message: one canonical message; message date/time, role, content length, input mode,
response timing, available first-speech timing, source-metadata presence indicators.
No unrestricted raw text in ordinary Gold/BI projections.
fact_interaction_observation: one observed source turn, including incomplete/invalid state;
separate operational counts from enrichment publication eligibility.
fact_interaction: validated logical turn with validated enrichment only, preserving existing
publication meaning. Join observational turns to enrichment using LEFT JOIN for coverage;
an LLM failure must not hide operational activity or latency.
fact_procedure_observation: one message/procedure observation, not inferred completed work.
bridge_message_document_reference: distinct source reference per message with reference kind,
record/document/page/section, explicit citations versus source_refs and match provenance.
bridge_message_tool and bridge_message_image: distinct message-tool/message-image associations.
Dimensions: date, project, export stream/input mode, equipment, topic, intent and document.
Do not invent technician or agent-version dimensions when data is absent.
Restricted conversation explorer: separate authorized projection, source messages, timing,
references, classification and exact supporting evidence; not public aggregate dashboard access.

## KPI contracts

All rates expose numerator, eligible denominator, excluded/unknown count and coverage.
Zero denominator -> null rate, not zero. Distinct-grain aggregation before bridge joins.
Time filters use message/turn timestamps for activity and first-observed date for session
cohorts; display cohort meaning. UTC timestamps, seconds for displayed response durations.
Percentiles: continuous linear interpolation (p*(n-1)); median is p=0.5, p95 p=0.95.
Never average subgroup medians/p95s; recompute from underlying eligible observations.

| Section / measure | Grain and definition | Interpretation / exclusions |
|---|---|---|
| Conversations | Distinct canonical conversations in stated cohort | Observed sessions, not distinct people |
| User turns | Distinct observed turn keys with a user message | Show complete/incomplete/invalid separately |
| Messages and assistant responses | Canonical messages by role | Deduped, conflicts excluded and counted |
| Observed duration | Last minus first observed timestamp per session | Not labor time or formal session duration |
| Equipment/topic/intent mix | Distinct validated interactions per label | Show enrichment coverage; unknown separate |
| Median/p95 response time | Nonnegative paired user-to-assistant stored timestamp difference | End-to-end stored timing, not TTFT; reconcile supplied latency |
| Slowest turns | Rank measured paired latency | No failure classification based on unapproved threshold |
| First-speech time | Supplied nonnegative first_speech_ms, count availability | Experimental supplied metric pending producer timing definition |
| Explicit positive/negative feedback | Validated explicit user statements scoped to turn/context | Not assistant self-assessment; unknown if unexpressed |
| Reported resolution | Explicit user confirmation of resolution | Reported outcome, not verified repair |
| Corrections/disagreement | Validated user correction/dispute evidence | Signal, not proof assistant was wrong |
| Repeated unmet request | Contextual repeated request with evidence of unmet need | Repeated procedural next-step requests alone do not qualify |
| Clarification/follow-up | Evidence-backed classification among assessed turns | Neither automatically good nor bad |
| Incomplete turns | Observed user turns without paired assistant | Snapshot may stop mid-turn; not automatic system failure |
| Recorded source-reference coverage | Assistant answers with nonempty citations OR source_refs / answers with at least one such field observed non-null | Show all-answer coverage and unknown metadata count; not grounding accuracy |
| Citation/source-ref breakdown | Separate counts and coverage by reference kind | Voice source_refs must not disappear because citations=[] |
| Manual/page usage | Distinct assistant messages referencing document/page | Dedup overlapping references; no fact fanout |
| Source-match categories | Source-reported categories and missing/not-captured separately | A text match is not correctness verification |
| Tool/image usage | Distinct assistant messages per tool/image presence | Tools list does not give invocation counts |
| Procedure activity | Distinct session/procedure keys and observed step coordinates | Counts observed progression, not verified execution |
| Repeated steps | Repeated non-null procedure/phase/step coordinates in distinct messages | May be intentional; not automatically difficulty |
| Terminal signals | Observations with procedure.is_terminal=true plus distinct affected procedures | Not completion/success rate |
| Pipeline coverage | Source/accepted/quarantined counts, complete turns, enrichment statuses | Separate data/processing issues from conversation outcomes |

Enrichment extensions require versioned strict schema/prompt/taxonomy and source evidence.
Use nullable/unknown outcomes, not false-as-missing. Provide bounded preceding context for
short follow-ups. Context selection affects content hashes/request identities; context changes
must invalidate dependent enrichment. Record evidence message IDs and excerpts, model/prompt
revision and validation status. No speculative categories populated to make a dashboard busy.

## Proposed serving views

vw_conversation_overview, vw_user_needs, vw_response_experience,
vw_conversation_signals, vw_documentation_usage, vw_procedure_assistance,
vw_pipeline_coverage and restricted vw_conversation_explorer.
Names finalised during implementation; retain compatible existing serving views.
Filters: project, date, export stream/input mode, equipment/topic where available. Label
sample size, source window and enrichment completeness. Do not infer trends from two sessions.

## Measured source baseline (2026-12-04 local read-only profiling)

| Measure | Text export | Voice-workflow export |
|---|---:|---:|
| Sessions | 1 | 1 |
| Messages | 8 | 146 |
| Paired user/assistant turns | 4 | 73 |
| Median supplied response latency (ms) | 5755.5 | 2063 |
| Assistant answers with citations | 4 | 0 |
| Assistant answers with source_refs | 0 | 39 |
| Assistant answers with tools_used | 4 | 73 |
| Procedure observations | 0 | 41 |
| Terminal procedure observations | 0 | 2 |

Combined 2 sessions, 154 messages, 77 pairs. All voice-workflow records have
input_mode=text_injected. All samples dated 2026-11-18. No within-file duplicate message
IDs; reported content lengths and paired latency match checks passed (2 ms latency tolerance).
Counts are profiling evidence, not assertions that Gold or live LLM adaptation is complete.
Outcome-label totals remain unknown until implemented and validated; do not fabricate them.

## Milestones and user gates

1. KPI/source specification: complete with this document and approved dashboard scope.
2. Adapter/Bronze: implement typed source contract, immutable receipts, rejects and config;
   local malformed/duplicate/conflict tests; then guide user upload and verify counts.
3. Silver: canonical sessions/messages and child metadata; replay and FK reconciliation.
4. Interactions/enrichment: pair validation, contextual signals, schema/evidence tests and
   local mock end-to-end run; live subset only after user configuration, then full sample.
5. Gold: explicit grains, dimensions/bridges, publication/coverage handling and reconciliation.
6. KPI views: known-input numerical tests, null coverage, p95 and fanout tests.
7. Dashboard: build views/visuals, user verifies figures and explanation for management.
8. Replay/readiness: unchanged source must not inflate canonical/Gold facts or repeat unchanged
   enrichment unnecessarily; record user live results and known production limitations.

At each gate explain results, give ONE Databricks action and wait for output. Do not commit,
push or deploy without user request. Do not treat completion of this spec as completed code.

### M4 v4 KPI clarification (2026-12-07)
Report user clarification and assistant clarification separately. Report user-reported
step completion separately from user-reported overall goal resolution. These are nullable
candidate interpretations with role-specific source evidence; no verified execution claim.
resolution_scope distinguishes individual_step from overall_goal, and overall resolution
requires the latter. Scope itself is model-interpreted; validation is not semantic proof.
All Gold/dashboard coverage must use the active version, not mix superseded v3 results.
