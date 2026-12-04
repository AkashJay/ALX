# Actual chat Silver — M3 development

Source: the M2 chat_text_raw/chat_voice_raw tables. Input adapted_json must come from
chat-snapshot-v1; quarantine and unsupported adapter observations appear as rejections.
No changes to the legacy synthetic/revision-based canonicalizer or universal ingestion.

## Processing semantics

Scoped message keys deduplicate identical source payloads across receipts/files/streams.
Preserve source filenames, observed export streams, observation count and warnings.
Conflicting payloads for the same message key are withheld and listed in chat_conflicts;
there is no reliable source ordering to pick a winner. Current canonical rows can therefore
be removed when a new conflict is observed. Later Gold publication must use the new Silver
snapshot/hash and invalidate dependent interpretations. Deletion is not inferred from
missing data in a later file: this job reads all retained Bronze observations.

Sessions are derived only from observed message identities. First/last observed timestamps
and their span do not imply formal session start/end or time spent working. A session with
all messages conflicted has zero canonical messages and null timing, with conflict count.
Order ties, nonmonotonic timestamps and index gaps are explicit issues for subsequent
interaction validation. They are not silently reordered into supposedly valid turns.
No source channel, technician, feedback, revision or content permission is fabricated.
Null/empty/missing metadata stays distinct in source_payload_json; nested unknown fields
are retained. Reference rows preserve kind and ordinal, not guessed equivalence between
citations and source_refs. Tools deduplicate names per message, not claimed call counts.

## New objects

Physical Delta table in configured silver_schema: chat_snapshot_publication, one current
payload with snapshot_hash. One MERGE atomically replaces the complete publication.
No-op publication when hash unchanged. Typed views:
- chat_conversations
- chat_messages (contains restricted text and source_payload_json)
- chat_references (citations and source_refs, ordinal plus full payload_json)
- chat_tools
- chat_images
- chat_procedures
- chat_conflicts
- chat_rejected
- chat_issues

These are Silver, not Gold dashboard views. Restrict the publication table and all views
because they contain or reference conversation content. No grants are changed by this job.
View DDL installs after publication; rerunning repairs incomplete view installation if needed.
Atomic publication is not a promise of transactional consistency across separate BI queries.

## Configuration and execution

Contract: pipelines/silver_processing/chat_snapshots.yaml. Precedence: defaults.yaml
chat_silver -> environment chat_silver -> contract defaults -> typed runtime overrides.
Notebook: notebooks/silver_processing/process_chat_exports.py. Parameters root, environment,
catalog, bronze_schema, silver_schema, allow_writes, max_receipts and max_input_bytes.
Default schemas equiprag_bronze/equiprag_silver; catalog supplied at runtime.
Initial cloud validation: existing workspace catalog; read M2 raw tables and create objects
in existing Silver schema. Start allow_writes=false. User-guided cloud run is pending.

POC bounds default 10,000 raw receipts and 16 MB input; oversized input fails before writes.
Full-history extraction uses a bounded driver iterator, not an unbounded collect. Requires
single writer, serialized initial publication and stable upstream Bronze during execution.
This is not a scalable incremental implementation. Do not change source schemas or delete
Bronze to work around limits; later work must implement partitioned incremental state.

## Actual-sample local results

154 receipts -> 154 canonical messages, 2 sessions, 77 observed turn keys.
68 reference rows, 84 distinct message/tool associations, 15 image references and
41 procedure observations. Zero conflicts, rejected observations or ordering issues.
Repeating the full input doubles observed receipt counts but leaves 154 canonical messages;
reversing input order produces exactly the same result. Child rows have canonical message
parents. No source data copied into committed tests: tests use synthetic structures.

M3 live gate (pending): package update/import, dry configuration, one write-enabled run,
2/154 count reconciliation, related-table counts, zero conflicts/rejections/issues, and
repeat run preserving snapshot hash and canonical counts. Do not run old interactions
against these new views yet; M4 adapts interactions/enrichment separately.
