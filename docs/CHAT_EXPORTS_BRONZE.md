# Actual chat exports: milestone 2

Implemented: pure snapshot parser, local durable receipts, serverless Auto Loader entrypoint
and thin notebook. This is Bronze only; do not run the old Silver pipeline against these
new tables. Snapshot reconciliation and KPI publication are subsequent milestones.

## Objects and configuration

Package modules: conversation_ingestion/chat_adapter.py and chat_bronze.py.
Contract settings: pipelines/conversation_ingestion/chat_exports.yaml. Precedence is
config/defaults.yaml chat_exports -> environment chat_exports -> contract defaults ->
allowlisted typed runtime fields. Unknown fields rejected. Catalog/schema/namespace are
safe identifiers; paths accept managed UC volumes or ADLS and cannot overlap checkpoints.
Read paths are landing_root/text and landing_root/voice; tables are chat_text_raw and
chat_voice_raw in configured catalog/schema. chat_exports_quarantine is a restricted view
over both raw tables. Checkpoints are checkpoint_root/chat_text and checkpoint_root/chat_voice.
Defaults do not change existing conversations/messages/feedback feeds.

Each cloud receipt stores raw line, export stream, source filename, file modified time,
ingestion timestamp, adapted JSON and quarantine reason. All nested and unknown fields
remain in raw and accepted source_payload; missing/null/empty fields are not conflated.
Adapted keys are scoped by namespace/project/session. Canonical identity excludes export
stream, so eventual Silver can deduplicate a repeated message across streams. Observations
retain stream provenance. Repeated rows are retained in Bronze; dedup belongs to Silver.
Invalid JSON/required fields/timestamps/indexes/metadata types quarantine the row; supplied
content-length mismatch is a warning without silently rewriting the source value.
Source revisions, permission, channel, formal session end and delete events are not invented.

Cloud parsing is a pure Python Spark UDF returning JSON (no LLM/network call). Auto Loader
reads immutable UTF-8 JSONL as text, using independent per-stream checkpoints. Original
files remain the authoritative byte-level source. Non-UTF8 bytes are quarantined and retained
as hex by the local validator; cloud text decoding parity is not yet validated. Exporters must
produce valid UTF-8. Auto Loader does not enforce file immutability for the producer:
allowOverwrites=false means overwritten files must not be relied upon as updates.

Keep namespace, adapter version, paths and target names fixed for a checkpoint lifecycle.
Changing those requires an explicit new checkpoint/backfill plan, not silently reusing state.
Do not delete checkpoint state to retry a failed run. No reset operation is supplied.
Run a single writer per target. Source read and destination create/write privileges required.
Quarantine includes raw content and must receive the same restricted access as raw tables.

## Local validation

Call ingest_local(state_sqlite_path, landing_directory) with text/ and voice/ children.
This is a SQLite local receipt/checkpoint harness, not the RAG source SQLite connector.
It commits receipts and file checksum together, skips an unchanged file on replay and
rejects changed files/configuration. Adapter results do not call the legacy event validator.
Tests use synthetic structural records, not real conversation content.

Actual supplied samples were copied into a temporary validation directory (deleted after
execution): first read 154 accepted, 0 quarantined; same-file replay 0 receipts. Distinct
adapted identities: 154 messages, 2 conversations, 77 turns; zero content-length warnings.
This validates parsing and local receipt semantics, not Databricks streaming runtime.

## Later user-guided Databricks gate (not executed yet)

Notebook: notebooks/conversation_ingestion/ingest_chat_exports.py. Install changed package,
restart Python, then configure cells individually. Do not Run All before reviewing settings.
Example roots:
- landing_root: /Volumes/workspace/equiprag_bronze/equiprag_landing/chat_exports
- checkpoint_root: /Volumes/workspace/equiprag_ops/equiprag_checkpoints/actual_chat_v1

Upload text_chat_log.jsonl to text/ and voice_chat_log.jsonl to voice/ using unique immutable
export filenames. Keep README, Markdown and PDF outside these two input trees. Input files
contain a folder with a trailing space locally; use the exact local paths when locating them.
Start allow_writes=false; set true only for the explicit manual ingestion step.
Expected first-run table counts: text 8, voice 146, quarantine 0. Same-file replay should
leave counts unchanged. A distinct re-export filename adds raw observations, by design.
Local tests are not proof of serverless Python-UDF execution or Auto Loader access; user
must report actual cloud counts/errors before marking this gate passed.
