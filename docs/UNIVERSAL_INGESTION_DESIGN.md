# Universal ingestion platform — research and implementation contract

Date: 2026-11-29. Status: researched design; connectors are NOT implemented or live-tested.
Scope: user-authorized reusable source ingestion upstream of EquipRAG analytics. A thin
Databricks notebook is the initial UI. Python modules own all processing. Initial connector
families: SharePoint, JDBC databases, external HTTP APIs. No new web app or LLM dependency.

## Product promise and boundary

A common framework loads configured datasets into Unity Catalog-governed raw storage.
Common source behavior is declarative; exceptional protocols require registered, tested
connector extensions. No claim that every API/database/SharePoint feature works merely
by supplying a URL. Each connector publishes a versioned capability matrix. Unsupported
combinations fail validation, not silently downgrade to full scans or ignore parameters.

Structured data lands in raw Delta tables; binary documents land in UC volumes with Delta
metadata/manifests. UC governs these objects; cloud storage holds their contents. Generic
raw data is not automatically an EquipRAG conversation. Explicit downstream mappings are
required. File ingestion is distinct from document parsing, OCR, chunking and RAG indexing.

## Lessons from existing platforms

Airbyte models connector behavior with manifests: inputs, authentication, record selection,
pagination, incremental sync, partitioning and error handling. dlt's REST API source similarly
separates client/authentication from resource paths, params, data selectors, pagination and
incremental logic. Follow that separation rather than a branch-heavy notebook or unrestricted
Python snippets in parameters. Dependency adoption remains a separate compatibility/license/
maintenance decision; this research does not install an external platform.

## Notebook contract

Separate notebook notebooks/universal_ingestion/ingest.py (planned). Source dropdown first;
explicit setup cell renders the applicable fields. Changing a widget must not run ingestion
automatically. Changing source type requires refreshing the parameter section. Databricks
widgets are strings: parse numbers, booleans, lists and JSON using typed models; reject
invalid values. Do not assume native widgets are a reactive web form.

Package entrypoints for setup, validate, test_connection, discover/preview, run, status.
Validation is offline; connection/discovery/preview are bounded source reads, with no
checkpoint advancement or destination publication. Run displays scrubbed effective settings,
source capability warnings, counts, status and durable resume information. Widget values
remain the configuration interface; no mandatory external config file for the first release.

Small common fields use individual widgets. Structured advanced configuration uses JSON
text widgets: headers_json, params_json, body_json, pagination_json, incremental_json,
source_options_json. Every object has a schema. Arbitrary request data keys are allowed
where the source needs them; framework control keys are strict and unknown ones fail.
Conditional fields are required only when their feature is selected. Secret values never
belong in widgets; pass named secret/identity/UC connection references instead.

Required common fields: source_type, dataset_id, target_catalog, target_schema,
target_table (records) or target_volume (files), sync_mode, source selection, auth reference
where required. Run identity is separate from dataset identity. Operational namespace is
explicit/configured; do not mix raw arbitrary source data with conversation state tables.

Optional/conditional common fields: filters, selected columns, primary keys, state location,
initial position, lookback, schema policy, fetch/page/batch limits, timeout, request rate,
maximum retries, file-size limits and backfill window. Mutually exclusive settings fail early.
Settings precedence: defaults -> environment -> allowlisted pipeline settings -> validated
notebook runtime overrides. Persist a redacted effective configuration hash with each run.

## Connector capability targets

### SharePoint

Expose resource modes document_library, list and scoped discovery of both. Discovery
requires a permitted site/site set; it is not an unrestricted tenant crawl. Required values
include tenant/auth reference, site identity and resource identity or explicit discovery
scope. Optional folder/recursive scope, field selection, metadata-only/content mode, file
filters, size bounds and versions/attachments switches are capability-dependent.

Document libraries: use Microsoft Graph drive-item delta, follow nextLink, keep deltaLink
as an opaque token; account for files, folders, moves, renames, updates and deleted facets.
Lists: use Graph v1.0 list-item delta and field values. Stable source identity uses site,
drive/list and item IDs, not filename. Each discovered resource has separate durable state.
Deduplicate repeated delta entries according to documented source semantics; delta describes
latest state, not a complete event-by-event history. Preserve source version/ETag and
collection metadata. Do not invent monotonic revision numbers from opaque ETags.

Files: download bounded chunks, verify completion before publication, version object paths,
record content hash/size/version and commit a manifest. Distinguish metadata-only changes
from content changes when supported. Downloads and Delta writes are not one transaction;
recovery handles orphan staging artifacts and incomplete manifests. Short-lived download
URLs are sensitive: never persist/log them or forward Graph auth to unrelated download hosts.
Folders/items excluded by filters must still be reconciled if they previously belonged to
the dataset. A move out of scope is distinct from a confirmed source deletion.

All supported file types can be copied as bytes without promising text extraction. Historical
file versions, SharePoint list attachments, permissions/ACL fidelity, site pages and permission
inheritance each need an explicit adapter/endpoint contract and tests; no blanket 'all
SharePoint' claim. Where Graph coverage is insufficient, add a SharePoint REST extension
with its own auth audience and capability tests, not a silent fallback. Source ACL metadata
alone does not enforce destination access. Removing source access is not a deletion signal.

Expired delta token (410): stage a fresh enumeration and reconcile only when complete;
never advance to 'latest' and skip unknown changes. Preserve the last committed generation
until resync succeeds. Honor Graph Retry-After throttling with bounded retry budgets.

### JDBC databases

Target Databricks Serverless through an existing JDBC Unity Catalog connection. Notebook
passes connection_name and source table OR approved read query, with source dialect where
needed; connection creation/driver/URL/credentials are a separate provisioning operation.
Use registered dialect-specific quoting/literal handling and read-only source privileges.
Raw SQL is an explicitly controlled option, not concatenation of arbitrary widget fragments.
Custom SQL must expose stable keys and incremental columns if incremental mode is selected.

Support initial snapshot and subsequent watermark-based reads. Required for watermark mode:
key columns, watermark column/type, known source update semantics and null policy. Capture
a run upper bound; read bounded windows with overlap and dedup, stable tie handling and
appropriate consistency semantics. A timestamp+key cursor alone cannot recover updates
committed late behind that cursor; document source guarantees and reconciliation strategy.
Parallel partitions/fetch sizes are bounded and separately configured from incremental
filters. Partition boundaries are not an incremental filter. Preserve decimals/timestamps,
binary values and nulls without lossy blanket string conversion.

Timestamp polling is not log-based CDC and does not detect arbitrary hard deletes. Deletion
modes: explicit soft-delete marker, dedicated source change feed/CDC adapter, or completed
full-snapshot reconciliation. Log-based CDC requires database-specific adapters/permissions
and runtime support; it is not a generic JDBC option. Validate JDBC drivers/dialects and
network reachability individually; do not promise all drivers on every workspace.

### External APIs

Initial common protocol: HTTP REST, JSON records; optional file-response mode. Parameters:
base URL, resource path, retrieval method (GET or explicitly read-only POST), query params,
non-secret headers, JSON/form body, record selector, auth reference, pagination and incremental
policy. Nested selectors must follow a defined syntax. Do not execute arbitrary expressions.

Auth target matrix: none, header/query API key via secret reference, bearer token, Basic,
OAuth2 client credentials. Refresh-token flows, signed requests, mTLS and unusual grant
flows are separate tested extensions. Never blindly retry non-idempotent POST operations.

Pagination target matrix: none, page number, offset/limit, body cursor, response next URL,
HTTP Link header. Each declares parameter injection, continuation extraction and termination
conditions. Detect repeated cursors/URLs and enforce page/byte/time bounds. A bound reached
means PARTIAL, not successful completion. A temporary page token is not automatically a
valid next-run incremental token. Respect API-specific empty-page semantics.

Incremental modes: updated-since watermark, durable source change token, configured time
windows, or complete snapshot when no changes API exists. APIs must actually support the
chosen filters/ordering. Deletions need tombstones/change feeds or complete authoritative
snapshots; never infer deletion from an empty error response or partial scan.

Nested parent-child endpoints use per-parent checkpoints and bounded fan-out. Async export
jobs, GraphQL, XML/CSV feeds, unusual pagination and proprietary auth are registered
extensions with their own contracts. Raw params/headers alone do not implement those flows.
Explicit status handling: transient throttling/5xx/network failures, refreshable auth expiry,
permanent authorization/schema errors, and a bounded dead-letter policy. Respect Retry-After.

## Shared engine and state correctness

Planned separation:
- pipelines/universal_ingestion/: schemas, capability declarations, defaults/examples.
- src/equiprag_system2/pipelines/universal_ingestion/: typed configuration, connector
  registry, source adapters, coordinator, UC writers, notebook helpers.
- src/equiprag_system2/common/: truly shared secret resolution, transport/logging utilities.
- notebooks/universal_ingestion/: widget setup and thin invocation only.
- tests/: fake source transports, state-machine tests, connector acceptance suites.

Lifecycle: validate -> preflight -> acquire dataset lease -> load committed state -> fetch
bounded source batch -> durable raw write/quarantine -> commit batch manifest -> checkpoint
advance -> metrics/release. State is scoped by dataset + source identity + stream/partition
+ destination + configuration revision. Run ID must never be the checkpoint identity.
Changes to source/filter/key/destination semantics cannot silently reuse incompatible state.

Maintain committed incremental position separately from in-progress page/resume position.
Use conditional updates/fencing to reject stale workers. A crash after data write but before
state commit causes replay, never skipped data. Idempotent destination keys make that replay
safe where stable source identities exist. Without stable keys/version semantics, explicitly
declare append/snapshot guarantees; do not promise exactly-once end-to-end ingestion.

Raw events preserve source payload, source identity/key, operation where known, source
version/cursor, source and ingest timestamps, run/batch/config/connector revision and payload
hash. Source snapshots, observed changes and full change history are distinct guarantees.
Deletes become raw tombstones; physical retention/purge is a separate policy. Current-state
projections do not overwrite the raw receipt history.

Proposed control objects (names configurable): ingestion_runs, ingestion_state,
ingestion_batches, ingestion_rejections and ingestion_file_manifest. UC Delta does not give
an assumed cross-table/filesystem transaction. Use committed batch visibility and replay
protocols, rather than treating all those writes as atomic. Fail closed on undurable batches;
quarantining an item must durably preserve enough information for recovery before advancing.

Schema modes: preserve raw JSON/binary regardless of typed projection, fail on incompatible
change, explicitly allow additive fields, or quarantine unsupported records. Show new/missing
fields and types. Distinguish raw receipt success from downstream typed projection success.
Run metrics: discovered/read/written/duplicate/deleted/rejected counts, bytes, pages, elapsed
and source lag where meaningful. Redact credentials, signed URLs and opaque cursor tokens.

## Validation and runtime constraints

Tests before any completion claim:
1. Full initial load; identical replay; updates; source-supported deletes.
2. Equal watermarks, late records, source reordering and overlapping reads.
3. Every advertised pagination/auth strategy; empty/nonterminal pages and repeated cursors.
4. Crash before/after destination write and before/after checkpoint; stale lease rejection.
5. 429 Retry-After, timeouts, token expiry, revoked access, exhausted retries.
6. Schema drift, missing keys, malformed payloads and rejection recovery.
7. File rename/move/delete, partial download, version changes during download.
8. Snapshot/delta resync completeness; no deletions from partial/filtered/unauthorized reads.
9. Source-filter/destination changes invalidate incompatible checkpoints.
10. Independent concurrent datasets, same-dataset fencing, bounded memory/request counts.
11. No secrets in widgets, persisted configs, normal logs or exceptions; approved link handling.
12. Actual Unity Catalog permissions, supported drivers and outbound connectivity in workspace.

Free Edition currently has trusted-domain outbound restrictions and no private network
configuration; successful GPT inference does not prove Graph/database/API access. Its managed
CDC database connectors are unavailable and it is for non-commercial use. Use it for allowed
synthetic demonstrations; validate commercial deployment on an appropriate workspace.
Serverless JDBC must follow UC connection requirements. Do not silently switch to a classic
cluster or request arbitrary driver installation. Credentials/resources for live connector
acceptance have not been supplied; fake-source tests cannot establish live compatibility.

## Implementation sequence (not completed)

M0: typed config/capability schemas, widget UI, coordinator state model and fake-source
end-to-end failure/replay tests. M1: configurable HTTP engine and UC raw sink. M2: SharePoint
libraries/lists using shared HTTP, file manifests and delta recovery. M3: UC JDBC adapter,
watermark/snapshot logic and database-specific tests. M4: attachments/version extensions,
parent-child/async APIs and additional auth strategies as individually tested capabilities.
M5: live acceptance, operational monitoring and scheduling after manual runs are verified.
Every milestone must ship executable behavior and tests, not placeholder connector classes.

## Official research sources

Reviewed 2026-11-29. Current documentation, not proof of user-workspace availability.
- Airbyte connector manifests: https://docs.airbyte.com/platform/connector-development/connector-builder-ui/overview
- Airbyte pagination: https://docs.airbyte.com/platform/connector-development/connector-builder-ui/pagination
- dlt REST configuration: https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api/basic
- Graph drive delta: https://learn.microsoft.com/en-us/graph/api/driveitem-delta?view=graph-rest-1.0
- Graph list delta: https://learn.microsoft.com/en-us/graph/api/listitem-delta?view=graph-rest-1.0
- Graph throttling: https://learn.microsoft.com/en-us/graph/throttling
- Databricks JDBC UC connections: https://docs.databricks.com/aws/en/connect/jdbc-connection
- Databricks Spark sources: https://docs.databricks.com/aws/en/connect/spark-data-sources
- Databricks widgets: https://docs.databricks.com/aws/en/notebooks/widgets
- Databricks Free Edition limits: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
