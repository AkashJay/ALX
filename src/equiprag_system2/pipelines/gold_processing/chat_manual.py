"""Atomic bounded Gold publication and typed views; serialized POC writer only."""

import json
from pathlib import Path

import yaml
from pydantic import Field, field_validator

from equiprag_system2.common.config_loader import Strict, merge, quote_identifier
from equiprag_system2.common.state import digest, dumps
from equiprag_system2.pipelines.gold_processing.chat_analytics import REVISION, build
from equiprag_system2.pipelines.gold_processing.chat_metrics import metrics
from equiprag_system2.pipelines.llm_enrichment.chat_labels import load_aliases


class ChatGoldSettings(Strict):
    catalog: str
    silver_schema: str = "equiprag_silver"
    enrichment_schema: str = "equiprag_enrichment"
    gold_schema: str = "equiprag_gold"
    allow_writes: bool = False
    max_records: int = Field(default=10000, ge=1, le=100000)
    max_snapshot_bytes: int = Field(default=64000000, ge=1, le=128000000)

    @field_validator("catalog", "silver_schema", "enrichment_schema", "gold_schema")
    @classmethod
    def identifier(cls, value):
        quote_identifier(value)
        return value


def name(cfg, schema, table):
    return ".".join(quote_identifier(v) for v in (cfg.catalog, schema, table))


def contract(root):
    value = yaml.safe_load((root / "pipelines/gold_processing/chat_analytics.yaml").read_text())
    allowed = {"string", "bigint", "double", "boolean", "array<string>"}
    for table, fields in value["tables"].items():
        quote_identifier(table)
        for field, datatype in fields.items():
            quote_identifier(field)
            if datatype not in allowed:
                raise ValueError("INVALID_GOLD_FIELD_TYPE")
    return value


def load_settings(root: Path, environment: str, overrides: dict) -> ChatGoldSettings:
    if environment not in ("dev", "stg", "prod"):
        raise ValueError("INVALID_ENVIRONMENT")
    values: dict = {}
    for p in (root / "config/defaults.yaml", root / f"config/environments/{environment}.yaml"):
        values = merge(values, (yaml.safe_load(p.read_text()) or {}).get("chat_gold", {}))
    return ChatGoldSettings.model_validate(
        merge(merge(values, contract(root)["defaults"]), overrides)
    )


def read_inputs(spark, cfg):
    s = name(cfg, cfg.silver_schema, "chat_snapshot_publication")
    e = name(cfg, cfg.enrichment_schema, "chat_episodes")
    r = name(cfg, cfg.enrichment_schema, "chat_requests")

    def one(table):
        rows = spark.sql(f"SELECT payload FROM {table} WHERE key='current'").limit(2).collect()
        if len(rows) != 1:
            raise ValueError("EXPECTED_ONE_CURRENT_SNAPSHOT")
        if len(rows[0].payload.encode()) > cfg.max_snapshot_bytes:
            raise ValueError("GOLD_INPUT_BYTE_LIMIT")
        return json.loads(rows[0].payload)

    silver, episode = one(s), one(e)
    if digest(silver) != episode["silver_hash"]:
        raise ValueError("GOLD_STALE_INTERACTIONS_REBUILD_FIRST")
    if len(silver["messages"]) > cfg.max_records or len(episode["observations"]) > cfg.max_records:
        raise ValueError("GOLD_INPUT_ROW_LIMIT")
    # Join only current episode keys on the server; old audit generations stay out of the scan.
    query = (
        f"SELECT r.key,r.payload FROM {r} r JOIN (SELECT item.request_key FROM {e} e "
        "LATERAL VIEW explode(from_json(get_json_object(e.payload,'$.observations'),"
        "'array<struct<request_key:string>>')) AS item WHERE e.key='current') k ON r.key=k.request_key"
    )
    rows: list[dict] = []
    size = len(dumps(silver).encode()) + len(dumps(episode).encode())
    for row in spark.sql(query).limit(cfg.max_records + 1).toLocalIterator():
        size += len(row.payload.encode())
        if len(rows) >= cfg.max_records or size > cfg.max_snapshot_bytes:
            raise ValueError("GOLD_REQUEST_LIMIT")
        value = json.loads(row.payload)
        if row.key != value["key"]:
            raise ValueError("GOLD_REQUEST_KEY_MISMATCH")
        rows.append(value)
    return silver, episode, sorted(rows, key=lambda r: r["key"])


def install_views(spark, cfg, schemas):
    target = name(cfg, cfg.gold_schema, "chat_gold_publication")
    silver = name(cfg, cfg.silver_schema, "chat_snapshot_publication")
    episodes = name(cfg, cfg.enrichment_schema, "chat_episodes")
    # Fail closed on changed Silver or rebuilt interactions. Enrichment-only progress is as-of publication.
    joins = (
        f"FROM {target} g JOIN {silver} s ON s.key='current' AND s.snapshot_hash=g.silver_hash "
        f"JOIN {episodes} e ON e.key='current' AND sha2(e.payload,256)=g.episode_hash "
    )
    for table, fields in schemas.items():
        ddl = ",".join(f"{field}:{datatype}" for field, datatype in fields.items())
        view = name(cfg, cfg.gold_schema, "chat_" + table)
        spark.sql(
            f"CREATE OR REPLACE VIEW {view} AS SELECT item.* "
            + joins
            + "LATERAL VIEW explode(from_json(get_json_object(g.payload,'$."
            + table
            + "'),'array<struct<"
            + ddl
            + ">>')) AS item WHERE g.key='current'"
        )
    # A dashboard can inspect freshness even when typed serving views are hidden.
    spark.sql(
        f"CREATE OR REPLACE VIEW {name(cfg, cfg.gold_schema, 'chat_publication_status')} AS "
        "SELECT g.snapshot_hash,g.published_at,g.silver_hash,g.enrichment_hash,"
        "(s.snapshot_hash=g.silver_hash AND sha2(e.payload,256)=g.episode_hash) AS source_current "
        f"FROM {target} g LEFT JOIN {silver} s ON s.key='current' "
        f"LEFT JOIN {episodes} e ON e.key='current' WHERE g.key='current'"
    )


def run(spark, root: Path, cfg: ChatGoldSettings):
    if not cfg.allow_writes:
        raise ValueError("WRITES_DISABLED")
    silver, episode, requests = read_inputs(spark, cfg)
    aliases = load_aliases(root)
    if episode["provenance"]["label_alias_hash"] != digest(aliases):
        raise ValueError("GOLD_ALIAS_REVISION_MISMATCH")
    result = build(silver, episode, requests, aliases)
    result.update(metrics(result, silver["metrics"]))
    schemas = contract(root)["tables"]
    if set(result) - set(schemas):
        raise ValueError("UNREGISTERED_GOLD_OBJECT")
    for table, fields in schemas.items():
        result.setdefault(table, [])
        for row in result[table]:
            if set(row) != set(fields):
                raise ValueError("GOLD_ROW_CONTRACT_MISMATCH:" + table)
    document = dumps(result)
    if len(document.encode()) > cfg.max_snapshot_bytes:
        raise ValueError("GOLD_PUBLICATION_BYTE_LIMIT")
    before = digest([silver, episode, requests])
    if digest(list(read_inputs(spark, cfg))) != before:
        raise ValueError("GOLD_SOURCE_CHANGED_RETRY")
    # Episode hash must match sha2 over the serialized stored payload (DeltaStore uses dumps).
    import hashlib

    episode_hash = hashlib.sha256(dumps(episode).encode()).hexdigest()
    lineage = {
        "revision": REVISION,
        "contract_hash": digest(schemas),
        "silver_hash": episode["silver_hash"],
        "episode_hash": episode_hash,
        "enrichment_hash": digest(requests),
    }
    snapshot_hash = digest([lineage, result])
    target = name(cfg, cfg.gold_schema, "chat_gold_publication")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {target} (key STRING,payload STRING,snapshot_hash STRING,"
        "silver_hash STRING,episode_hash STRING,enrichment_hash STRING,published_at TIMESTAMP) USING DELTA"
    )
    spark.sql(
        f"MERGE INTO {target} t USING (SELECT 'current' key,:payload payload,:hash snapshot_hash,"
        ":silver silver_hash,:episode episode_hash,:enrichment enrichment_hash,"
        "current_timestamp() published_at) s ON t.key=s.key "
        "WHEN MATCHED AND t.snapshot_hash<>s.snapshot_hash THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *",
        args={
            "payload": document,
            "hash": snapshot_hash,
            "silver": lineage["silver_hash"],
            "episode": episode_hash,
            "enrichment": lineage["enrichment_hash"],
        },
    )
    install_views(spark, cfg, schemas)
    return {
        "stage": "chat_gold",
        "status": "SUCCEEDED",
        "snapshot_hash": snapshot_hash,
        "counts": {k: len(v) for k, v in result.items() if k.startswith("fact_")},
        "enrichment_coverage": next(
            r["enrichment_coverage"] for r in result["kpi_overview"] if r["scope"] == "ALL"
        ),
    }
