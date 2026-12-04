"""Bounded POC Silver publication; one atomic Delta snapshot, typed serving views."""

import json
from pathlib import Path

import yaml
from pydantic import Field, field_validator

from equiprag_system2.common.config_loader import Strict, merge, quote_identifier
from equiprag_system2.common.state import digest, dumps
from equiprag_system2.pipelines.silver_processing.chat_snapshots import canonicalize_chat


class ChatSilverSettings(Strict):
    catalog: str
    bronze_schema: str = "equiprag_bronze"
    silver_schema: str = "equiprag_silver"
    allow_writes: bool = False
    max_receipts: int = Field(default=10000, ge=1, le=100000)
    max_input_bytes: int = Field(default=16000000, ge=1, le=64000000)

    @field_validator("catalog", "bronze_schema", "silver_schema")
    @classmethod
    def identifier(cls, value):
        quote_identifier(value)
        return value


def load_settings(root: Path, environment: str, overrides: dict) -> ChatSilverSettings:
    if environment not in ("dev", "stg", "prod"):
        raise ValueError("INVALID_ENVIRONMENT")
    values: dict = {}
    for path in (root / "config/defaults.yaml", root / f"config/environments/{environment}.yaml"):
        values = merge(values, (yaml.safe_load(path.read_text()) or {}).get("chat_silver", {}))
    contract = yaml.safe_load(
        (root / "pipelines/silver_processing/chat_snapshots.yaml").read_text()
    )
    return ChatSilverSettings.model_validate(merge(merge(values, contract["defaults"]), overrides))


SCHEMAS = {
    "conversations": "conversation_key STRING,project_id STRING,session_id STRING,message_count BIGINT,user_message_count BIGINT,assistant_message_count BIGINT,observed_turn_count BIGINT,first_observed_at STRING,last_observed_at STRING,observed_duration_seconds DOUBLE,conflicted_message_count BIGINT,export_streams ARRAY<STRING>,input_modes ARRAY<STRING>",
    "messages": "message_key STRING,conversation_key STRING,turn_key STRING,project_id STRING,session_id STRING,message_id STRING,sequence_no BIGINT,turn_index BIGINT,role STRING,created_at STRING,content STRING,content_chars BIGINT,input_mode STRING,response_latency_ms BIGINT,first_speech_ms BIGINT,payload_hash STRING,export_streams ARRAY<STRING>,source_files ARRAY<STRING>,observation_count BIGINT,warnings ARRAY<STRING>,source_payload_json STRING",
    "references": "reference_key STRING,message_key STRING,reference_kind STRING,ordinal BIGINT,payload_json STRING",
    "tools": "tool_key STRING,message_key STRING,tool_name STRING",
    "images": "image_key STRING,message_key STRING,ordinal BIGINT,payload_json STRING",
    "procedures": "message_key STRING,payload_json STRING",
    "conflicts": "message_key STRING,conversation_key STRING,reason STRING,variant_count BIGINT,payload_hashes ARRAY<STRING>,source_files ARRAY<STRING>",
    "rejected": "message_key STRING,conversation_key STRING,reason STRING,source_filename STRING",
    "issues": "conversation_key STRING,reason STRING",
}


def publication(result: dict) -> dict:
    output = {"metrics": result["metrics"]}
    for name in SCHEMAS:
        output[name] = []
        for row in result[name]:
            item = dict(row)
            for nested in ("payload", "source_payload"):
                if nested in item:
                    item[nested + "_json"] = dumps(item.pop(nested))
            output[name].append(item)
    return output


def run(spark, cfg: ChatSilverSettings) -> dict:
    if not cfg.allow_writes:
        raise ValueError("WRITES_DISABLED")

    def name(schema, table):
        return ".".join(quote_identifier(x) for x in (cfg.catalog, schema, table))

    # Bounds checked during one materialization of the logical input; abort before publication if exceeded.
    frame = spark.sql(
        " UNION ALL ".join(
            f"SELECT source_filename,adapted_json FROM {name(cfg.bronze_schema, 'chat_' + s + '_raw')}"
            for s in ("text", "voice")
        )
    ).limit(cfg.max_receipts + 1)
    receipts: list[dict] = []
    size = 0
    for row in frame.toLocalIterator():
        size += len(row.adapted_json.encode("utf-8")) + len(row.source_filename.encode("utf-8"))
        if len(receipts) >= cfg.max_receipts or size > cfg.max_input_bytes:
            raise ValueError("CHAT_SILVER_POC_LIMIT_EXCEEDED")
        receipts.append(
            {"source_filename": row.source_filename, "adapted": json.loads(row.adapted_json)}
        )
    result = canonicalize_chat(receipts)
    payload = dumps(publication(result))
    if len(payload.encode("utf-8")) > cfg.max_input_bytes * 4:
        raise ValueError("CHAT_SILVER_PUBLICATION_TOO_LARGE")
    target = name(cfg.silver_schema, "chat_snapshot_publication")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {target} (key STRING,payload STRING,snapshot_hash STRING) USING DELTA"
    )
    spark.sql(
        f"MERGE INTO {target} t USING (SELECT 'current' key,:payload payload,:hash snapshot_hash) s "
        "ON t.key=s.key WHEN MATCHED AND t.snapshot_hash<>s.snapshot_hash THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *",
        args={"payload": payload, "hash": digest(publication(result))},
    )
    for table, schema in SCHEMAS.items():
        view = name(cfg.silver_schema, "chat_" + table)
        spark.sql(
            f"CREATE OR REPLACE VIEW {view} AS SELECT item.* FROM {target} "
            f"LATERAL VIEW explode(from_json(get_json_object(payload,'$.{table}'),"
            f"'array<struct<{schema}>>')) AS item WHERE key='current'"
        )
    return {"stage": "chat_silver", "status": "SUCCEEDED", **result["metrics"]}
