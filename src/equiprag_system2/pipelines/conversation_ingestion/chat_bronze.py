"""Independent immutable chat-export Bronze receipts, local and serverless adapters."""

import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import yaml
from pydantic import field_validator, model_validator

from equiprag_system2.common.config_loader import Strict, merge, quote_identifier
from equiprag_system2.common.state import digest, dumps
from equiprag_system2.manual import validate_storage_path
from equiprag_system2.pipelines.conversation_ingestion.chat_adapter import (
    ADAPTER_VERSION,
    adapt,
    adapt_json,
)


class ChatBronzeSettings(Strict):
    catalog: str
    schema_name: str = "equiprag_bronze"
    landing_root: str
    checkpoint_root: str
    namespace: str = "equiprag"
    allow_writes: bool = False

    @field_validator("catalog", "schema_name", "namespace")
    @classmethod
    def identifier(cls, value):
        quote_identifier(value)
        return value

    @field_validator("landing_root", "checkpoint_root")
    @classmethod
    def path(cls, value):
        return validate_storage_path(value)

    @model_validator(mode="after")
    def disjoint(self):
        a, b = self.landing_root, self.checkpoint_root
        if a == b or a.startswith(b + "/") or b.startswith(a + "/"):
            raise ValueError("CHECKPOINT_OVERLAPS_LANDING")
        return self


def load_settings(root: Path, environment: str, overrides: dict) -> ChatBronzeSettings:
    if environment not in ("dev", "stg", "prod"):
        raise ValueError("INVALID_ENVIRONMENT")
    values: dict = {}
    for path in (root / "config/defaults.yaml", root / f"config/environments/{environment}.yaml"):
        document = yaml.safe_load(path.read_text()) or {}
        values = merge(values, document.get("chat_exports", {}))
    document = yaml.safe_load(
        (root / "pipelines/conversation_ingestion/chat_exports.yaml").read_text()
    )
    values = merge(values, document["defaults"])
    return ChatBronzeSettings.model_validate(merge(values, overrides))


def ingest_local(db_path: Path, landing: Path, namespace: str = "equiprag") -> dict:
    """Atomic file receipts; replay same file is a no-op; different files retain observations."""
    counts = {"received": 0, "accepted": 0, "quarantined": 0}
    with sqlite3.connect(db_path) as db:
        db.execute("CREATE TABLE IF NOT EXISTS chat_files (uri TEXT PRIMARY KEY, hash TEXT)")
        db.execute(
            "CREATE TABLE IF NOT EXISTS chat_receipts (receipt_id TEXT PRIMARY KEY, "
            "stream TEXT, filename TEXT, line_no INTEGER, ingested_at TEXT, raw TEXT, "
            "adapted TEXT, reason TEXT)"
        )
        for stream in ("text", "voice"):
            for path in sorted((landing / stream).rglob("*.jsonl")):
                data = path.read_bytes()
                uri, checksum = (
                    str(path.resolve()),
                    digest([ADAPTER_VERSION, namespace, stream, data.hex()]),
                )
                previous = db.execute("SELECT hash FROM chat_files WHERE uri=?", (uri,)).fetchone()
                if previous:
                    if previous[0] != checksum:
                        raise ValueError("IMMUTABLE_FILE_OR_CONFIGURATION_CHANGED")
                    continue
                with db:
                    for number, line in enumerate(data.splitlines(), 1):
                        raw = line.decode("utf-8", errors="replace")
                        parsed = adapt(raw, stream, namespace)
                        if raw.encode("utf-8") != line:
                            parsed = {
                                "message": None,
                                "reason": "INVALID_UTF8",
                                "warnings": [],
                                "raw_bytes_hex": line.hex(),
                            }
                        db.execute(
                            "INSERT INTO chat_receipts VALUES (?,?,?,?,?,?,?,?)",
                            (
                                digest([stream, uri, number]),
                                stream,
                                uri,
                                number,
                                datetime.now(UTC).isoformat(),
                                raw,
                                dumps(parsed),
                                parsed["reason"],
                            ),
                        )
                        counts["received"] += 1
                        counts["quarantined" if parsed["reason"] else "accepted"] += 1
                    db.execute("INSERT INTO chat_files VALUES (?,?)", (uri, checksum))
    return counts


def read_stream(spark, cfg: ChatBronzeSettings, stream: str):
    from pyspark.sql import functions as F

    if stream not in ("text", "voice"):
        raise ValueError("INVALID_STREAM")
    parse = F.udf(adapt_json, "string")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("cloudFiles.allowOverwrites", "false")
        .option("pathGlobFilter", "*.jsonl")
        .schema("value STRING")
        .load(cfg.landing_root + "/" + stream)
        .select(
            F.lit(stream).alias("export_stream"),
            F.col("value").alias("raw"),
            F.col("_metadata.file_path").alias("source_filename"),
            F.col("_metadata.file_modification_time").alias("file_modified_at"),
            F.current_timestamp().alias("ingested_at"),
        )
        .withColumn("adapted_json", parse("raw", F.lit(stream), F.lit(cfg.namespace)))
        .withColumn("quarantine_reason", F.get_json_object("adapted_json", "$.reason"))
    )


def ingest_cloud(spark, cfg: ChatBronzeSettings) -> dict:
    if not cfg.allow_writes:
        raise ValueError("WRITES_DISABLED")
    prefix = ".".join(quote_identifier(v) for v in (cfg.catalog, cfg.schema_name))
    targets = []
    for stream in ("text", "voice"):
        table = prefix + "." + quote_identifier("chat_" + stream + "_raw")
        query = (
            read_stream(spark, cfg, stream)
            .writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", cfg.checkpoint_root + "/chat_" + stream)
            .trigger(availableNow=True)
            .toTable(table)
        )
        query.awaitTermination()
        if query.exception() is not None:
            raise RuntimeError("CHAT_BRONZE_STREAM_FAILED")
        targets.append(table)
    quarantine = prefix + "." + quote_identifier("chat_exports_quarantine")
    spark.sql(
        f"CREATE OR REPLACE VIEW {quarantine} AS "
        + " UNION ALL ".join(
            f"SELECT * FROM {table} WHERE quarantine_reason IS NOT NULL" for table in targets
        )
    )
    return {"stage": "chat_bronze", "status": "SUCCEEDED", "tables": targets}
