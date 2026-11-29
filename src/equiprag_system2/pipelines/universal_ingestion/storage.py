"""Durable document stores. Raw batch visibility follows a recoverable commit marker."""

import json
import sqlite3
import uuid

from equiprag_system2.common.config_loader import quote_identifier
from equiprag_system2.common.state import dumps
from equiprag_system2.pipelines.universal_ingestion.http import IngestionError


class SQLiteStore:
    """Executable local adapter for crash/replay and connector tests."""

    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS documents (kind TEXT, key TEXT, payload TEXT, token TEXT, PRIMARY KEY(kind,key))"
        )
        self.db.commit()

    def get(self, kind, key):
        row = self.db.execute(
            "SELECT payload,token FROM documents WHERE kind=? AND key=?", (kind, key)
        ).fetchone()
        return (json.loads(row[0]), row[1]) if row else (None, None)

    def insert(self, kind, key, value):
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO documents VALUES (?,?,?,?)",
                (kind, key, dumps(value), str(uuid.uuid4())),
            )

    def cas(self, kind, key, token, value):
        with self.db:
            result = self.db.execute(
                "UPDATE documents SET payload=?,token=? WHERE kind=? AND key=? AND token=?",
                (dumps(value), str(uuid.uuid4()), kind, key, token),
            )
        if result.rowcount != 1:
            raise IngestionError("STATE_CONFLICT")

    def committed_records(self):
        result = []
        for row in self.db.execute("SELECT payload FROM documents WHERE kind='batches'"):
            batch = json.loads(row[0])
            if batch["committed"]:
                result.extend(batch["records"])
        return result

    def close(self):
        self.db.close()


class DeltaStore:
    """UC documents plus raw record view; initial registration must be serialized."""

    def __init__(self, spark, config):
        self.spark, self.config = spark, config
        dst = config.destination

        def name(schema, table):
            return ".".join(quote_identifier(v) for v in (dst.catalog, schema, table))

        self.names = {
            "state": name(dst.ops_schema, "ingestion_state"),
            "runs": name(dst.ops_schema, "ingestion_runs"),
            "batches": name(dst.schema_name, dst.table + "_batches"),
        }
        self.view = name(dst.schema_name, dst.table)

    def initialize(self):
        for name in self.names.values():
            self.spark.sql(
                f"CREATE TABLE IF NOT EXISTS {name} (key STRING, payload STRING, token STRING) USING DELTA"
            )
        self.spark.sql(
            f"CREATE OR REPLACE VIEW {self.view} AS SELECT key AS batch_id,"
            "get_json_object(payload,'$.dataset_id') AS dataset_id,"
            "get_json_object(payload,'$.run_id') AS run_id,"
            "get_json_object(payload,'$.cycle_id') AS cycle_id,"
            "cast(get_json_object(payload,'$.cycle_end') as boolean) AS cycle_end,"
            "get_json_object(payload,'$.source_type') AS source_type,"
            "cast(get_json_object(payload,'$.sequence') as bigint) AS batch_sequence,"
            "get_json_object(payload,'$.received_at') AS ingested_at,"
            "record.record_ordinal,record.record_key,record.operation,record.source_version,record.payload_json,"
            "record.payload_hash,record.file_path FROM "
            + self.names["batches"]
            + " LATERAL VIEW explode(from_json(get_json_object(payload,'$.view_records'),"
            "'array<struct<record_ordinal:bigint,record_key:string,operation:string,source_version:string,"
            "payload_json:string,payload_hash:string,file_path:string>>')) AS record "
            "WHERE get_json_object(payload,'$.committed')='true'"
        )

    def get(self, kind, key):
        rows = (
            self.spark.sql(
                f"SELECT payload,token FROM {self.names[kind]} WHERE key=:key", args={"key": key}
            )
            .limit(2)
            .collect()
        )
        if len(rows) > 1:
            raise IngestionError("DUPLICATE_CONTROL_KEY_SERIALIZE_REGISTRATION")
        return (json.loads(rows[0].payload), rows[0].token) if rows else (None, None)

    def insert(self, kind, key, value):
        frame = self.spark.createDataFrame(
            [(key, dumps(value), str(uuid.uuid4()))], "key string,payload string,token string"
        )
        view = "_ingestion_" + uuid.uuid4().hex
        frame.createOrReplaceTempView(view)
        try:
            self.spark.sql(
                f"MERGE INTO {self.names[kind]} t USING {view} s ON t.key=s.key WHEN NOT MATCHED THEN INSERT *"
            )
        finally:
            self.spark.catalog.dropTempView(view)

    def cas(self, kind, key, token, value):
        replacement = str(uuid.uuid4())
        self.spark.sql(
            f"UPDATE {self.names[kind]} SET payload=:payload,token=:replacement WHERE key=:key AND token=:token",
            args={"payload": dumps(value), "replacement": replacement, "key": key, "token": token},
        )
        _, observed = self.get(kind, key)
        if observed != replacement:
            raise IngestionError("STATE_CONFLICT")
