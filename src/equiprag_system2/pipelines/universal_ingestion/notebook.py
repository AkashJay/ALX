"""Notebook UI helpers: widgets and orchestration only, no connector logic in cells."""

import json
from pathlib import Path

from pydantic import ValidationError

from equiprag_system2.pipelines.universal_ingestion.config import API, JDBC, SharePoint, load_config
from equiprag_system2.pipelines.universal_ingestion.connectors import (
    APIConnector,
    JDBCConnector,
    SharePointConnector,
)
from equiprag_system2.pipelines.universal_ingestion.engine import Engine
from equiprag_system2.pipelines.universal_ingestion.http import HTTP, IngestionError
from equiprag_system2.pipelines.universal_ingestion.storage import DeltaStore

COMMON = {
    "root": "",
    "environment": "dev",
    "dataset_id": "",
    "catalog": "",
    "raw_schema": "",
    "raw_table": "",
    "ops_schema": "",
    "volume": "",
    "allow_writes": "false",
    "limits_json": "{}",
}
FIELDS = {
    "api": {
        "api_url": "",
        "records_path": "",
        "key_fields_json": '["id"]',
        "auth_json": '{"mode":"none"}',
        "api_options_json": "{}",
    },
    "sharepoint": {
        "site_id": "",
        "resource_id": "",
        "resource": "library",
        "auth_json": '{"mode":"bearer","secret":{"scope":"","key":""}}',
        "sharepoint_options_json": "{}",
    },
    "jdbc": {
        "connection_name": "",
        "source_table": "",
        "dialect": "postgresql",
        "key_fields_json": '["id"]',
        "jdbc_options_json": "{}",
    },
}


def setup(dbutils):
    dbutils.widgets.dropdown("source_type", "api", ["api", "sharepoint", "jdbc"])
    for name, value in COMMON.items():
        dbutils.widgets.text(name, value)


def setup_source(dbutils):
    source = dbutils.widgets.get("source_type")
    if source not in FIELDS:
        raise ValueError("Unsupported source type")
    existing = dbutils.widgets.getAll()
    for name, value in FIELDS[source].items():
        if name not in existing:
            dbutils.widgets.text(name, value)
    return {
        "source_type": source,
        "fields": list(FIELDS[source]),
        "note": "Only selected source fields are read. Fill required fields before validation.",
    }


def read_settings(dbutils):
    get = dbutils.widgets.get
    kind = get("source_type")
    try:
        if kind == "api":
            source = {
                **json.loads(get("api_options_json")),
                "kind": kind,
                "url": get("api_url"),
                "records_path": get("records_path"),
                "key_fields": json.loads(get("key_fields_json")),
                "auth": json.loads(get("auth_json")),
            }
        elif kind == "sharepoint":
            source = {
                **json.loads(get("sharepoint_options_json")),
                "kind": kind,
                "site_id": get("site_id"),
                "resource_id": get("resource_id"),
                "resource": get("resource"),
                "auth": json.loads(get("auth_json")),
            }
        elif kind == "jdbc":
            source = {
                **json.loads(get("jdbc_options_json")),
                "kind": kind,
                "connection": get("connection_name"),
                "table": get("source_table"),
                "dialect": get("dialect"),
                "key_fields": json.loads(get("key_fields_json")),
            }
        else:
            raise ValueError("Unsupported source type")
        return load_config(
            Path(get("root")),
            get("environment"),
            {
                "dataset_id": get("dataset_id"),
                "allow_writes": get("allow_writes"),
                "limits": json.loads(get("limits_json")),
                "source": source,
                "destination": {
                    "catalog": get("catalog"),
                    "schema": get("raw_schema"),
                    "table": get("raw_table"),
                    "ops_schema": get("ops_schema"),
                    "volume": get("volume") or None,
                },
            },
        )
    except ValidationError as error:
        fields = [".".join(str(v) for v in e["loc"]) for e in error.errors(include_input=False)]
        raise ValueError("Invalid/missing configuration fields: " + ", ".join(fields)) from None
    except (json.JSONDecodeError, TypeError):
        raise ValueError("Invalid JSON widget value; check object/list types") from None


class Session:
    def __init__(self, spark, dbutils, config):
        self.spark, self.dbutils, self.config = spark, dbutils, config

    def _connector(self, preview=False):
        cfg = self.config
        if isinstance(cfg.source, JDBC):
            return JDBCConnector(cfg, self.spark)
        if preview and isinstance(cfg.source, SharePoint):
            cfg = cfg.model_copy(
                update={"source": cfg.source.model_copy(update={"download_files": False})}
            )

        def resolve(ref):
            return self.dbutils.secrets.get(scope=ref.scope, key=ref.key)

        http = HTTP(cfg.limits, cfg.source.auth, resolve)
        return (
            APIConnector(cfg, http)
            if isinstance(cfg.source, API)
            else SharePointConnector(cfg, http)
        )

    def describe(self):
        return {
            "dataset_id": self.config.dataset_id,
            "source_type": self.config.source.kind,
            "configuration_hash": self.config.fingerprint,
            "destination": self.config.destination.model_dump(by_alias=True),
            "writes_enabled": self.config.allow_writes,
            "guarantee": "Observed raw batches; no inferred hard deletes or full CDC history",
        }

    def preview(self):
        """Bounded metadata-only read; no sink creation or state advancement."""
        try:
            page = self._connector(preview=True).fetch({})
            return {
                "records_in_page": len(page.records),
                "more_pages": not page.done,
                "sample_fields": sorted(page.records[0]["payload"]) if page.records else [],
                "note": "No destination writes; record values omitted from summary",
            }
        except Exception as error:
            raise IngestionError(
                str(error) if isinstance(error, IngestionError) else "SOURCE_PREFLIGHT_FAILED"
            ) from None

    def test_connection(self):
        return self.preview()

    def run(self):
        if not self.config.allow_writes:
            raise IngestionError("WRITES_DISABLED")
        try:
            store = DeltaStore(self.spark, self.config)
            store.initialize()
            return Engine(self.config, self._connector(), store).run()
        except Exception as error:
            raise IngestionError(
                str(error) if isinstance(error, IngestionError) else "INGESTION_FAILED"
            ) from None

    def status(self):
        try:
            state, _ = DeltaStore(self.spark, self.config).get("state", self.config.dataset_id)
            return {
                "registered": state is not None,
                "committed_pages": state["sequence"] if state else 0,
                "configuration_matches": state["fingerprint"] == self.config.fingerprint
                if state
                else None,
            }
        except Exception:
            raise IngestionError("STATE_UNAVAILABLE") from None
