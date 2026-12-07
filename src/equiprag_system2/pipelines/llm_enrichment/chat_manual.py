"""POC actual-chat M4 orchestration: isolated Delta ledger, no inference in Spark UDFs."""

import json
import os
import time
from pathlib import Path
from typing import Literal

import yaml
from pydantic import Field, field_validator, model_validator

from equiprag_system2.common.config_loader import Strict, merge, quote_identifier
from equiprag_system2.common.delta import DeltaStore
from equiprag_system2.common.state import digest
from equiprag_system2.pipelines.interaction_processing.chat_context import build_chat_interactions
from equiprag_system2.pipelines.llm_enrichment.chat_cleanup import revalidate_payload
from equiprag_system2.pipelines.llm_enrichment.chat_context import (
    Candidate,
    MockChatProvider,
    work_claim,
)
from equiprag_system2.pipelines.llm_enrichment.chat_labels import load_aliases
from equiprag_system2.pipelines.llm_enrichment.delta_ledger import DeltaLedger
from equiprag_system2.pipelines.llm_enrichment.providers import (
    DatabricksProvider,
    validate_databricks_endpoint,
)


class ChatEnrichmentSettings(Strict):
    catalog: str
    silver_schema: str = "equiprag_silver"
    enrichment_schema: str = "equiprag_enrichment"
    allow_writes: bool = False
    allow_live_content: bool = False
    provider: Literal["mock", "databricks"] = "mock"
    endpoint: str = "https://unconfigured.invalid"
    model: str = "mock"
    model_revision: str = "mock-v1"
    context_turns: int = Field(default=3, ge=0, le=20)
    max_context_chars: int = Field(default=24000, ge=100, le=100000)
    max_calls: int = Field(default=3, ge=1, le=100)
    max_attempts: int = Field(default=3, ge=1, le=5)
    max_records: int = Field(default=10000, ge=1, le=100000)
    max_snapshot_bytes: int = Field(default=64000000, ge=1, le=128000000)
    requests_per_second: float = Field(default=1, gt=0, le=5)
    max_output_tokens: int = Field(default=3000, ge=256, le=8000)

    @field_validator("catalog", "silver_schema", "enrichment_schema")
    @classmethod
    def identifier(cls, value):
        quote_identifier(value)
        return value

    @model_validator(mode="after")
    def live_configuration(self):
        if self.provider == "databricks":
            self.endpoint = validate_databricks_endpoint(self.endpoint)
            if (
                not self.model.strip()
                or self.model == "mock"
                or not self.model_revision.strip()
                or self.model_revision == "mock-v1"
            ):
                raise ValueError("CONFIGURE_LIVE_MODEL_REVISION")
        return self


def load_settings(root: Path, environment: str, overrides: dict) -> ChatEnrichmentSettings:
    if environment not in ("dev", "stg", "prod"):
        raise ValueError("INVALID_ENVIRONMENT")
    values: dict = {}
    for path in (root / "config/defaults.yaml", root / f"config/environments/{environment}.yaml"):
        values = merge(values, (yaml.safe_load(path.read_text()) or {}).get("chat_enrichment", {}))
    contract = yaml.safe_load((root / "pipelines/llm_enrichment/chat_context.yaml").read_text())
    return ChatEnrichmentSettings.model_validate(
        merge(merge(values, contract["defaults"]), overrides)
    )


class ChatStore(DeltaStore):
    def __init__(self, spark, cfg):
        self.spark, self.cfg, self.limit = spark, cfg, cfg.max_records

    def name(self, table):
        if table not in ("requests", "episodes"):
            raise ValueError("UNREGISTERED_CHAT_STATE")
        return ".".join(
            quote_identifier(x)
            for x in (self.cfg.catalog, self.cfg.enrichment_schema, "chat_" + table)
        )

    def initialize(self):
        for table in ("requests", "episodes"):
            self.spark.sql(
                f"CREATE TABLE IF NOT EXISTS {self.name(table)} "
                "(key STRING NOT NULL,scope STRING,payload STRING NOT NULL,token STRING) USING DELTA"
            )


def source_snapshot(spark, cfg):
    name = ".".join(
        quote_identifier(x) for x in (cfg.catalog, cfg.silver_schema, "chat_snapshot_publication")
    )
    rows = (
        spark.sql(f"SELECT payload,snapshot_hash FROM {name} WHERE key='current'")
        .limit(2)
        .collect()
    )
    if len(rows) != 1:
        raise ValueError("EXPECTED_ONE_SILVER_SNAPSHOT")
    if len(rows[0].payload.encode()) > cfg.max_snapshot_bytes:
        raise ValueError("SILVER_SNAPSHOT_TOO_LARGE")
    payload = json.loads(rows[0].payload)
    if len(payload["messages"]) > cfg.max_records:
        raise ValueError("MESSAGE_LIMIT_EXCEEDED")
    return payload, rows[0].snapshot_hash


def provenance(root, cfg):
    prompt = (root / "prompts/chat_context_v5.md").read_text()
    return {
        "provider": cfg.provider,
        "endpoint": cfg.endpoint,
        "model": cfg.model,
        "model_revision": cfg.model_revision,
        "prompt_hash": digest(prompt),
        "schema_hash": digest(Candidate.model_json_schema()),
        "taxonomy_revision": "chat-intents-v1",
        "policy_revision": "chat-evidence-v5",
        "label_alias_hash": digest(load_aliases(root)),
        "context_turns": cfg.context_turns,
        "max_output_tokens": cfg.max_output_tokens,
        "max_context_chars": cfg.max_context_chars,
    }, prompt


def install_views(spark, store, cfg):
    prefix = ".".join(quote_identifier(x) for x in (cfg.catalog, cfg.enrichment_schema))
    source = ".".join(
        quote_identifier(x) for x in (cfg.catalog, cfg.silver_schema, "chat_snapshot_publication")
    )
    episode = store.name("episodes")
    schema = "interaction_id STRING,conversation_key STRING,turn_key STRING,turn_index BIGINT,created_at STRING,status STRING,eligible BOOLEAN,reasons ARRAY<STRING>,response_latency_ms DOUBLE,current_message_ids ARRAY<STRING>,context_message_ids ARRAY<STRING>,source_content_hash STRING,request_key STRING"
    spark.sql(
        f"CREATE OR REPLACE VIEW {prefix}.chat_interaction_observations AS SELECT item.* "
        f"FROM {episode} e JOIN {source} s ON s.key='current' "
        "AND get_json_object(e.payload,'$.silver_hash')=s.snapshot_hash "
        f"LATERAL VIEW explode(from_json(get_json_object(e.payload,'$.observations'),'array<struct<{schema}>>')) AS item WHERE e.key='current'"
    )
    spark.sql(
        f"CREATE OR REPLACE VIEW {prefix}.chat_interaction_message_bridge AS SELECT item.* "
        f"FROM {episode} e JOIN {source} s ON s.key='current' "
        "AND get_json_object(e.payload,'$.silver_hash')=s.snapshot_hash "
        "LATERAL VIEW explode(from_json(get_json_object(e.payload,'$.bridge'),"
        "'array<struct<interaction_id:string,message_key:string,ordinal:bigint>>')) AS item WHERE e.key='current'"
    )
    spark.sql(
        f"CREATE OR REPLACE VIEW {prefix}.chat_enrichment_status AS SELECT i.*,"
        "get_json_object(r.payload,'$.status') AS enrichment_status,"
        "cast(get_json_object(r.payload,'$.attempts') as int) AS attempts,"
        "get_json_object(r.payload,'$.validation') AS validation_reasons,"
        "CASE WHEN get_json_object(r.payload,'$.status')='VALIDATED' THEN "
        "coalesce(get_json_object(r.payload,'$.cleaned_candidate'), "
        "get_json_object(r.payload,'$.candidate')) END AS validated_candidate_json, "
        "CASE WHEN get_json_object(r.payload,'$.status')='VALIDATED' THEN "
        "get_json_object(r.payload,'$.normalized_labels') END AS normalized_labels_json "
        f"FROM {prefix}.chat_interaction_observations i LEFT JOIN {store.name('requests')} r ON i.request_key=r.key"
    )


def execute(
    spark, root: Path, cfg: ChatEnrichmentSettings, stage: str, *, dbutils=None, provider=None
):
    if not cfg.allow_writes:
        raise ValueError("WRITES_DISABLED")
    if stage not in ("interactions", "enrich", "revalidate"):
        raise ValueError("UNKNOWN_STAGE")
    silver, silver_hash = source_snapshot(spark, cfg)
    prov, prompt = provenance(root, cfg)
    store = ChatStore(spark, cfg)
    store.initialize()
    ledger = DeltaLedger(store)
    if stage == "interactions":
        result = build_chat_interactions(silver, cfg.context_turns, cfg.max_context_chars)
        desired = {
            i["interaction_id"]: digest([i["interaction_id"], i["source_content_hash"], prov])
            for i in result["interactions"]
        }
        for row in result["observations"]:
            row["request_key"] = desired.get(row["interaction_id"])
        ledger.reconcile("chat-current", result["interactions"], prov)
        store.put(
            "episodes",
            "current",
            {**result, "silver_hash": silver_hash, "provenance": prov},
            "chat-current",
        )
        install_views(spark, store, cfg)
        return {"stage": stage, "status": "SUCCEEDED", **result["metrics"]}
    episode = store.get("episodes", "current")
    if not episode or episode["silver_hash"] != silver_hash or episode["provenance"] != prov:
        raise ValueError("REBUILD_INTERACTIONS_FOR_CURRENT_SOURCE_AND_CONFIG")
    if stage == "revalidate":
        keys = {r["request_key"] for r in episode["observations"] if r.get("request_key")}
        revalidation_counts = {
            "examined": 0,
            "updated": 0,
            "recovered": 0,
            "still_invalid": 0,
            "unchanged": 0,
            "conflicts": 0,
        }
        for row in store.rows("requests", scopes=["chat-current"]):
            if row["key"] not in keys:
                continue
            revalidation_counts["examined"] += 1
            value = row["payload"]
            if value["provenance"] != prov:
                raise ValueError("REVALIDATION_PROVENANCE_MISMATCH")
            updated = revalidate_payload(value, load_aliases(root))
            if updated is None:
                revalidation_counts["unchanged"] += 1
                continue
            if not store.compare_swap("requests", row["key"], row["token"], updated):
                revalidation_counts["conflicts"] += 1
                continue
            revalidation_counts["updated"] += 1
            if updated["status"] == "VALIDATED" and value["status"] != "VALIDATED":
                revalidation_counts["recovered"] += 1
            elif updated["status"] != "VALIDATED":
                revalidation_counts["still_invalid"] += 1
        install_views(spark, store, cfg)
        return {
            "stage": stage,
            "status": "SUCCEEDED" if not revalidation_counts["conflicts"] else "CONFLICT",
            "calls": 0,
            **revalidation_counts,
        }
    if cfg.provider != "mock" and not cfg.allow_live_content:
        raise ValueError("LIVE_CONTENT_NOT_ENABLED")
    if provider is None:
        if cfg.provider == "mock":
            provider = MockChatProvider()
        else:
            token = os.environ.get("DATABRICKS_TOKEN")
            if not token and dbutils is not None:
                try:
                    token = (
                        dbutils.notebook.entry_point.getDbutils()
                        .notebook()
                        .getContext()
                        .apiToken()
                        .get()
                    )
                except Exception:
                    raise ValueError("RUNTIME_AUTH_UNAVAILABLE") from None
            provider = DatabricksProvider(
                endpoint=cfg.endpoint,
                deployment=cfg.model,
                schema=Candidate.model_json_schema(),
                prompt=prompt,
                taxonomy={},
                max_output_tokens=cfg.max_output_tokens,
                api_key=token,
            )
    counts: dict[str, int] = {}
    calls = 0
    rows = sorted(
        store.rows("requests", scopes=["chat-current"]),
        key=lambda r: (
            r["payload"]["input"]["conversation_key"],
            r["payload"]["input"]["turn_index"],
        ),
    )
    for row in rows:
        if calls >= cfg.max_calls:
            break
        claim = ledger.claim(row, cfg.max_attempts, 180)
        if not claim:
            continue
        status = work_claim(
            ledger,
            claim,
            provider,
            max_attempts=cfg.max_attempts,
            cloud=True,
            aliases=load_aliases(root),
        )
        counts[status] = counts.get(status, 0) + 1
        calls += 1
        if calls < cfg.max_calls:
            time.sleep(1 / cfg.requests_per_second)
    install_views(spark, store, cfg)
    return {
        "stage": stage,
        "status": "SUCCEEDED",
        "calls": calls,
        "outcomes": counts,
        "note": "Inspect coverage; task success does not mean every request validated",
    }
