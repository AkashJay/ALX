# Databricks notebook source
# MAGIC %md
# MAGIC # Actual chat interactions and contextual enrichment
# MAGIC Run cells individually. Default mock and max_calls=3; live content opt-in required.
# COMMAND ----------
from pathlib import Path
from equiprag_system2.pipelines.llm_enrichment.chat_manual import load_settings, execute
for name, value in {"root": "", "environment": "dev", "catalog": "workspace",
    "silver_schema": "equiprag_silver", "enrichment_schema": "equiprag_enrichment",
    "allow_writes": "false", "allow_live_content": "false", "provider": "mock",
    "endpoint": "https://unconfigured.invalid", "model": "mock", "model_revision": "mock-v1",
    "max_calls": "3", "context_turns": "3", "max_context_chars": "24000"}.items():
    dbutils.widgets.text(name, value)
# COMMAND ----------
root = Path(dbutils.widgets.get("root"))
config = load_settings(root, dbutils.widgets.get("environment"), {
    name: dbutils.widgets.get(name) for name in ("catalog", "silver_schema", "enrichment_schema",
    "allow_writes", "allow_live_content", "provider", "endpoint", "model", "model_revision",
    "max_calls", "context_turns", "max_context_chars")
})
print(config.model_dump())
# COMMAND ----------
execute(spark, root, config, "interactions")
# COMMAND ----------
execute(spark, root, config, "enrich", dbutils=dbutils)

# COMMAND ----------
# MAGIC %md
# MAGIC Optional: revalidate stored candidates without LLM calls. For a cleanup-only
# MAGIC upgrade, run configuration then this cell directly; no interactions/enrich rerun.
# COMMAND ----------
execute(spark, root, config, "revalidate")
