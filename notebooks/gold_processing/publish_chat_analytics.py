# Databricks notebook source
# MAGIC %md
# MAGIC # Actual-chat Gold and KPI publication
# MAGIC Run cells individually after installing the repository package and restarting Python.
# MAGIC No LLM calls. One serialized writer. See docs/CHAT_ANALYTICS_GOLD.md.
# COMMAND ----------
from pathlib import Path
from equiprag_system2.pipelines.gold_processing.chat_manual import load_settings, run

for field, default in {
    "root": "", "environment": "dev", "catalog": "workspace",
    "silver_schema": "equiprag_silver", "enrichment_schema": "equiprag_enrichment",
    "gold_schema": "equiprag_gold", "allow_writes": "false",
}.items():
    dbutils.widgets.text(field, default)
# COMMAND ----------
root = Path(dbutils.widgets.get("root"))
config = load_settings(root, dbutils.widgets.get("environment"), {
    field: dbutils.widgets.get(field) for field in (
        "catalog", "silver_schema", "enrichment_schema", "gold_schema", "allow_writes"
    )
})
print(config.model_dump())
# COMMAND ----------
run(spark, root, config)
