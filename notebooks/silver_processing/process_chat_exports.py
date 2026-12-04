# Databricks notebook source
# MAGIC %md
# MAGIC # Actual chat snapshots: Silver only
# MAGIC Install updated package, restart Python, run cells individually. Single writer.
# COMMAND ----------
from pathlib import Path
from equiprag_system2.pipelines.silver_processing.chat_manual import load_settings, run
for name, value in {"root": "", "environment": "dev", "catalog": "workspace",
                    "bronze_schema": "equiprag_bronze", "silver_schema": "equiprag_silver",
                    "allow_writes": "false", "max_receipts": "10000",
                    "max_input_bytes": "16000000"}.items():
    dbutils.widgets.text(name, value)
# COMMAND ----------
config = load_settings(Path(dbutils.widgets.get("root")), dbutils.widgets.get("environment"), {
    name: dbutils.widgets.get(name) for name in (
        "catalog", "bronze_schema", "silver_schema", "allow_writes", "max_receipts", "max_input_bytes")
})
print(config.model_dump())
# COMMAND ----------
run(spark, config)
