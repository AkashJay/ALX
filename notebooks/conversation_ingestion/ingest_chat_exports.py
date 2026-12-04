# Databricks notebook source
# MAGIC %md
# MAGIC # Actual chat exports: Bronze only
# MAGIC Install the package and restart Python first. Run cells individually.
# MAGIC landing_root ends in chat_exports; it contains text/ and voice/.
# MAGIC Keep paths, namespace and adapter version fixed for each checkpoint lifecycle.
# COMMAND ----------
from pathlib import Path
from equiprag_system2.pipelines.conversation_ingestion.chat_bronze import load_settings, ingest_cloud
for name, value in {"root": "", "environment": "dev", "catalog": "workspace",
                    "schema_name": "equiprag_bronze", "namespace": "equiprag",
                    "landing_root": "", "checkpoint_root": "", "allow_writes": "false"}.items():
    dbutils.widgets.text(name, value)
# COMMAND ----------
config = load_settings(Path(dbutils.widgets.get("root")), dbutils.widgets.get("environment"), {
    name: dbutils.widgets.get(name) for name in (
        "catalog", "schema_name", "namespace", "landing_root", "checkpoint_root", "allow_writes")
})
print(config.model_dump())
# COMMAND ----------
ingest_cloud(spark, config)
