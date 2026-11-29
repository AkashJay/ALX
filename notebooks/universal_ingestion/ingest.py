# Databricks notebook source
# MAGIC %md
# MAGIC # Universal source ingestion
# MAGIC Install the repository package and restart Python first. Run cells individually.
# MAGIC Select source_type, then run the source-parameter cell. Use secret references only.
# MAGIC See docs/UNIVERSAL_INGESTION_GUIDE.md for settings and supported capabilities.

# COMMAND ----------
from equiprag_system2.pipelines.universal_ingestion.notebook import Session, read_settings, setup, setup_source
setup(dbutils)

# COMMAND ----------
setup_source(dbutils)

# COMMAND ----------
config = read_settings(dbutils)
session = Session(spark, dbutils, config)
session.describe()

# COMMAND ----------
session.test_connection()

# COMMAND ----------
session.run()

# COMMAND ----------
session.status()
