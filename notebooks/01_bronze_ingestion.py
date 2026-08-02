# Databricks notebook source
import os
import sys

repo_root = os.path.abspath("..")
src_path = os.path.join(repo_root, "src")

if src_path not in sys.path:
    sys.path.insert(0, src_path)

print(f"Current working directory: {os.getcwd()}")
print(f"Repository root: {repo_root}")
print(f"Source path added: {src_path}")

# COMMAND ----------

# Databricks notebook source

###bronze_ingestion_notebook
dbutils.widgets.text(
    "catalog",
    "benefits_dev",
)

dbutils.widgets.text(
    "schema",
    "eligibility",
)

dbutils.widgets.text(
    "entity",
    "income_events",
)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
entity = dbutils.widgets.get("entity")

from benefits_platform.config import ProjectConfig
from benefits_platform.ingestion import (
    create_bronze_stream,
    write_bronze_stream,
)

config = ProjectConfig(
    catalog=catalog,
    schema=schema,
)

stream_df = create_bronze_stream(
    spark=spark,
    entity=entity,
    config=config,
)

target_table = config.table(
    f"bronze_{entity}"
)

checkpoint_path = (
    f"{config.checkpoint_root}/"
    f"bronze/{entity}"
)

write_bronze_stream(
    stream_df=stream_df,
    target_table=target_table,
    checkpoint_path=checkpoint_path,
)

# COMMAND ----------


