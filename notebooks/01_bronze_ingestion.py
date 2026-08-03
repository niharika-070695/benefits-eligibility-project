# Databricks notebook source
####when DAB builds and installs your Python wheel, this temporary sys.path block can be removed.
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

import importlib

import benefits_platform.schemas
import benefits_platform.ingestion

importlib.reload(benefits_platform.schemas)
importlib.reload(benefits_platform.ingestion)

from benefits_platform.config import ProjectConfig
from benefits_platform.ingestion import (
    create_bronze_stream,
    write_bronze_stream,
)

# COMMAND ----------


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
    "program_rules",
)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
entity = dbutils.widgets.get("entity")




# COMMAND ----------

print(f"catalog = {catalog}")
print(f"schema  = {schema}")
print(f"entity  = {entity}")

# COMMAND ----------



from benefits_platform.config import ProjectConfig

config = ProjectConfig(
    catalog=catalog,
    schema=schema,
)

target_table = config.table(
    f"bronze_{entity}"
)

checkpoint_path = (
    f"{config.checkpoint_root}/"
    f"bronze/{entity}"
)



# COMMAND ----------


source_path = f"{config.landing_root}/{entity}"

print(source_path)

display(dbutils.fs.ls(source_path))

# COMMAND ----------

print(f"Target table: {target_table}")
print(f"Checkpoint:   {checkpoint_path}")

# COMMAND ----------

from benefits_platform.ingestion import (
    create_bronze_stream,
    write_bronze_stream,
)
stream_df = create_bronze_stream(
    spark=spark,
    entity=entity,
    config=config,
)
write_bronze_stream(
    stream_df=stream_df,
    target_table=target_table,
    checkpoint_path=checkpoint_path
)

# COMMAND ----------

program_rules_bronze_df = spark.table(
    "benefits_dev.eligibility.bronze_program_rules"
)

print(
    f"program_rules  row count: "
    f"{program_rules_bronze_df.count()}"
)

display(
    program_rules_bronze_df.orderBy("rule_id")
)
