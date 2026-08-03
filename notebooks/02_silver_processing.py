# Databricks notebook source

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
    "citizens",
)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
entity = dbutils.widgets.get("entity")

from benefits_platform.config import ProjectConfig
from benefits_platform.data_quality import (
    split_valid_invalid,
)
from benefits_platform.merge import (
    latest_record_per_key,
    merge_scd1,
)

config = ProjectConfig(
    catalog=catalog,
    schema=schema,
)

BUSINESS_KEYS = {
    "citizens": "citizen_id",
    "households": "household_id",
    "household_members": "membership_id",
    "income_events": "income_event_id",
    "applications": "application_id",
    "program_rules": "rule_id",
}


bronze_table = config.table(
    f"bronze_{entity}"
)

silver_table = config.table(
    f"silver_{entity}"
)

quarantine_table = config.table(
    f"quarantine_{entity}"
)

business_key = BUSINESS_KEYS[entity]

bronze_df = spark.table(bronze_table)


valid_df, invalid_df = split_valid_invalid(
    entity=entity,
    source_df=bronze_df,
)

latest_df = latest_record_per_key(
    source_df=valid_df,
    business_key=business_key,
)

if not invalid_df.isEmpty():
    (
        invalid_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(quarantine_table)
    )


merge_scd1(
    spark=spark,
    source_df=latest_df,
    target_table=silver_table,
    business_key=business_key,
)