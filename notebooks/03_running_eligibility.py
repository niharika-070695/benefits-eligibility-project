# Databricks notebook source
dbutils.widgets.text("catalog", "benefits_dev")
dbutils.widgets.text("schema", "eligibility")
dbutils.widgets.text("benefit_month", "2026-08-01")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
benefit_month = dbutils.widgets.get("benefit_month")

from benefits_platform.eligibility import calculate_household_snapshot

result = calculate_household_snapshot(
    spark.table(f"{catalog}.{schema}.silver_household_members"),
    spark.table(f"{catalog}.{schema}.silver_income_events"),
    spark.table(f"{catalog}.{schema}.silver_citizens"),
    spark.table(f"{catalog}.{schema}.silver_applications"),
    spark.table(f"{catalog}.{schema}.silver_program_rules"),
    benefit_month,
)

target = f"{catalog}.{schema}.gold_running_eligibility"
result.createOrReplaceTempView("eligibility_updates")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target}
USING DELTA
AS SELECT * FROM eligibility_updates WHERE 1 = 0
""")

spark.sql(f"""
MERGE INTO {target} t
USING eligibility_updates s
ON t.application_id = s.application_id
AND t.benefit_month = s.benefit_month
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

display(spark.table(target).orderBy("household_id", "program_code"))
