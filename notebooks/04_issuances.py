# Databricks notebook source
dbutils.widgets.text("catalog", "benefits_dev")
dbutils.widgets.text("schema", "eligibility")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

from pyspark.sql import functions as F
from benefits_platform.eligibility import monthly_issuance_amount

eligibility = spark.table(f"{catalog}.{schema}.gold_running_eligibility")

issuances = (
    eligibility
    .filter("eligible_indicator = 'Y'")
    .withColumn("issuance_type", F.lit("MONTHLY"))
    .withColumn("issuance_date", F.current_date())
    .withColumn(
        "amount",
        monthly_issuance_amount(F.col("program_code"), F.col("household_size")),
    )
    .withColumn("issuance_status", F.lit("AUTHORIZED"))
    .withColumn(
        "issuance_id",
        F.sha2(F.concat_ws("|", "application_id", F.col("benefit_month").cast("string"), "issuance_type"), 256),
    )
    .select(
        "issuance_id", "application_id", "household_id", "program_code",
        "benefit_month", "issuance_date", "issuance_type", "amount",
        "issuance_status", "calculated_at",
    )
)

target = f"{catalog}.{schema}.gold_monthly_issuances"
issuances.createOrReplaceTempView("issuance_updates")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target}
USING DELTA
AS SELECT * FROM issuance_updates WHERE 1 = 0
""")
spark.sql(f"""
MERGE INTO {target} t
USING issuance_updates s
ON t.issuance_id = s.issuance_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

display(spark.table(target))
