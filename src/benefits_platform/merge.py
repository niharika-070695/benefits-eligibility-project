from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from delta.tables import DeltaTable


def latest_record_per_key(
    source_df: DataFrame,
    business_key: str,
) -> DataFrame:
    window_spec = (
        Window
        .partitionBy(business_key)
        .orderBy(
            F.col("source_updated_at").desc_nulls_last(),
            F.col("arrival_timestamp").desc_nulls_last(),
            F.col("_ingested_at").desc(),
        )
    )

    return (
        source_df
        .withColumn(
            "_row_number",
            F.row_number().over(window_spec),
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )



def merge_scd1(
    spark,
    source_df: DataFrame,
    target_table: str,
    business_key: str,
) -> None:
    cleaned_columns = [
        column
        for column in source_df.columns
        if not column.startswith("_")
    ]

    assignments = {
        column: f"source.{column}"
        for column in cleaned_columns
    }

    if not spark.catalog.tableExists(target_table):
        (
            source_df
            .select(*cleaned_columns)
            .write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )
        return

    target = DeltaTable.forName(
        spark,
        target_table,
    )

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            (
                f"target.{business_key} "
                f"= source.{business_key}"
            ),
        )
        .whenMatchedUpdate(
            condition=(
                "source.source_updated_at "
                "> target.source_updated_at"
            ),
            set=assignments,
        )
        .whenNotMatchedInsert(
            values=assignments,
        )
        .execute()
    )