from pyspark.sql import functions as F
from pyspark.sql import DataFrame, SparkSession

from benefits_platform.config import ProjectConfig
from benefits_platform.schemas import SCHEMAS


def create_bronze_stream(
    spark: SparkSession,
    entity: str,
    config: ProjectConfig,
) -> DataFrame:
    if entity not in SCHEMAS:
        raise ValueError(
            f"No schema configured for entity: {entity}"
        )

    source_path = f"{config.landing_root}/{entity}"
    schema_path = f"{config.schema_root}/{entity}"

    source_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option(
            "cloudFiles.schemaLocation",
            schema_path,
        )
        .option(
            "rescuedDataColumn",
            "_rescued_data",
        )
        .schema(SCHEMAS[entity])
        .load(source_path)
    )

    return (
        source_df
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path"),
        )
        .withColumn(
            "_source_file_name",
            F.col("_metadata.file_name"),
        )
        .withColumn(
            "_source_file_size",
            F.col("_metadata.file_size"),
        )
        .withColumn(
            "_source_file_modified_at",
            F.col("_metadata.file_modification_time"),
        )
        .withColumn(
            "_ingested_at",
            F.current_timestamp(),
        )
        .withColumn(
            "_lateness_days",
            F.datediff(
                F.to_date("arrival_timestamp"),
                F.col("income_start_date"),
            ),
        )
    )


def write_bronze_stream(
    stream_df: DataFrame,
    target_table: str,
    checkpoint_path: str,
) -> None:
    query = (
        stream_df.writeStream
        .format("delta")
        .option(
            "checkpointLocation",
            checkpoint_path,
        )
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()