from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def split_valid_invalid(
    entity: str,
    source_df: DataFrame,
):
    if entity == "citizens":
        valid_condition = (
            F.col("citizen_id").isNotNull()
            & F.col("date_of_birth").isNotNull()
            & F.col("source_updated_at").isNotNull()
        )

    elif entity == "income_events":
        valid_condition = (
            F.col("income_event_id").isNotNull()
            & F.col("household_id").isNotNull()
            & F.col("citizen_id").isNotNull()
            & (
                F.col("monthly_equivalent_amount")
                >= F.lit(0)
            )
            & F.col("income_start_date").isNotNull()
        )
    elif entity == "households":
        valid_condition = (
            F.col("household_id").isNotNull()
            & F.col("primary_applicant_id").isNotNull()
            & F.col("effective_from").isNotNull()
            & F.col("source_updated_at").isNotNull()
        )
    else:
        valid_condition = F.lit(True)

    valid_df = source_df.filter(valid_condition)

    invalid_df = (
        source_df
        .filter(~valid_condition)
        .withColumn(
            "_quarantine_reason",
            F.lit(
                f"Invalid required fields for {entity}"
            ),
        )
        .withColumn(
            "_quarantined_at",
            F.current_timestamp(),
        )
    )

    return valid_df, invalid_df