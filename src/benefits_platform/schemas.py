from pyspark.sql import types as T


INCOME_EVENTS_SCHEMA = T.StructType([
    T.StructField("income_event_id", T.StringType(), False),
    T.StructField("household_id", T.StringType(), False),
    T.StructField("citizen_id", T.StringType(), False),
    T.StructField("income_type", T.StringType(), False),
    T.StructField("gross_amount", T.DoubleType(), False),
    T.StructField("income_frequency", T.StringType(), False),
    T.StructField(
        "monthly_equivalent_amount",
        T.DoubleType(),
        False,
    ),
    T.StructField("income_start_date", T.DateType(), False),
    T.StructField("income_end_date", T.DateType(), True),
    T.StructField("verification_status", T.StringType(), False),
    T.StructField("source_updated_at", T.TimestampType(), False),
    T.StructField("arrival_timestamp", T.TimestampType(), False),
])


CITIZENS_SCHEMA = T.StructType([
    T.StructField(
        "citizen_id",
        T.StringType(),
        False,
    ),
    T.StructField(
        "date_of_birth",
        T.DateType(),
        False,
    ),
    T.StructField(
        "gender",
        T.StringType(),
        True,
    ),
    T.StructField(
        "citizen_status",
        T.StringType(),
        False,
    ),
    T.StructField(
        "disability_indicator",
        T.StringType(),
        True,
    ),
    T.StructField(
        "citizenship_status",
        T.StringType(),
        True,
    ),
    T.StructField(
        "source_updated_at",
        T.TimestampType(),
        False,
    ),
    T.StructField(
        "effective_from",
        T.DateType(),
        False,
    ),
    T.StructField(
        "arrival_timestamp",
        T.TimestampType(),
        False,
    ),
])

HOUSEHOLDS_SCHEMA = T.StructType([
    T.StructField("household_id", T.StringType(), False),
    T.StructField("primary_applicant_id", T.StringType(), False),
    T.StructField("county_code", T.StringType(), True),
    T.StructField("household_status", T.StringType(), False),
    T.StructField("effective_from", T.DateType(), False),
    T.StructField("effective_to", T.DateType(), True),
    T.StructField("source_updated_at", T.TimestampType(), False),
    T.StructField("arrival_timestamp", T.TimestampType(), False),
])

SCHEMAS = {
    "income_events": INCOME_EVENTS_SCHEMA,
    "citizens": CITIZENS_SCHEMA,
    "households": HOUSEHOLDS_SCHEMA
}