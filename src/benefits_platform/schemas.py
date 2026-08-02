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

HOUSEHOLD_MEMBERS_SCHEMA = T.StructType([
    T.StructField("membership_id", T.StringType(), False),
    T.StructField("household_id", T.StringType(), False),
    T.StructField("citizen_id", T.StringType(), False),
    T.StructField("relationship_code", T.StringType(), False),
    T.StructField("dependent_indicator", T.BooleanType(), False),
    T.StructField("effective_from", T.DateType(), False),
    T.StructField("effective_to", T.DateType(), True),
    T.StructField("source_updated_at", T.TimestampType(), False),
    T.StructField("arrival_timestamp", T.TimestampType(), False)
])

APPLICATIONS_SCHEMA = T.StructType([
    T.StructField("application_id", T.StringType(), False),
    T.StructField("household_id", T.StringType(), False),
    T.StructField("program_code", T.StringType(), False),
    T.StructField("application_date", T.DateType(), False),
    T.StructField("requested_start_date", T.DateType(), True),
    T.StructField("application_status", T.StringType(), False),
    T.StructField("caseworker_id", T.StringType(), True),
    T.StructField("source_updated_at", T.TimestampType(), False),
    T.StructField("arrival_timestamp", T.TimestampType(), False)
])

PROGRAM_RULES_SCHEMA = T.StructType([
    T.StructField("rule_id", T.StringType(), False),
    T.StructField("program_code", T.StringType(), False),
    T.StructField("rule_version", T.IntegerType(), False),
    T.StructField("household_size_min", T.IntegerType(), False),
    T.StructField("household_size_max", T.IntegerType(), False),
    T.StructField("minimum_age", T.IntegerType(), True),
    T.StructField("maximum_age", T.IntegerType(), True),
    T.StructField("maximum_monthly_income", T.DoubleType(), False),
    T.StructField("dependent_required", T.BooleanType(), False),
    T.StructField("disability_required", T.BooleanType(), False),
    T.StructField("effective_from", T.DateType(), False),
    T.StructField("effective_to", T.DateType(), True),
    T.StructField("source_updated_at", T.TimestampType(), False),
    T.StructField("arrival_timestamp", T.TimestampType(), False)
])

SCHEMAS = {
    "income_events": INCOME_EVENTS_SCHEMA,
    "citizens": CITIZENS_SCHEMA,
    "households": HOUSEHOLDS_SCHEMA,
    "household_members" : HOUSEHOLD_MEMBERS_SCHEMA,
    "applications" : APPLICATIONS_SCHEMA,
    "program_rules" : PROGRAM_RULES_SCHEMA

}