"""Data-quality validation for Silver-layer processing."""

from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


VALID_GENDERS = ["M", "F"]

VALID_HOUSEHOLD_STATUSES = [
    "ACTIVE",
    "INACTIVE",
]

VALID_RELATIONSHIP_CODES = [
    "SELF",
    "HEAD",
    "SPOUSE",
    "CHILD",
    "PARENT",
    "SIBLING",
    "ADULT_CHILD",
    "OTHER",
]

VALID_INCOME_VERIFICATION_STATUSES = [
    "VERIFIED",
    "PENDING",
    "UNVERIFIED",
]

VALID_PROGRAM_CODES = [
    "SNAP",
    "MEDICAID",
    "MEDICARE",
    "TANF",
    "CASH",
    "EBT",
    "VTTC",
]

VALID_APPLICATION_STATUSES = [
    "SUBMITTED",
    "PENDING",
    "APPROVED",
    "DENIED",
    "WITHDRAWN",
    "CLOSED",
]


def _citizens_validation(source_df: DataFrame):
    """Return citizens validation condition and failure reason."""

    valid_condition = (
        F.col("citizen_id").isNotNull()
        & F.col("date_of_birth").isNotNull()
        & F.col("gender").isin(*VALID_GENDERS)
        & F.col("citizen_status").isNotNull()
        & F.col("effective_from").isNotNull()
        & F.col("source_updated_at").isNotNull()
        & F.col("arrival_timestamp").isNotNull()
    )

    failure_reason = (
        F.when(
            F.col("citizen_id").isNull(),
            F.lit("Missing citizen_id"),
        )
        .when(
            F.col("date_of_birth").isNull(),
            F.lit("Missing date_of_birth"),
        )
        .when(
            F.col("gender").isNull(),
            F.lit("Missing gender"),
        )
        .when(
            ~F.col("gender").isin(*VALID_GENDERS),
            F.lit("Invalid gender"),
        )
        .when(
            F.col("citizen_status").isNull(),
            F.lit("Missing citizen_status"),
        )
        .when(
            F.col("effective_from").isNull(),
            F.lit("Missing effective_from"),
        )
        .when(
            F.col("source_updated_at").isNull(),
            F.lit("Missing source_updated_at"),
        )
        .when(
            F.col("arrival_timestamp").isNull(),
            F.lit("Missing arrival_timestamp"),
        )
        .otherwise(F.lit("Citizen validation failed"))
    )

    return valid_condition, failure_reason


def _households_validation(source_df: DataFrame):
    """Return households validation condition and failure reason."""

    valid_condition = (
        F.col("household_id").isNotNull()
        & F.col("primary_applicant_id").isNotNull()
        & F.col("household_status").isin(
            *VALID_HOUSEHOLD_STATUSES
        )
        & F.col("effective_from").isNotNull()
        & (
            F.col("effective_to").isNull()
            | (
                F.col("effective_to")
                >= F.col("effective_from")
            )
        )
        & F.col("source_updated_at").isNotNull()
        & F.col("arrival_timestamp").isNotNull()
    )

    failure_reason = (
        F.when(
            F.col("household_id").isNull(),
            F.lit("Missing household_id"),
        )
        .when(
            F.col("primary_applicant_id").isNull(),
            F.lit("Missing primary_applicant_id"),
        )
        .when(
            F.col("household_status").isNull(),
            F.lit("Missing household_status"),
        )
        .when(
            ~F.col("household_status").isin(
                *VALID_HOUSEHOLD_STATUSES
            ),
            F.lit("Invalid household_status"),
        )
        .when(
            F.col("effective_from").isNull(),
            F.lit("Missing effective_from"),
        )
        .when(
            F.col("effective_to").isNotNull()
            & (
                F.col("effective_to")
                < F.col("effective_from")
            ),
            F.lit(
                "effective_to is earlier than effective_from"
            ),
        )
        .when(
            F.col("source_updated_at").isNull(),
            F.lit("Missing source_updated_at"),
        )
        .when(
            F.col("arrival_timestamp").isNull(),
            F.lit("Missing arrival_timestamp"),
        )
        .otherwise(F.lit("Household validation failed"))
    )

    return valid_condition, failure_reason


def _household_members_validation(
    source_df: DataFrame,
):
    """Return household-members validation condition and reason."""

    valid_condition = (
        F.col("membership_id").isNotNull()
        & F.col("household_id").isNotNull()
        & F.col("citizen_id").isNotNull()
        & F.col("relationship_code").isin(
            *VALID_RELATIONSHIP_CODES
        )
        & F.col("dependent_indicator").isNotNull()
        & F.col("effective_from").isNotNull()
        & (
            F.col("effective_to").isNull()
            | (
                F.col("effective_to")
                >= F.col("effective_from")
            )
        )
        & F.col("source_updated_at").isNotNull()
        & F.col("arrival_timestamp").isNotNull()
    )

    failure_reason = (
        F.when(
            F.col("membership_id").isNull(),
            F.lit("Missing membership_id"),
        )
        .when(
            F.col("household_id").isNull(),
            F.lit("Missing household_id"),
        )
        .when(
            F.col("citizen_id").isNull(),
            F.lit("Missing citizen_id"),
        )
        .when(
            F.col("relationship_code").isNull(),
            F.lit("Missing relationship_code"),
        )
        .when(
            ~F.col("relationship_code").isin(
                *VALID_RELATIONSHIP_CODES
            ),
            F.lit("Invalid relationship_code"),
        )
        .when(
            F.col("dependent_indicator").isNull(),
            F.lit("Missing dependent_indicator"),
        )
        .when(
            F.col("effective_from").isNull(),
            F.lit("Missing effective_from"),
        )
        .when(
            F.col("effective_to").isNotNull()
            & (
                F.col("effective_to")
                < F.col("effective_from")
            ),
            F.lit(
                "effective_to is earlier than effective_from"
            ),
        )
        .when(
            F.col("source_updated_at").isNull(),
            F.lit("Missing source_updated_at"),
        )
        .when(
            F.col("arrival_timestamp").isNull(),
            F.lit("Missing arrival_timestamp"),
        )
        .otherwise(
            F.lit("Household-member validation failed")
        )
    )

    return valid_condition, failure_reason


def _income_events_validation(source_df: DataFrame):
    """Return income-event validation condition and reason."""

    valid_condition = (
        F.col("income_event_id").isNotNull()
        & F.col("household_id").isNotNull()
        & F.col("citizen_id").isNotNull()
        & F.col("income_type").isNotNull()
        & F.col("gross_amount").isNotNull()
        & (F.col("gross_amount") >= F.lit(0))
        & F.col("monthly_equivalent_amount").isNotNull()
        & (
            F.col("monthly_equivalent_amount")
            >= F.lit(0)
        )
        & F.col("income_start_date").isNotNull()
        & (
            F.col("income_end_date").isNull()
            | (
                F.col("income_end_date")
                >= F.col("income_start_date")
            )
        )
        & F.col("verification_status").isin(
            *VALID_INCOME_VERIFICATION_STATUSES
        )
        & F.col("source_updated_at").isNotNull()
        & F.col("arrival_timestamp").isNotNull()
    )

    failure_reason = (
        F.when(
            F.col("income_event_id").isNull(),
            F.lit("Missing income_event_id"),
        )
        .when(
            F.col("household_id").isNull(),
            F.lit("Missing household_id"),
        )
        .when(
            F.col("citizen_id").isNull(),
            F.lit("Missing citizen_id"),
        )
        .when(
            F.col("income_type").isNull(),
            F.lit("Missing income_type"),
        )
        .when(
            F.col("gross_amount").isNull(),
            F.lit("Missing gross_amount"),
        )
        .when(
            F.col("gross_amount") < F.lit(0),
            F.lit("gross_amount cannot be negative"),
        )
        .when(
            F.col("monthly_equivalent_amount").isNull(),
            F.lit("Missing monthly_equivalent_amount"),
        )
        .when(
            F.col("monthly_equivalent_amount")
            < F.lit(0),
            F.lit(
                "monthly_equivalent_amount cannot be negative"
            ),
        )
        .when(
            F.col("income_start_date").isNull(),
            F.lit("Missing income_start_date"),
        )
        .when(
            F.col("income_end_date").isNotNull()
            & (
                F.col("income_end_date")
                < F.col("income_start_date")
            ),
            F.lit(
                "income_end_date is earlier than "
                "income_start_date"
            ),
        )
        .when(
            F.col("verification_status").isNull(),
            F.lit("Missing verification_status"),
        )
        .when(
            ~F.col("verification_status").isin(
                *VALID_INCOME_VERIFICATION_STATUSES
            ),
            F.lit("Invalid verification_status"),
        )
        .when(
            F.col("source_updated_at").isNull(),
            F.lit("Missing source_updated_at"),
        )
        .when(
            F.col("arrival_timestamp").isNull(),
            F.lit("Missing arrival_timestamp"),
        )
        .otherwise(
            F.lit("Income-event validation failed")
        )
    )

    return valid_condition, failure_reason


def _applications_validation(source_df: DataFrame):
    """Return application validation condition and reason."""

    valid_condition = (
        F.col("application_id").isNotNull()
        & F.col("household_id").isNotNull()
        & F.col("program_code").isin(
            *VALID_PROGRAM_CODES
        )
        & F.col("application_date").isNotNull()
        & F.col("requested_start_date").isNotNull()
        & (
            F.col("requested_start_date")
            >= F.col("application_date")
        )
        & F.col("application_status").isin(
            *VALID_APPLICATION_STATUSES
        )
        & F.col("source_updated_at").isNotNull()
        & F.col("arrival_timestamp").isNotNull()
    )

    failure_reason = (
        F.when(
            F.col("application_id").isNull(),
            F.lit("Missing application_id"),
        )
        .when(
            F.col("household_id").isNull(),
            F.lit("Missing household_id"),
        )
        .when(
            F.col("program_code").isNull(),
            F.lit("Missing program_code"),
        )
        .when(
            ~F.col("program_code").isin(
                *VALID_PROGRAM_CODES
            ),
            F.lit("Invalid program_code"),
        )
        .when(
            F.col("application_date").isNull(),
            F.lit("Missing application_date"),
        )
        .when(
            F.col("requested_start_date").isNull(),
            F.lit("Missing requested_start_date"),
        )
        .when(
            F.col("requested_start_date")
            < F.col("application_date"),
            F.lit(
                "requested_start_date is earlier than "
                "application_date"
            ),
        )
        .when(
            F.col("application_status").isNull(),
            F.lit("Missing application_status"),
        )
        .when(
            ~F.col("application_status").isin(
                *VALID_APPLICATION_STATUSES
            ),
            F.lit("Invalid application_status"),
        )
        .when(
            F.col("source_updated_at").isNull(),
            F.lit("Missing source_updated_at"),
        )
        .when(
            F.col("arrival_timestamp").isNull(),
            F.lit("Missing arrival_timestamp"),
        )
        .otherwise(
            F.lit("Application validation failed")
        )
    )

    return valid_condition, failure_reason


def _program_rules_validation(source_df: DataFrame):
    """Return program-rule validation condition and reason."""

    valid_condition = (
        F.col("rule_id").isNotNull()
        & F.col("program_code").isin(
            *VALID_PROGRAM_CODES
        )
        & F.col("rule_version").isNotNull()
        & (F.col("rule_version") > F.lit(0))
        & F.col("household_size_min").isNotNull()
        & F.col("household_size_max").isNotNull()
        & (
            F.col("household_size_min")
            > F.lit(0)
        )
        & (
            F.col("household_size_max")
            >= F.col("household_size_min")
        )
        & (
            F.col("minimum_age").isNull()
            | (F.col("minimum_age") >= F.lit(0))
        )
        & (
            F.col("maximum_age").isNull()
            | (F.col("maximum_age") >= F.lit(0))
        )
        & (
            F.col("minimum_age").isNull()
            | F.col("maximum_age").isNull()
            | (
                F.col("minimum_age")
                <= F.col("maximum_age")
            )
        )
        & (
            F.col("maximum_monthly_income").isNull()
            | (
                F.col("maximum_monthly_income")
                >= F.lit(0)
            )
        )
        & F.upper(
            F.trim(F.col("dependent_required"))
        ).isin("Y", "N")
        & F.upper(
            F.trim(F.col("disability_required"))
        ).isin("Y", "N")
        & F.col("effective_from").isNotNull()
        & (
            F.col("effective_to").isNull()
            | (
                F.col("effective_to")
                >= F.col("effective_from")
            )
        )
        & F.col("source_updated_at").isNotNull()
        & F.col("arrival_timestamp").isNotNull()
    )

    failure_reason = (
        F.when(
            F.col("rule_id").isNull(),
            F.lit("Missing rule_id"),
        )
        .when(
            F.col("program_code").isNull(),
            F.lit("Missing program_code"),
        )
        .when(
            ~F.col("program_code").isin(
                *VALID_PROGRAM_CODES
            ),
            F.lit("Invalid program_code"),
        )
        .when(
            F.col("rule_version").isNull(),
            F.lit("Missing rule_version"),
        )
        .when(
            F.col("rule_version") <= F.lit(0),
            F.lit("rule_version must be greater than zero"),
        )
        .when(
            F.col("household_size_min").isNull(),
            F.lit("Missing household_size_min"),
        )
        .when(
            F.col("household_size_max").isNull(),
            F.lit("Missing household_size_max"),
        )
        .when(
            F.col("household_size_min") <= F.lit(0),
            F.lit(
                "household_size_min must be greater than zero"
            ),
        )
        .when(
            F.col("household_size_max")
            < F.col("household_size_min"),
            F.lit(
                "household_size_max is smaller than "
                "household_size_min"
            ),
        )
        .when(
            F.col("minimum_age").isNotNull()
            & (F.col("minimum_age") < F.lit(0)),
            F.lit("minimum_age cannot be negative"),
        )
        .when(
            F.col("maximum_age").isNotNull()
            & (F.col("maximum_age") < F.lit(0)),
            F.lit("maximum_age cannot be negative"),
        )
        .when(
            F.col("minimum_age").isNotNull()
            & F.col("maximum_age").isNotNull()
            & (
                F.col("minimum_age")
                > F.col("maximum_age")
            ),
            F.lit(
                "minimum_age is greater than maximum_age"
            ),
        )
        .when(
            F.col("maximum_monthly_income").isNotNull()
            & (
                F.col("maximum_monthly_income")
                < F.lit(0)
            ),
            F.lit(
                "maximum_monthly_income cannot be negative"
            ),
        )
        .when(
            F.col("dependent_required").isNull(),
            F.lit("Missing dependent_required"),
        )
        .when(
            ~F.upper(
                F.trim(F.col("dependent_required"))
            ).isin("Y", "N"),
            F.lit(
                "dependent_required must be Y or N"
            ),
        )
        .when(
            F.col("disability_required").isNull(),
            F.lit("Missing disability_required"),
        )
        .when(
            ~F.upper(
                F.trim(F.col("disability_required"))
            ).isin("Y", "N"),
            F.lit(
                "disability_required must be Y or N"
            ),
        )
        .when(
            F.col("effective_from").isNull(),
            F.lit("Missing effective_from"),
        )
        .when(
            F.col("effective_to").isNotNull()
            & (
                F.col("effective_to")
                < F.col("effective_from")
            ),
            F.lit(
                "effective_to is earlier than effective_from"
            ),
        )
        .when(
            F.col("source_updated_at").isNull(),
            F.lit("Missing source_updated_at"),
        )
        .when(
            F.col("arrival_timestamp").isNull(),
            F.lit("Missing arrival_timestamp"),
        )
        .otherwise(
            F.lit("Program-rule validation failed")
        )
    )

    return valid_condition, failure_reason


def split_valid_invalid(
    entity: str,
    source_df: DataFrame,
) -> Tuple[DataFrame, DataFrame]:
    """
    Split a Bronze DataFrame into valid and invalid records.

    Valid records are returned for Silver processing.

    Invalid records include:
    - _quarantine_reason
    - _entity
    - _pipeline_stage
    - _quarantined_at
    - _run_date
    """

    validation_functions = {
        "citizens": _citizens_validation,
        "households": _households_validation,
        "household_members": (
            _household_members_validation
        ),
        "income_events": _income_events_validation,
        "applications": _applications_validation,
        "program_rules": _program_rules_validation,
    }

    validation_function = validation_functions.get(entity)

    if validation_function is None:
        raise ValueError(
            f"No data-quality rules configured for entity: "
            f"{entity}"
        )

    valid_condition, failure_reason = (
        validation_function(source_df)
    )

    # SQL Boolean expressions can evaluate to NULL.
    # Treat NULL validation results as invalid.
    safe_valid_condition = F.coalesce(
        valid_condition,
        F.lit(False),
    )

    valid_df = source_df.filter(
        safe_valid_condition
    )

    invalid_df = (
        source_df
        .filter(~safe_valid_condition)
        .withColumn(
            "_quarantine_reason",
            failure_reason,
        )
        .withColumn(
            "_entity",
            F.lit(entity),
        )
        .withColumn(
            "_pipeline_stage",
            F.lit("Silver Validation"),
        )
        .withColumn(
            "_quarantined_at",
            F.current_timestamp(),
        )
        .withColumn(
            "_run_date",
            F.current_date(),
        )
    )

    return valid_df, invalid_df