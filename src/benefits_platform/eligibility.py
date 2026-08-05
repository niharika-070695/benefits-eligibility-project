from pyspark.sql import functions as F

def calculate_household_snapshot(
    members_df,
    income_df,
    citizens_df,
    applications_df,
    rules_df,
    benefit_month: str,
):
    month_start = F.to_date(F.lit(benefit_month))
    month_end = F.last_day(month_start)

    active_members = members_df.filter(
        (F.col("effective_from") <= month_end)
        & (F.coalesce(F.col("effective_to"), F.lit("9999-12-31").cast("date")) >= month_start)
    )

    household_stats = (
        active_members.join(citizens_df, "citizen_id", "left")
        .groupBy("household_id")
        .agg(
            F.countDistinct("citizen_id").alias("household_size"),
            F.max(F.when(F.col("dependent_indicator") == "Y", 1).otherwise(0)).alias("has_dependent"),
            F.max(F.when(F.col("disability_indicator") == "Y", 1).otherwise(0)).alias("has_disability"),
            F.max(F.floor(F.months_between(month_start, F.col("date_of_birth")) / 12)).alias("max_member_age"),
        )
    )

    active_income = income_df.filter(
        (F.col("income_start_date") <= month_end)
        & (F.coalesce(F.col("income_end_date"), F.lit("9999-12-31").cast("date")) >= month_start)
        & (F.col("verification_status") == "VERIFIED")
    )

    income_totals = (
        active_income.groupBy("household_id")
        .agg(F.sum("monthly_equivalent_amount").alias("countable_monthly_income"))
    )

    base = (
        applications_df
        .filter(F.col("requested_start_date") <= month_end)
        .join(household_stats, "household_id", "left")
        .join(income_totals, "household_id", "left")
        .fillna({"countable_monthly_income": 0.0, "has_dependent": 0, "has_disability": 0})
        .withColumn("benefit_month", month_start)
    )

    joined = base.join(
        rules_df,
        (base.program_code == rules_df.program_code)
        & (base.household_size.between(rules_df.household_size_min, rules_df.household_size_max))
        & (month_start.between(rules_df.effective_from, F.coalesce(rules_df.effective_to, F.lit("9999-12-31").cast("date")))),
        "left",
    )

    return (
        joined
        .withColumn(
            "rule_found",
            F.col("rule_id").isNotNull(),
        )
        .withColumn(
            "income_qualified",
            F.col("maximum_monthly_income").isNull()
            | (F.col("countable_monthly_income") <= F.col("maximum_monthly_income")),
        )
        .withColumn(
            "age_qualified",
            F.col("minimum_age").isNull() | (F.col("max_member_age") >= F.col("minimum_age"))&
            F.col("maximum_age").isNull() | (F.col("max_member_age") <= F.col("maximum_age"))
        )
        .withColumn(
            "dependent_qualified",
            (F.col("dependent_required") != "Y") | (F.col("has_dependent") == 1),
        )
        .withColumn(
            "disability_qualified",
            (F.col("disability_required") != "Y") | (F.col("has_disability") == 1),
        )
        .withColumn(
            "eligible_indicator",
            F.when(
                 F.col("rule_found")
                &F.col("income_qualified")
                & F.col("age_qualified")
                & F.col("dependent_qualified")
                & F.col("disability_qualified"),
                F.lit("Y"),
            ).otherwise(F.lit("N")),
        )
        .withColumn(
            "decision_reason",
            F.when(~F.col("rule_found"),F.lit("NO_MATCHING_RULE"))
             .when(~F.col("income_qualified"), "INCOME_ABOVE_LIMIT")
             .when(~F.col("age_qualified"), "AGE_REQUIREMENT_NOT_MET")
             .when(~F.col("dependent_qualified"), "DEPENDENT_REQUIRED")
             .when(~F.col("disability_qualified"), "DISABILITY_REQUIRED")
             .otherwise("ELIGIBLE"),
        )
        .withColumn("calculated_at", F.current_timestamp())
        .select(
            "application_id", "household_id", base.program_code.alias("program_code"),
            "benefit_month", "household_size", "countable_monthly_income",
            "maximum_monthly_income", "rule_id", "rule_version","rule_found",
            "eligible_indicator", "decision_reason", "calculated_at",
        )
    )

def monthly_issuance_amount(program_code_col, household_size_col):
    return (
        F.when(program_code_col == "SNAP", F.least(F.lit(900.0), household_size_col * F.lit(180.0)))
         .when(program_code_col == "TANF", household_size_col * F.lit(140.0))
         .when(program_code_col == "CASH", F.lit(250.0))
         .when(program_code_col == "VTTC", F.lit(175.0))
         .otherwise(F.lit(0.0))
    )
