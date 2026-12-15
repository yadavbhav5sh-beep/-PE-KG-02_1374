from datetime import datetime
from pyspark.sql import functions as F

SILVER_TABLE = "kavach_exam.silver.garages"
QUARANTINE_TABLE = "kavach_exam.quarantine.garages"
AUDIT_TABLE = "kavach_exam.silver.garages_dq_audit"
SOURCE_FILE = "/Volumes/kavach_exam/bronze/landing/kavach_practice_dataset/reference/garages.csv"
CUTOFF_DATE = F.to_date(F.lit("2026-11-30"))


def standardize_garages(df):
    """Normalize whitespace, identifiers, status labels, and onboarding dates."""
    raw_id = F.upper(F.trim(F.col("garage_id").cast("string")))
    raw_status = F.lower(F.trim(F.col("network_status").cast("string")))
    parsed_date = F.to_date(F.col("onboarded_date").cast("string"))
    return (
        df.withColumns({
            "garage_id": raw_id,
            "garage_name": F.initcap(F.regexp_replace(F.trim(F.col("garage_name").cast("string")), r"\s+", " ")),
            "city": F.initcap(F.regexp_replace(F.trim(F.col("city").cast("string")), r"\s+", " ")),
            "network_status": F.when(raw_status.isin("network"), F.lit("Network"))
                .when(raw_status.isin("non-network", "non_network", "nonnetwork"), F.lit("Non-network")),
            "onboarded_date": parsed_date,
        })
    )


def quarantine_and_load_garages(spark, source_file=SOURCE_FILE):
    """Quality-check the source, write invalid rows to quarantine, and Silver valid rows."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.silver")
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.quarantine")

    import os
    run_id = os.environ.get("DELIVERY_RUN_ID", "garages-manual")
    run_at = datetime.fromisoformat(os.environ.get("DELIVERY_RUN_AT", "1900-01-01 00:00:00"))
    raw = (
        spark.read.option("header", True).option("inferSchema", True).csv(source_file)
        .withColumn("file_path", F.lit(source_file))
        .withColumn("ingested_at", F.current_timestamp())
    )
    raw = raw.withColumn(
        "_raw_record", F.to_json(F.struct(*[F.col(c) for c in raw.columns]))
    )
    cleaned = standardize_garages(raw)

    duplicate_ids = (
        cleaned.groupBy("garage_id").count().filter(F.col("count") > 1).select("garage_id")
    )
    checked = cleaned.join(duplicate_ids.withColumn("_duplicate_id", F.lit(True)), "garage_id", "left")

    invalid_id = F.coalesce(~F.col("garage_id").rlike("^G[0-9]{3}$"), F.lit(True))
    invalid = (
        invalid_id
        | F.col("garage_name").isNull()
        | (F.col("garage_name") == "")
        | F.col("city").isNull()
        | (F.col("city") == "")
        | F.col("_duplicate_id").isNotNull()
    )

    quarantined = (
        checked.filter(invalid)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(F.col("garage_id").isNull() | ~F.col("garage_id").rlike("^G[0-9]{3}$"), F.lit("INVALID_OR_MISSING_GARAGE_ID")),
                F.when(F.col("garage_name").isNull() | (F.col("garage_name") == ""), F.lit("MISSING_GARAGE_NAME")),
                F.when(F.col("city").isNull() | (F.col("city") == ""), F.lit("MISSING_CITY")),
                F.when(F.col("network_status").isNull(), F.lit("INVALID_NETWORK_STATUS")),
                F.when(F.col("onboarded_date").isNull(), F.lit("INVALID_ONBOARDED_DATE")),
                F.when(F.col("onboarded_date") > CUTOFF_DATE, F.lit("FUTURE_ONBOARDED_DATE")),
                F.when(F.col("_duplicate_id").isNotNull(), F.lit("DUPLICATE_GARAGE_ID")),
            ),
        )
        .withColumn("_source_file", F.col("file_path"))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_quarantined_at", F.lit(run_at))
    )
    flagged = (
        checked.filter(~invalid)
        .withColumn(
            "_quality_flags",
            F.nullif(
                F.concat_ws(
                    "; ",
                    F.when(F.col("network_status").isNull(), F.lit("NETWORK_STATUS")),
                    F.when(
                        F.col("onboarded_date").isNull() | (F.col("onboarded_date") > CUTOFF_DATE),
                        F.lit("ONBOARDED_DATE"),
                    ),
                ),
                F.lit(""),
            ),
        )
    )
    # Invalid optional standard values remain empty and flagged; only business columns enter Silver.
    flagged = flagged.withColumn(
        "network_status",
        F.when(F.col("network_status").isin("Network", "Non-network"), F.col("network_status")),
    ).withColumn(
        "onboarded_date",
        F.when(
            F.col("onboarded_date").isNotNull() & (F.col("onboarded_date") <= CUTOFF_DATE),
            F.col("onboarded_date"),
        ),
    )
    silver = flagged.select(
        "garage_id", "garage_name", "city", "network_status", "onboarded_date"
    )

    silver.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(SILVER_TABLE)
    quarantined.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(QUARANTINE_TABLE)

    rules = {
        "GARAGE_ID": (
            F.col("garage_id").isNotNull() & F.col("garage_id").rlike("^G[0-9]{3}$"),
            "Missing/invalid garage IDs are quarantined.",
        ),
        "GARAGE_NAME": (F.col("garage_name").isNotNull(), "Missing garage names are quarantined."),
        "CITY": (F.col("city").isNotNull(), "Missing cities are quarantined."),
        "NETWORK_STATUS": (F.col("network_status").isNotNull(), "Invalid statuses are left empty and flagged."),
        "ONBOARDED_DATE": (F.col("onboarded_date").isNotNull(), "Invalid/future dates are left empty and flagged."),
        "DUPLICATE_GARAGE_ID": (F.lit(True), "Duplicate garage IDs are quarantined."),
    }
    audit_rows = []
    silver_rows = silver.count()
    for rule_name, (passed_expression, handling) in rules.items():
        passed_count = silver.filter(passed_expression).count()
        flagged_count = 0
        if rule_name == "NETWORK_STATUS":
            flagged_count = silver.filter(F.col("network_status").isNull()).count()
        elif rule_name == "ONBOARDED_DATE":
            flagged_count = silver.filter(F.col("onboarded_date").isNull()).count()
        rejected_count = quarantined.filter(F.col("_quarantine_reason").contains(rule_name)).count()
        audit_rows.append((run_id, run_at, rule_name, handling, passed_count, flagged_count, rejected_count))

    audit_df = spark.createDataFrame(
        audit_rows,
        "run_id string, run_at timestamp, rule string, handling string, passed_count long, flagged_count long, rejected_count long",
    )
    audit_df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(AUDIT_TABLE)

    return {
        "run_id": run_id,
        "source_count": raw.count(),
        "valid_count": silver_rows,
        "quarantined_count": quarantined.count(),
    }


# --- execute ---
counts = quarantine_and_load_garages(spark)
print(counts)
display(spark.table(AUDIT_TABLE).filter(F.col("run_id") == counts["run_id"]).orderBy("rule"))
print("Current-run rejections by reason:")
display(
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("_run_id") == counts["run_id"])
    .groupBy("_quarantine_reason")
    .count()
)