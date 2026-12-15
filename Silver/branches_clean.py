from datetime import datetime
from pyspark.sql import functions as F

SILVER_TABLE = "kavach_exam.silver.branches"
QUARANTINE_TABLE = "kavach_exam.quarantine.branches"
AUDIT_TABLE = "kavach_exam.silver.branches_dq_audit"
SOURCE_FILE = "/Volumes/kavach_exam/bronze/landing/kavach_practice_dataset/reference/branches.csv"
VALID_ZONES = ["North", "South", "East", "West"]


def standardize_branches(df):
    """Trim text, normalize branch codes/casing, and standardize zone labels."""
    raw_zone = F.lower(F.trim(F.col("zone").cast("string")))
    return df.withColumns({
        "branch_code": F.upper(F.trim(F.col("branch_code").cast("string"))),
        "branch_name": F.initcap(F.regexp_replace(F.trim(F.col("branch_name").cast("string")), r"\s+", " ")),
        "city": F.initcap(F.regexp_replace(F.trim(F.col("city").cast("string")), r"\s+", " ")),
        "state": F.initcap(F.regexp_replace(F.trim(F.col("state").cast("string")), r"\s+", " ")),
        "zone": F.when(raw_zone.isin(*[z.lower() for z in VALID_ZONES]), F.initcap(raw_zone)),
    })


def quarantine_and_load_branches(spark, source_file=SOURCE_FILE):
    """Quality-check branches, store valid rows in Silver, and invalid rows in quarantine."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.silver")
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.quarantine")

    import os
    run_id = os.environ.get("DELIVERY_RUN_ID", "branches-manual")
    run_at = datetime.fromisoformat(os.environ.get("DELIVERY_RUN_AT", "1900-01-01 00:00:00"))
    raw = (
        spark.read.option("header", True).option("inferSchema", True).csv(source_file)
        .withColumn("file_path", F.lit(source_file))
        .withColumn("ingested_at", F.current_timestamp())
    )
    raw = raw.withColumn(
        "_raw_record", F.to_json(F.struct(*[F.col(c) for c in raw.columns]))
    )
    cleaned = standardize_branches(raw)

    duplicate_ids = (
        cleaned.groupBy("branch_code").count().filter(F.col("count") > 1).select("branch_code")
    )
    checked = cleaned.join(
        duplicate_ids.withColumn("_duplicate_id", F.lit(True)), "branch_code", "left"
    )

    invalid_id = F.coalesce(~F.col("branch_code").rlike("^BR[0-9]{2}$"), F.lit(True))
    invalid = (
        invalid_id
        | F.col("branch_name").isNull()
        | (F.col("branch_name") == "")
        | F.col("city").isNull()
        | (F.col("city") == "")
        | F.col("state").isNull()
        | (F.col("state") == "")
        | F.col("_duplicate_id").isNotNull()
    )

    quarantined = (
        checked.filter(invalid)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(F.col("branch_code").isNull() | ~F.col("branch_code").rlike("^BR[0-9]{2}$"), F.lit("INVALID_OR_MISSING_BRANCH_CODE")),
                F.when(F.col("branch_name").isNull() | (F.col("branch_name") == ""), F.lit("MISSING_BRANCH_NAME")),
                F.when(F.col("city").isNull() | (F.col("city") == ""), F.lit("MISSING_CITY")),
                F.when(F.col("state").isNull() | (F.col("state") == ""), F.lit("MISSING_STATE")),
                F.when(F.col("zone").isNull(), F.lit("MISSING_OR_INVALID_ZONE")),
                F.when(F.col("_duplicate_id").isNotNull(), F.lit("DUPLICATE_BRANCH_CODE")),
            ),
        )
        .withColumn("_source_file", F.col("file_path"))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_quarantined_at", F.lit(run_at))
    )
    # Only business columns enter Silver; lineage remains in quarantine.
    silver = checked.filter(~invalid).select(
        "branch_code", "branch_name", "city", "state", "zone"
    )

    silver.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(SILVER_TABLE)
    quarantined.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(QUARANTINE_TABLE)

    rules = {
        "BRANCH_CODE": (
            F.col("branch_code").isNotNull() & F.col("branch_code").rlike("^BR[0-9]{2}$"),
            "Missing/invalid/duplicate branch codes are quarantined.",
        ),
        "BRANCH_NAME": (F.col("branch_name").isNotNull(), "Missing branch names are quarantined."),
        "CITY": (F.col("city").isNotNull(), "Missing cities are quarantined."),
        "STATE": (F.col("state").isNotNull(), "Missing states are quarantined."),
        "ZONE": (F.col("zone").isNotNull(), "Invalid zones are left empty and flagged."),
    }
    audit_rows = []
    silver_rows = silver.count()
    for rule_name, (passed_expression, handling) in rules.items():
        passed_count = silver.filter(passed_expression).count()
        flagged_count = 0 if rule_name != "ZONE" else silver.filter(F.col("zone").isNull()).count()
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
counts = quarantine_and_load_branches(spark)
print(counts)
display(spark.table(AUDIT_TABLE).filter(F.col("run_id") == counts["run_id"]).orderBy("rule"))
print("Current-run rejections by reason:")
display(
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("_run_id") == counts["run_id"])
    .groupBy("_quarantine_reason")
    .count()
)