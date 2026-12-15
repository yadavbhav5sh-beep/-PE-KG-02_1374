from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_TABLE = "kavach_exam.silver.claims"
HISTORY_TABLE = "kavach_exam.silver.claim_status_history"
QUARANTINE_TABLE = "kavach_exam.quarantine.claims"
AUDIT_TABLE = "kavach_exam.silver.claims_dq_audit"


def _parse_date(column_name):
    raw = F.trim(F.col(column_name).cast("string"))
    return F.coalesce(
        F.when(raw.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(raw, "yyyy-MM-dd")),
        F.when(raw.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(raw, "dd/MM/yyyy")),
        F.when(raw.rlike(r"^\d{2}\.\d{2}\.\d{4}$"), F.to_date(raw, "dd.MM.yyyy")),
        F.when(raw.rlike(r"^\d{1,2}-[A-Za-z]{3}-\d{4}$"), F.to_date(raw, "dd-MMM-yyyy")),
    )


def _parse_amount(column_name):
    raw = F.trim(F.col(column_name).cast("string"))
    cleaned = F.trim(F.regexp_replace(F.regexp_replace(raw, r"[₹]|Rs\.?", ""), ",", ""))
    return F.when(
        cleaned.rlike(r"^[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)$"),
        cleaned.cast("decimal(18,2)"),
    )


def standardize_claims(df):
    """Normalize claim IDs, status/loss aliases, dates, and INR amounts."""
    raw_status = F.lower(F.trim(F.col("status").cast("string")))
    status = (
        F.when(raw_status.isin("intimated", "reported", "new"), F.lit("Intimated"))
        .when(raw_status.isin("under survey", "under-survey", "survey pending"), F.lit("Under Survey"))
        .when(raw_status.isin("approved", "aprvd"), F.lit("Approved"))
        .when(raw_status.isin("settled", "stld", "closed - paid"), F.lit("Settled"))
        .when(raw_status.isin("rejected", "rejctd", "closed - rejected"), F.lit("Rejected"))
        .when(raw_status.isin("withdrawn", "wdrn", "closed - withdrawn"), F.lit("Withdrawn"))
    )
    raw_loss = F.lower(F.trim(F.col("loss_type").cast("string")))
    loss_type = (
        F.when(raw_loss.isin("accident", "accidental damage", "od-accident"), F.lit("Accident"))
        .when(raw_loss.isin("theft", "vehicle theft"), F.lit("Theft"))
        .when(raw_loss.isin("flood", "natural calamity - flood", "water logging"), F.lit("Flood"))
        .when(raw_loss == "fire", F.lit("Fire"))
        .when(raw_loss.isin("glass breakage", "glass", "windscreen"), F.lit("Glass Breakage"))
        .when(raw_loss.isin("third party liability", "tp liability", "tp", "third party"), F.lit("Third Party Liability"))
    )
    return df.withColumns({
        "claim_no": F.upper(F.trim(F.col("claim_no").cast("string"))),
        "policy_no": F.upper(F.trim(F.col("policy_no").cast("string"))),
        "garage_id": F.upper(F.trim(F.col("garage_id").cast("string"))),
        "status": status,
        "loss_type": loss_type,
        "loss_date": _parse_date("loss_date"),
        "intimation_date": _parse_date("intimation_date"),
        "settlement_date": _parse_date("settlement_date"),
        "claimed_amount_inr": _parse_amount("claimed_amount_inr"),
        "approved_amount_inr": _parse_amount("approved_amount_inr"),
        "settled_amount_inr": _parse_amount("settled_amount_inr"),
        "loss_city": F.initcap(F.regexp_replace(F.trim(F.col("loss_city").cast("string")), r"\s+", " ")),
        "surveyor_id": F.upper(F.trim(F.col("surveyor_id").cast("string"))),
    })


def _flag(condition, rule):
    return F.when(condition, F.lit(rule))


def quarantine_and_load_claims(spark):
    """Create latest claims, status history, quarantine, and per-run DQ audit."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.silver")
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.quarantine")
    import os
    run_id = os.environ.get("DELIVERY_RUN_ID", "claims-manual")
    run_at = datetime.fromisoformat(os.environ.get("DELIVERY_RUN_AT", "1900-01-01 00:00:00"))

    raw = spark.table("kavach_exam.bronze.claims")
    business_columns = [c for c in raw.columns if c not in ("file_path", "ingested_at")]
    raw = raw.withColumn(
        "_raw_record", F.to_json(F.struct(*[F.col(c) for c in business_columns]))
    )
    # Collapse exact repeated versions while retaining genuine claim updates.
    deduplicated = raw.dropDuplicates(["_raw_record"])
    standardized = standardize_claims(deduplicated)

    valid_policies = spark.table("kavach_exam.silver.policy").select("policy_no").distinct()
    valid_garages = spark.table("kavach_exam.silver.garages").select("garage_id").distinct()
    checked = (
        standardized.alias("c")
        .join(valid_policies.alias("p").withColumn("_policy_match", F.lit(True)), "policy_no", "left")
        .join(valid_garages.alias("g").withColumn("_garage_match", F.lit(True)), "garage_id", "left")
        .select("c.*", "_policy_match", "_garage_match")
    )
    invalid_id = F.col("claim_no").isNull() | (F.col("claim_no") == "")
    invalid_policy = F.col("policy_no").isNull() | (F.col("policy_no") == "") | F.col("_policy_match").isNull()
    invalid_garage = F.col("garage_id").isNull() | (F.col("garage_id") == "") | F.col("_garage_match").isNull()
    invalid_chronology = (
        F.col("loss_date").isNotNull()
        & F.col("intimation_date").isNotNull()
        & (F.col("intimation_date") < F.col("loss_date"))
    )

    flagged = checked.withColumn(
        "_quality_flags",
        F.nullif(
            F.concat_ws(
                "; ",
                _flag(F.col("status").isNull(), "STATUS"),
                _flag(F.col("loss_type").isNull(), "LOSS_TYPE"),
                _flag(F.col("loss_date").isNull(), "LOSS_DATE"),
                _flag(F.col("intimation_date").isNull(), "INTIMATION_DATE"),
                _flag(F.col("claimed_amount_inr").isNull(), "CLAIMED_AMOUNT"),
                _flag(F.col("last_updated").isNull(), "LAST_UPDATED"),
            ),
            F.lit(""),
        ),
    )
    rejected = (
        flagged.filter(invalid_id | invalid_policy | invalid_garage | invalid_chronology)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(invalid_id, F.lit("CLAIM_ID")),
                F.when(invalid_policy, F.lit("POLICY_REFERENCE")),
                F.when(invalid_garage, F.lit("GARAGE_REFERENCE")),
                F.when(invalid_chronology, F.lit("INTIMATION_BEFORE_LOSS")),
            ),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_quarantined_at", F.lit(run_at))
    )
    valid_versions = flagged.filter(
        ~invalid_id & ~invalid_policy & ~invalid_garage & ~invalid_chronology
    )
    first_seen = F.coalesce(F.col("last_updated"), F.col("ingested_at"))
    latest_window = Window.partitionBy("claim_no").orderBy(
        first_seen.desc(), F.col("ingested_at").desc(), F.col("_raw_record").desc()
    )
    latest = valid_versions.withColumn("_version_rank", F.row_number().over(latest_window)).filter(
        F.col("_version_rank") == 1
    )
    # History uses every observed valid status, including versions later quarantined for RI.
    history = (
        flagged.filter(F.col("claim_no").isNotNull() & F.col("status").isNotNull())
        .withColumn("first_seen_at", first_seen)
        .groupBy("claim_no", "status")
        .agg(F.min("first_seen_at").alias("first_seen_at"))
    )

    silver = latest.select(
        "claim_no", "policy_no", "loss_date", "intimation_date", "loss_type", "loss_city",
        "claimed_amount_inr", "status", "approved_amount_inr", "settled_amount_inr",
        "settlement_date", "garage_id", "surveyor_id", "last_updated",
    )
    silver.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(SILVER_TABLE)
    history.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(HISTORY_TABLE)
    rejected.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(QUARANTINE_TABLE)

    rules = {
        "CLAIM_ID": (F.col("claim_no").isNotNull(), "Missing claim IDs are quarantined."),
        "POLICY_REFERENCE": (F.lit(True), "Missing/unmatched policy numbers are quarantined."),
        "GARAGE_REFERENCE": (F.lit(True), "Missing/unmatched garage IDs are quarantined."),
        "STATUS": (F.col("status").isNotNull(), "Unsupported statuses are left empty and flagged."),
        "LOSS_TYPE": (F.col("loss_type").isNotNull(), "Unsupported loss types are left empty and flagged."),
        "LOSS_DATE": (F.col("loss_date").isNotNull(), "Invalid loss dates are left empty and flagged."),
        "INTIMATION_DATE": (F.col("intimation_date").isNotNull(), "Invalid intimation dates are left empty and flagged."),
        "CLAIMED_AMOUNT": (F.col("claimed_amount_inr").isNotNull(), "Invalid INR amounts are left empty and flagged."),
        "INTIMATION_BEFORE_LOSS": (
            F.when(invalid_chronology, F.lit(False)).otherwise(F.lit(True)),
            "Intimation earlier than loss is quarantined.",
        ),
        "LAST_UPDATED": (F.col("last_updated").isNotNull(), "Missing version timestamps use ingestion time and are flagged."),
    }
    audit_rows = []
    silver_rows = silver.count()
    for rule, (passed_expression, handling) in rules.items():
        flagged_count = latest.filter(F.col("_quality_flags").contains(rule)).count()
        passed_count = silver.filter(passed_expression).count()
        rejected_count = rejected.filter(F.col("_quarantine_reason").contains(rule)).count()
        audit_rows.append((run_id, run_at, rule, handling, passed_count, flagged_count, rejected_count))
    audit_df = spark.createDataFrame(
        audit_rows,
        "run_id string, run_at timestamp, rule string, handling string, passed_count long, flagged_count long, rejected_count long",
    )
    audit_df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(AUDIT_TABLE)

    return {
        "run_id": run_id,
        "source_count": raw.count(),
        "silver_count": silver_rows,
        "history_count": history.count(),
        "quarantine_count": rejected.count(),
        "flagged_count": latest.filter(F.col("_quality_flags").isNotNull()).count(),
        "superseded_versions": valid_versions.count() - latest.count(),
    }


# --- execute ---
results = quarantine_and_load_claims(spark)
print(results)
print("Latest-run DQ results:")
display(spark.table(AUDIT_TABLE).filter(F.col("run_id") == results["run_id"]).orderBy("rule"))
print("Current-run quarantine by reason:")
display(
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("_run_id") == results["run_id"])
    .groupBy("_quarantine_reason")
    .count()
    .orderBy(F.desc("count"))
)