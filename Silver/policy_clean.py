from datetime import datetime
from pyspark.sql import functions as F

SILVER_TABLE = "kavach_exam.silver.policy"
QUARANTINE_TABLE = "kavach_exam.quarantine.policy"
AUDIT_TABLE = "kavach_exam.silver.policy_dq_audit"


def _parse_date(column_name):
    """Parse ISO, slash, dot, and textual dates used by the policy extracts."""
    raw = F.trim(F.col(column_name).cast("string"))
    return F.coalesce(
        F.when(raw.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(raw, "yyyy-MM-dd")),
        F.when(raw.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(raw, "dd/MM/yyyy")),
        F.when(raw.rlike(r"^\d{2}\.\d{2}\.\d{4}$"), F.to_date(raw, "dd.MM.yyyy")),
        F.when(raw.rlike(r"^\d{1,2}-[A-Za-z]{3}-\d{4}$"), F.to_date(raw, "dd-MMM-yyyy")),
    )


def _parse_inr_amount(column_name):
    """Remove INR currency symbols and Indian digit separators, then cast."""
    raw = F.trim(F.col(column_name).cast("string"))
    cleaned = F.regexp_replace(F.regexp_replace(raw, r"[₹]|Rs\.?", ""), r",", "")
    cleaned = F.trim(cleaned)
    return F.when(
        cleaned.rlike(r"^[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)$"),
        cleaned.cast("decimal(18,2)"),
    )


def standardize_policy(df):
    """Normalize policy categories, identifiers, dates, INR amounts, and NCB."""
    product = F.lower(F.trim(F.col("product").cast("string")))
    product = (
        F.when(product.isin("comprehensive", "comp", "package"), F.lit("Comprehensive"))
        .when(
            product.isin("third party", "third-party", "tp", "liability only"),
            F.lit("Third Party"),
        )
        .when(
            product.isin("standalone od", "stand alone od", "saod", "own damage only"),
            F.lit("Standalone OD"),
        )
    )
    addon = F.upper(F.trim(F.col("addon_zero_dep").cast("string")))
    addon = F.when(addon.isin("Y", "N"), addon)
    channel = F.lower(F.trim(F.col("channel").cast("string")))
    channel = (
        F.when(channel == "agent", F.lit("Agent"))
        .when(channel == "bancassurance", F.lit("Bancassurance"))
        .when(channel == "online", F.lit("Online"))
    )
    raw_ncb = F.trim(F.regexp_replace(F.col("ncb_pct").cast("string"), "[% ,]", ""))
    ncb = F.when(
        raw_ncb.rlike(r"^[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)$"),
        raw_ncb.cast("decimal(10,2)"),
    )
    # Store only a whole-number percentage in 0-100 in Silver.
    ncb = F.when(
        (ncb >= 0) & (ncb <= 100) & (ncb == F.floor(ncb)),
        ncb.cast("long"),
    )
    registration = F.regexp_replace(
        F.upper(F.trim(F.col("vehicle_reg_no").cast("string"))), r"[^A-Z0-9]", ""
    )
    # Two letters + 1-2 digits + 1-3 letters + four digits, with no separators.
    registration = F.when(
        registration.rlike(r"^[A-Z]{2}[0-9]{1,2}[A-Z]{1,3}[0-9]{4}$"),
        registration,
    )

    return (
        df.withColumn("_raw_cancellation_date", F.col("cancellation_date").cast("string"))
        .withColumns({
            "policy_no": F.upper(F.trim(F.col("policy_no").cast("string"))),
            "customer_id": F.upper(F.trim(F.col("customer_id").cast("string"))),
            "product": product,
            "addon_zero_dep": addon,
            "vehicle_reg_no": registration,
            "channel": channel,
            "idv_inr": _parse_inr_amount("idv_inr"),
            "premium_inr": _parse_inr_amount("premium_inr"),
            "ncb_pct": ncb,
            "registration_date": _parse_date("registration_date"),
            "start_date": _parse_date("start_date"),
            "end_date": _parse_date("end_date"),
            "cancellation_date": _parse_date("cancellation_date"),
            "branch_code": F.upper(F.trim(F.col("branch_code").cast("string"))),
            "status": F.initcap(F.trim(F.col("status").cast("string"))),
        })
    )


def _flag(condition, rule):
    return F.when(condition, F.lit(rule))


def quarantine_and_load_policy(spark):
    """Clean policy extracts, enforce per-extract uniqueness and RI, and audit DQ."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.silver")
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.quarantine")
    import os
    run_id = os.environ.get("DELIVERY_RUN_ID", "policy-manual")
    run_at = datetime.fromisoformat(os.environ.get("DELIVERY_RUN_AT", "1900-01-01 00:00:00"))

    raw = spark.table("kavach_exam.bronze.policy")
    business_columns = [
        c for c in raw.columns if c not in ("file_path", "ingested_at")
    ]
    raw = raw.withColumn(
        "_raw_record", F.to_json(F.struct(*[F.col(c) for c in business_columns]))
    ).withColumn(
        "_fingerprint", F.sha2(F.col("_raw_record"), 256)
    )
    source_count = raw.count()

    # One retained row per exact source record; separate extract files remain separate.
    deduplicated = raw.dropDuplicates(["file_path", "_fingerprint"])
    exact_duplicate_count = source_count - deduplicated.count()
    standardized = standardize_policy(deduplicated)

    # Conflicting records for one policy in one extract are quarantined together.
    conflicts = (
        standardized.groupBy("file_path", "policy_no")
        .agg(F.countDistinct("_fingerprint").alias("versions"))
        .filter(F.col("policy_no").isNotNull() & (F.col("versions") > 1))
        .select("file_path", "policy_no")
    )
    checked = standardized.join(
        conflicts.withColumn("_extract_conflict", F.lit(True)),
        ["file_path", "policy_no"],
        "left",
    )

    valid_branches = spark.table("kavach_exam.silver.branches").select(
        F.col("branch_code").alias("_branch_match")
    )
    valid_customers = spark.table("kavach_exam.silver.customers").select(
        F.col("customer_id").alias("_customer_match")
    )
    checked = (
        checked.alias("p")
        .join(valid_branches.alias("b"), F.col("p.branch_code") == F.col("b._branch_match"), "left")
        .join(valid_customers.alias("c"), F.col("p.customer_id") == F.col("c._customer_match"), "left")
        .select("p.*", "b._branch_match", "c._customer_match")
    )

    invalid_id = (
        F.col("policy_no").isNull()
        | (F.col("policy_no") == "")
        | (F.lower(F.col("policy_no")) == "policy_no")
    )
    invalid_branch = F.col("branch_code").isNull() | (F.col("branch_code") == "") | F.col("_branch_match").isNull()
    invalid_customer = F.col("customer_id").isNull() | (F.col("customer_id") == "") | F.col("_customer_match").isNull()
    invalid_policy_dates = (
        F.col("start_date").isNotNull()
        & F.col("end_date").isNotNull()
        & (F.col("end_date") <= F.col("start_date"))
    )
    invalid_idv = F.col("idv_inr").isNull() | (F.col("idv_inr") <= 0)
    invalid_premium = F.col("premium_inr").isNull() | (F.col("premium_inr") <= 0)

    flagged = checked.withColumn(
        "_quality_flags",
        F.concat_ws(
            "; ",
            _flag(F.col("product").isNull(), "PRODUCT"),
            _flag(F.col("addon_zero_dep").isNull(), "ZERO_DEP_ADDON"),
            _flag(F.col("vehicle_reg_no").isNull(), "VEHICLE_REGISTRATION"),
            _flag(F.col("channel").isNull(), "CHANNEL"),
            _flag(F.col("registration_date").isNull(), "REGISTRATION_DATE"),
            _flag(F.col("ncb_pct").isNull(), "NCB_PERCENTAGE"),
            _flag(F.col("start_date").isNull(), "START_DATE"),
            _flag(F.col("end_date").isNull(), "END_DATE"),
            _flag(
                F.trim(F.col("_raw_cancellation_date")).isNotNull()
                & (F.trim(F.col("_raw_cancellation_date")) != "")
                & F.col("cancellation_date").isNull(),
                "CANCELLATION_DATE",
            ),
        ),
    ).withColumn("_quality_flags", F.nullif(F.col("_quality_flags"), F.lit("")))

    conflict_rows = flagged.filter(F.col("_extract_conflict").isNotNull())
    rejected = (
        flagged.filter(
            F.col("_extract_conflict").isNotNull() | invalid_id | invalid_policy_dates
            | invalid_idv | invalid_premium | invalid_branch | invalid_customer
        )
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(F.col("_extract_conflict").isNotNull(), F.lit("EXTRACT_UNIQUENESS")),
                F.when(invalid_id, F.lit("POLICY_NO")),
                F.when(invalid_policy_dates, F.lit("END_DATE")),
                F.when(invalid_idv, F.lit("IDV_AMOUNT")),
                F.when(invalid_premium, F.lit("PREMIUM_AMOUNT")),
                F.when(invalid_branch, F.lit("BRANCH_REFERENCE")),
                F.when(invalid_customer, F.lit("CUSTOMER_REFERENCE")),
            ),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_quarantined_at", F.lit(run_at))
    )
    # Keep internal DQ state for the audit, but expose only business columns in Silver.
    valid_silver = flagged.filter(
        F.col("_extract_conflict").isNull() & ~invalid_id & ~invalid_policy_dates
        & ~invalid_idv & ~invalid_premium & ~invalid_branch & ~invalid_customer
    ).withColumn("_run_id", F.lit(run_id))
    silver = valid_silver.select(
        "policy_no", "customer_id", "product", "addon_zero_dep", "vehicle_reg_no",
        "vehicle_make", "vehicle_model", "fuel_type", "registration_date", "idv_inr",
        "premium_inr", "ncb_pct", "start_date", "end_date", "branch_code", "channel",
        "status", "cancellation_date",
    )

    silver.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(SILVER_TABLE)
    rejected.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(QUARANTINE_TABLE)

    rules = {
        "POLICY_NO": "Missing/header policy numbers are quarantined.",
        "PRODUCT": "Unsupported products are left empty and flagged.",
        "ZERO_DEP_ADDON": "Values other than Y/N are left empty and flagged.",
        "VEHICLE_REGISTRATION": "Registration is uppercased/separators removed; invalid values left empty and flagged.",
        "CHANNEL": "Unsupported channels are left empty and flagged.",
        "REGISTRATION_DATE": "Invalid dates are left empty and flagged.",
        "IDV_AMOUNT": "Missing/non-positive IDV amounts are quarantined.",
        "PREMIUM_AMOUNT": "Missing/non-positive premium amounts are quarantined.",
        "NCB_PERCENTAGE": "Non-whole-number/out-of-range percentages are left empty and flagged.",
        "START_DATE": "Invalid dates are left empty and flagged.",
        "END_DATE": "End dates not after start dates are quarantined; invalid dates are flagged.",
        "CANCELLATION_DATE": "Invalid non-empty dates are left empty and flagged.",
        "BRANCH_REFERENCE": "Missing/unmatched branch codes are quarantined.",
        "CUSTOMER_REFERENCE": "Missing/unmatched customer IDs are quarantined.",
        "EXTRACT_UNIQUENESS": "Conflicting duplicate policies in an extract are quarantined; exact copies are removed.",
    }
    audit_rows = []
    silver_rows = silver.count()
    for rule, handling in rules.items():
        flagged_count = valid_silver.filter(F.col("_quality_flags").contains(rule)).count()
        passed_count = silver_rows - flagged_count
        rejected_count = rejected.filter(F.col("_quarantine_reason").contains(rule)).count()
        audit_rows.append((run_id, run_at, rule, handling, passed_count, flagged_count, rejected_count))

    audit_df = spark.createDataFrame(
        audit_rows,
        "run_id string, run_at timestamp, rule string, handling string, passed_count long, flagged_count long, rejected_count long",
    )
    audit_df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(AUDIT_TABLE)

    results = {
        "run_id": run_id,
        "source_count": source_count,
        "silver_count": silver_rows,
        "quarantine_count": rejected.count(),
        "flagged_count": valid_silver.filter(F.col("_quality_flags").isNotNull()).count(),
        "exact_duplicate_count": exact_duplicate_count,
        "deduplicated_source_count": silver_rows + rejected.count(),
    }
    return results


# --- execute ---
results = quarantine_and_load_policy(spark)
print(results)
print("Latest-run rule results:")
display(spark.table(AUDIT_TABLE).filter(F.col("run_id") == results["run_id"]).orderBy("rule"))
print("Current-run rejection reasons:")
display(
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("_run_id") == results["run_id"])
    .groupBy("_quarantine_reason")
    .count()
    .orderBy(F.desc("count"))
)