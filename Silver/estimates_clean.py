from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_TABLE = "kavach_exam.silver.estimates"
QUARANTINE_TABLE = "kavach_exam.quarantine.estimates"
AUDIT_TABLE = "kavach_exam.silver.estimates_dq_audit"


def standardize_estimates(df):
    """Normalize identifiers, timestamps, and line-item numeric values."""
    parsed_items = F.transform(
        F.col("line_items"),
        lambda x: F.struct(
            x["labour_hours"].alias("labour_hours"),
            x["labour_rate"].alias("labour_rate"),
            x["part_category"].alias("part_category"),
            x["part_name"].alias("part_name"),
            x["quantity"].alias("quantity"),
            F.regexp_replace(F.trim(x["unit_price"].cast("string")), ",", "").cast("decimal(18,2)").alias("unit_price"),
        ),
    )
    return df.withColumns({
        "estimate_id": F.upper(F.trim(F.col("estimate_id").cast("string"))),
        "claim_no": F.upper(F.trim(F.col("claim_no").cast("string"))),
        "garage_id": F.upper(F.trim(F.col("garage_id").cast("string"))),
        "currency": F.upper(F.trim(F.col("currency").cast("string"))),
        "submitted_at": F.to_timestamp(F.trim(F.col("submitted_at").cast("string"))),
        "line_items": parsed_items,
    })


def quarantine_and_load_estimates(spark):
    """Keep the latest valid revision per estimate and audit every quality rule."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.silver")
    spark.sql("CREATE SCHEMA IF NOT EXISTS kavach_exam.quarantine")
    import os
    run_id = os.environ.get("DELIVERY_RUN_ID", "estimates-manual")
    run_at = datetime.fromisoformat(os.environ.get("DELIVERY_RUN_AT", "1900-01-01 00:00:00"))

    raw = spark.table("kavach_exam.bronze.estimate")
    business_columns = [c for c in raw.columns if c not in ("file_path", "ingested_at")]
    raw = raw.withColumn(
        "_raw_record", F.to_json(F.struct(*[F.col(c) for c in business_columns]))
    )
    deduplicated = raw.dropDuplicates(["_raw_record"])
    standardized = standardize_estimates(deduplicated)

    valid_claims = spark.table("kavach_exam.silver.claims").select("claim_no").distinct()
    valid_garages = spark.table("kavach_exam.silver.garages").select("garage_id").distinct()
    checked = (
        standardized.alias("e")
        .join(valid_claims.alias("c").withColumn("_claim_match", F.lit(True)), "claim_no", "left")
        .join(valid_garages.alias("g").withColumn("_garage_match", F.lit(True)), "garage_id", "left")
        .select("e.*", "_claim_match", "_garage_match")
    )
    invalid_items = F.coalesce(
        F.exists(
            F.col("line_items"),
            lambda x: x["quantity"].isNull()
            | (x["quantity"] <= 0)
            | x["unit_price"].isNull()
            | (x["unit_price"] < 0),
        ),
        F.lit(False),
    )
    invalid_quantity = F.coalesce(
        F.exists(
            F.col("line_items"), lambda x: x["quantity"].isNull() | (x["quantity"] <= 0)
        ),
        F.lit(False),
    )
    invalid_price = F.coalesce(
        F.exists(
            F.col("line_items"),
            lambda x: x["unit_price"].isNull() | (x["unit_price"] < 0)
        ),
        F.lit(False),
    )
    valid_item_count = F.coalesce(
        F.size(F.filter(
            F.col("line_items"),
            lambda x: x["quantity"].isNotNull()
            & (x["quantity"] > 0)
            & x["unit_price"].isNotNull()
            & (x["unit_price"] >= 0),
        )),
        F.lit(0),
    )
    no_valid_items = valid_item_count == 0
    invalid_id = F.col("_corrupt_record").isNotNull() | F.col("estimate_id").isNull() | (F.col("estimate_id") == "")
    invalid_claim = F.col("_corrupt_record").isNull() & (
        F.col("claim_no").isNull() | (F.col("claim_no") == "") | F.col("_claim_match").isNull()
    )
    invalid_garage = F.col("_corrupt_record").isNull() & (
        F.col("garage_id").isNull() | (F.col("garage_id") == "") | F.col("_garage_match").isNull()
    )

    rejected = (
        checked.filter(invalid_id | invalid_claim | invalid_garage | invalid_items | no_valid_items)
        .withColumn(
            "_quarantine_reason",
            F.concat_ws(
                "; ",
                F.when(F.col("_corrupt_record").isNotNull(), F.lit("SOURCE_JSON")),
                F.when(invalid_id, F.lit("ESTIMATE_ID")),
                F.when(invalid_claim, F.lit("CLAIM_REFERENCE")),
                F.when(invalid_garage, F.lit("GARAGE_REFERENCE")),
                F.when(invalid_quantity, F.lit("LINE_ITEM_QUANTITY")),
                F.when(invalid_price, F.lit("LINE_ITEM_PRICE")),
                F.when(no_valid_items, F.lit("NO_VALID_LINE_ITEMS")),
            ),
        )
        .withColumn("_source_file", F.coalesce(F.col("file_path"), F.lit("unknown")))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_quarantined_at", F.lit(run_at))
    )
    valid_versions = checked.filter(
        ~invalid_id & ~invalid_claim & ~invalid_garage & ~invalid_items & ~no_valid_items
    )
    latest_window = Window.partitionBy("estimate_id").orderBy(
        F.coalesce(F.col("revision_no"), F.lit(0)).desc(),
        F.coalesce(F.col("submitted_at"), F.col("ingested_at")).desc(),
        F.col("ingested_at").desc(),
        F.col("_raw_record").desc(),
    )
    latest = (
        valid_versions.withColumn("_version_rank", F.row_number().over(latest_window))
        .filter(F.col("_version_rank") == 1)
    )
    silver = latest.select(
        "estimate_id", "claim_no", "revision_no", "submitted_at", "currency", "gst_pct",
        "line_items", "garage_id",
    )

    silver.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(SILVER_TABLE)
    rejected.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(QUARANTINE_TABLE)

    rules = {
        "SOURCE_JSON": (F.lit(True), "Malformed JSON is quarantined."),
        "ESTIMATE_ID": (F.col("estimate_id").isNotNull(), "Missing estimate IDs are quarantined."),
        "CLAIM_REFERENCE": (F.lit(True), "Missing/unmatched claim IDs are quarantined."),
        "GARAGE_REFERENCE": (F.lit(True), "Missing/unmatched garage IDs are quarantined."),
        "LINE_ITEM_QUANTITY": (F.lit(True), "Estimates with non-positive quantities are quarantined."),
        "LINE_ITEM_PRICE": (F.lit(True), "Estimates with negative/unparseable prices are quarantined."),
        "NO_VALID_LINE_ITEMS": (F.lit(True), "Estimates without valid line items are quarantined."),
    }
    audit_rows = []
    silver_rows = silver.count()
    for rule, (passed_expression, handling) in rules.items():
        audit_rows.append((
            run_id, run_at, rule, handling, passed_count := silver.filter(passed_expression).count(),
            0, rejected.filter(F.col("_quarantine_reason").contains(rule)).count(),
        ))
    audit_df = spark.createDataFrame(
        audit_rows,
        "run_id string, run_at timestamp, rule string, handling string, passed_count long, flagged_count long, rejected_count long",
    )
    audit_df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(AUDIT_TABLE)

    return {
        "run_id": run_id,
        "source_count": raw.count(),
        "silver_count": silver_rows,
        "quarantine_count": rejected.count(),
        "superseded_versions": valid_versions.count() - latest.count(),
    }


# --- execute ---
results = quarantine_and_load_estimates(spark)
print(results)
display(spark.table(AUDIT_TABLE).filter(F.col("run_id") == results["run_id"]).orderBy("rule"))
print("Current-run quarantine by reason:")
display(
    spark.table(QUARANTINE_TABLE)
    .filter(F.col("_run_id") == results["run_id"])
    .groupBy("_quarantine_reason")
    .count()
    .orderBy(F.desc("count"))
)