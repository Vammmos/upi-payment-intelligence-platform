# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import re
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "upi_project"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"
AUDIT = f"{CATALOG}.audit"

dbutils.widgets.text("batch_id", "initial_20261223")
BATCH = dbutils.widgets.get("batch_id")
if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", BATCH):
    raise ValueError("Invalid batch ID")
spark.conf.set("spark.sql.session.timeZone", "UTC")
RUN_TIME = datetime.now(timezone.utc)

# Bronze must have completed all four tables.
batch_audit = (
    spark.table(f"{AUDIT}.batch_ingestion")
    .where((F.col("batch_id") == BATCH) & (F.col("status") == "SUCCEEDED"))
    .collect()
)
if len(batch_audit) != 1:
    raise RuntimeError("Run a successful Bronze batch first.")
bronze_counts = {s: batch_audit[0][f"{s}_rows"] for s in ("app", "bank", "merchant")}
bronze_counts["refunds"] = batch_audit[0]["refund_rows"]

# COMMAND ----------

# Business keys and expected source columns.
# A merchant event ID is NOT the same as a transaction ID: multiple real
# merchant events may legitimately refer to one payment.
CONFIG = {
    "app": {
        "table": "app_transactions", "key": "transaction_id",
        "cols": "transaction_id customer_id transaction_type bank_id merchant_id amount_paise currency app_status failure_reason initiated_at updated_at".split(),
        "amounts": ["amount_paise"], "times": ["initiated_at", "updated_at"],
        "upper": ["transaction_type", "currency", "app_status", "failure_reason"],
    },
    "bank": {
        "table": "bank_transactions", "key": "transaction_id",
        "cols": "transaction_id bank_event_id bank_id debit_status debited_amount_paise beneficiary_status reversal_status reversal_amount_paise reversed_at updated_at".split(),
        "amounts": ["debited_amount_paise", "reversal_amount_paise"], "times": ["reversed_at", "updated_at"],
        "upper": ["debit_status", "beneficiary_status", "reversal_status"],
    },
    "merchant": {
        "table": "merchant_transactions", "key": "merchant_event_id",
        "cols": "merchant_event_id transaction_id merchant_id amount_paise confirmation_status confirmed_at updated_at".split(),
        "amounts": ["amount_paise"], "times": ["confirmed_at", "updated_at"], "upper": ["confirmation_status"],
    },
    "refunds": {
        "table": "refund_transactions", "key": "refund_id",
        "cols": "refund_id transaction_id refund_type requested_amount_paise refunded_amount_paise refund_status requested_at completed_at updated_at".split(),
        "amounts": ["requested_amount_paise", "refunded_amount_paise"],
        "times": ["requested_at", "completed_at", "updated_at"], "upper": ["refund_type", "refund_status"],
    },
}
META = ["raw_payload", "source_system", "source_file", "source_file_name",
        "source_file_modified_at", "batch_id", "ingestion_timestamp"]

def col(name):
    return F.col(name)

def required(*names):
    return [(f"MISSING_{name.upper()}", col(name).isNotNull()) for name in names]

def quality_rules(source):
    rules = required(CONFIG[source]["key"], "updated_at")
    if source == "app":
        rules += required("customer_id", "bank_id", "initiated_at", "amount_paise")
        rules += [
            ("BAD_TRANSACTION_TYPE", col("transaction_type").isin("P2P", "P2M")),
            ("BAD_CURRENCY", col("currency") == "INR"),
            ("BAD_APP_STATUS", col("app_status").isin("SUCCESS", "FAILED", "PENDING")),
            ("BAD_AMOUNT", col("amount_paise") > 0),
            ("MISSING_MERCHANT", (col("transaction_type") != "P2M") | col("merchant_id").isNotNull()),
            ("BAD_APP_TIME_ORDER", col("updated_at") >= col("initiated_at")),
        ]
    elif source == "bank":
        rules += required("bank_event_id", "bank_id", "debited_amount_paise", "reversal_amount_paise")
        rules += [
            ("BAD_DEBIT_STATUS", col("debit_status").isin("DEBITED", "NOT_DEBITED")),
            ("BAD_BENEFICIARY_STATUS", col("beneficiary_status").isin("CREDITED", "NOT_CREDITED", "NOT_APPLICABLE")),
            ("BAD_REVERSAL_STATUS", col("reversal_status").isin("COMPLETED", "PENDING", "NOT_REQUIRED")),
            ("BAD_DEBIT_AMOUNT", ((col("debit_status") == "DEBITED") & (col("debited_amount_paise") > 0)) |
                                 ((col("debit_status") == "NOT_DEBITED") & (col("debited_amount_paise") == 0))),
            ("BAD_REVERSAL_AMOUNT", (col("reversal_amount_paise") >= 0) & (col("reversal_amount_paise") <= col("debited_amount_paise"))),
            ("BAD_REVERSAL_COMPLETION", (col("reversal_status") != "COMPLETED") |
                                       ((col("reversal_amount_paise") > 0) & col("reversed_at").isNotNull())),
            ("BAD_REVERSAL_TIME_ORDER", col("reversed_at").isNull() | (col("reversed_at") <= col("updated_at"))),
        ]
    elif source == "merchant":
        rules += required("transaction_id", "merchant_id", "amount_paise", "confirmed_at")
        rules += [
            ("BAD_MERCHANT_STATUS", col("confirmation_status").isin("CONFIRMED")),
            ("BAD_AMOUNT", col("amount_paise") > 0),
            ("BAD_MERCHANT_TIME_ORDER", col("confirmed_at") <= col("updated_at")),
        ]
    else:
        rules += required("transaction_id", "requested_at", "requested_amount_paise", "refunded_amount_paise")
        rules += [
            ("BAD_REFUND_TYPE", col("refund_type") == "MERCHANT_REFUND"),
            ("BAD_REFUND_STATUS", col("refund_status").isin("COMPLETED", "PENDING", "FAILED")),
            ("BAD_REFUND_AMOUNT", (col("requested_amount_paise") > 0) & (col("refunded_amount_paise") >= 0) &
                                  (col("refunded_amount_paise") <= col("requested_amount_paise"))),
            ("BAD_REFUND_COMPLETION", (col("refund_status") != "COMPLETED") |
                                      ((col("refunded_amount_paise") > 0) & col("completed_at").isNotNull())),
            ("BAD_REFUND_TIME_ORDER", (col("requested_at") <= col("updated_at")) &
                                      (col("completed_at").isNull() |
                                      ((col("completed_at") >= col("requested_at")) & (col("completed_at") <= col("updated_at"))))),
        ]
    return rules

# COMMAND ----------

def normalize(raw, source):
    cfg = CONFIG[source]
    df = raw.select(*cfg["cols"], *META)
    # Blank text becomes null. IDs are trimmed but not reformatted.
    for name in cfg["cols"]:
        df = df.withColumn(name, F.when(F.trim(col(name)) != "", F.trim(col(name))))
    for name in cfg["upper"]:
        df = df.withColumn(name, F.upper(col(name)))
    # Capture conversion failures before replacing original strings.
    conversion_rules = []
    for name, dtype in [(n, "BIGINT") for n in cfg["amounts"]] + [(n, "TIMESTAMP") for n in cfg["times"]]:
        parsed = F.expr(f"try_cast(`{name}` AS {dtype})")
        flag = f"_invalid_{name}"
        df = df.withColumn(flag, col(name).isNotNull() & parsed.isNull()).withColumn(name, parsed)
        conversion_rules.append((f"INVALID_{name.upper()}", ~col(flag)))
    checks = conversion_rules + quality_rules(source)
    reasons = [F.when(~F.coalesce(condition, F.lit(False)), F.lit(label)) for label, condition in checks]
    return df.withColumn("dq_reason", F.concat_ws("|", *reasons)).select(*cfg["cols"], *META, "dq_reason")

def reject(df, key, reason=None):
    return df.select(
        "source_system", "batch_id", col(key).alias("record_key"),
        "raw_payload", "source_file", "ingestion_timestamp",
        (F.lit(reason) if reason else col("dq_reason")).alias("dq_reason"),
        F.lit(RUN_TIME).cast("timestamp").alias("rejected_at"),
    )

def replace_scope(df, table, predicate, count=None):
    if not spark.catalog.tableExists(table):
        df.write.format("delta").mode("append").saveAsTable(table)
    elif count == 0:
        # Empty quarantine scope: explicitly remove any previous rejection rows for this scope.
        spark.sql(f"DELETE FROM {table} WHERE {predicate}")
    else:
        (df.write.format("delta").mode("overwrite")
         .option("replaceWhere", predicate).saveAsTable(table))

def log_run(status, error=None):
    df = spark.createDataFrame([(BATCH, status, error, RUN_TIME, datetime.now(timezone.utc))],
          "batch_id string, status string, error_type string, started_at timestamp, updated_at timestamp")
    replace_scope(df, f"{AUDIT}.silver_batch_runs", f"batch_id = '{BATCH}'")

# COMMAND ----------

def process_source(source):
    cfg = CONFIG[source]
    key = cfg["key"]
    target = f"{SILVER}.{cfg['table']}"
    raw = spark.table(f"{BRONZE}.{cfg['table']}").where(col("batch_id") == BATCH)
    raw_count = raw.count()
    if raw_count != bronze_counts[source]:
        raise RuntimeError(f"Bronze audit count does not match {source} data")
    checked = normalize(raw, source)
    invalid = checked.where(col("dq_reason") != "")
    bad_count = invalid.count()
    good = checked.where(col("dq_reason") == "").drop("dq_reason")
    # Hash normalized business fields only; metadata must not create a false conflict.
    good = good.withColumn("record_hash", F.sha2(F.to_json(F.struct(*[col(c) for c in cfg["cols"]]),
                                                         options={"ignoreNullFields": "false"}), 256))
    # Same key and same source version, but different business payload: quarantine
    # the entire key for this batch, rather than silently selecting a financial record.
    conflict_keys = (good.groupBy(key, "updated_at").agg(F.countDistinct("record_hash").alias("variants"))
                     .where(col("variants") > 1).select(key).distinct())
    conflicts = good.join(conflict_keys, key, "inner")
    conflict_count = conflicts.count()
    clean = good.join(conflict_keys, key, "left_anti")
    # Exact normalized duplicates within this batch; retain multiplicity.
    same_version = Window.partitionBy(key, "updated_at", "record_hash")
    ordered = same_version.orderBy(col("source_file"), col("raw_payload"), col("ingestion_timestamp"))
    unique_versions = (clean.withColumn("source_record_count", F.count("*").over(same_version))
                       .withColumn("_rn", F.row_number().over(ordered)).where(col("_rn") == 1).drop("_rn")
                       .withColumn("duplicate_record_count", col("source_record_count") - F.lit(1)))
    version_count = unique_versions.count()
    duplicate_count = raw_count - bad_count - conflict_count - version_count
    latest = (unique_versions.withColumn("_rn", F.row_number().over(Window.partitionBy(key).orderBy(col("updated_at").desc())))
              .where(col("_rn") == 1).drop("_rn")
              .withColumn("silver_processed_at", F.lit(RUN_TIME).cast("timestamp"))
              .withColumn("duplicate_evidence_batch_id", F.lit(BATCH)))
    latest_count = latest.count()
    superseded_count = version_count - latest_count
    rejects = reject(invalid, key).unionByName(reject(conflicts, key, "CONFLICTING_SOURCE_VERSION"))
    equal_version_conflicts = 0
    if spark.catalog.tableExists(target):
        previous = spark.table(target).select(key, col("updated_at").alias("_old_time"), col("record_hash").alias("_old_hash"))
        different = (latest.join(previous, key, "inner")
                     .where((col("updated_at") == col("_old_time")) & (col("record_hash") != col("_old_hash"))))
        equal_version_conflicts = different.count()
        rejects = rejects.unionByName(reject(different, key, "CONFLICT_WITH_EXISTING_VERSION"))
    rejected_total = bad_count + conflict_count + equal_version_conflicts
    # Write quarantine before MERGE so conflict detection uses the pre-merge target.
    replace_scope(rejects, f"{SILVER}.quarantine",
                  f"batch_id = '{BATCH}' AND source_system = '{source}'", rejected_total)
    # At most one candidate per target key. A conflict with the existing version
    # is a no-op in MERGE and has already been quarantined.
    if not spark.catalog.tableExists(target):
        latest.write.format("delta").mode("append").saveAsTable(target)
    else:
        view = f"silver_stage_{source}"
        latest.createOrReplaceTempView(view)
        spark.sql(f"""
            MERGE INTO {target} AS t
            USING {view} AS s
            ON t.{key} = s.{key}
            WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
            WHEN MATCHED AND s.updated_at = t.updated_at
                AND s.record_hash = t.record_hash
                AND s.duplicate_record_count > t.duplicate_record_count
              THEN UPDATE SET
                t.duplicate_record_count = s.duplicate_record_count,
                t.source_record_count = s.source_record_count,
                t.duplicate_evidence_batch_id = s.duplicate_evidence_batch_id
            WHEN NOT MATCHED THEN INSERT *
        """)
    candidates = latest_count - equal_version_conflicts
    assert raw_count == bad_count + conflict_count + duplicate_count + superseded_count + equal_version_conflicts + candidates
    total = spark.table(target).count()
    metrics = (BATCH, source, raw_count, bad_count, conflict_count, equal_version_conflicts,
               duplicate_count, superseded_count, candidates, total, RUN_TIME)
    quality = spark.createDataFrame([metrics], """
        batch_id string, source_system string, raw_rows long, invalid_rows long,
        conflicting_rows long, existing_version_conflicts long, duplicate_rows_removed long,
        superseded_versions long, accepted_candidates long, target_total_rows long, processed_at timestamp
    """)
    replace_scope(quality, f"{AUDIT}.silver_batch_quality",
                  f"batch_id = '{BATCH}' AND source_system = '{source}'")
    print(f"{source}: raw={raw_count}, duplicate rows={duplicate_count}, rejected={rejected_total}, target total={total}")
    return rejected_total

# COMMAND ----------

log_run("RUNNING")
try:
    rejected = sum(process_source(source) for source in CONFIG)
    final_status = "SUCCEEDED_WITH_REJECTS" if rejected else "SUCCEEDED"
    log_run(final_status)
    print(f"Silver batch {BATCH}: {final_status}")
except Exception as exc:
    try:
        log_run("FAILED", type(exc).__name__)
    except Exception as audit_exc:
        print("Could not update Silver audit:", type(audit_exc).__name__)
    raise

# COMMAND ----------

display(spark.table(f"{AUDIT}.silver_batch_quality").where(col("batch_id") == BATCH))
display(spark.table(f"{AUDIT}.silver_batch_runs").where(col("batch_id") == BATCH))
display(spark.table(f"{SILVER}.quarantine").where(col("batch_id") == BATCH))
display(spark.table(f"{SILVER}.merchant_transactions").where(col("duplicate_record_count") > 0))
