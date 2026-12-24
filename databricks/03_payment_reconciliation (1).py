# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import re
from datetime import date, datetime, timezone
from pyspark.sql import functions as F

CATALOG = "upi_project"
SILVER = f"{CATALOG}.silver"
AUDIT = f"{CATALOG}.audit"
PAYMENT_TABLE = f"{SILVER}.payment_reconciliation"
REFUND_TABLE = f"{SILVER}.refund_reconciliation"
RUN_TABLE = f"{AUDIT}.reconciliation_runs"
RULE_VERSION = "RBI_2019_09_20_DEMO_V1"

dbutils.widgets.text("batch_id", "initial_20261223")
dbutils.widgets.text("as_of_date", "2026-12-23")
dbutils.widgets.text("merchant_refund_sla_days", "7")
BATCH = dbutils.widgets.get("batch_id")
AS_OF = date.fromisoformat(dbutils.widgets.get("as_of_date"))
REFUND_SLA = int(dbutils.widgets.get("merchant_refund_sla_days"))
if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", BATCH):
    raise ValueError("Invalid batch ID")
if not 1 <= REFUND_SLA <= 365:
    raise ValueError("Merchant refund SLA must be 1–365 calendar days")
RUN_TIME = datetime.now(timezone.utc)
spark.conf.set("spark.sql.session.timeZone", "UTC")
D = F.lit(AS_OF).cast("date")

def c(name):
    return F.col(name)

def yes(condition):
    return F.coalesce(condition, F.lit(False))

def ist_date(name):
    return F.to_date(F.from_utc_timestamp(c(name), "Asia/Kolkata"))

def nflag(condition, label):
    return F.when(yes(condition), F.lit(label))

def long_zero(name):
    return F.coalesce(c(name), F.lit(0).cast("long"))

# Run only after all currently applied Silver batches have completed without
# rejections. A partially failed batch may have written some current-state tables.
silver_runs = spark.table(f"{AUDIT}.silver_batch_runs")
if silver_runs.where(c("status") != "SUCCEEDED").limit(1).count():
    raise RuntimeError("Resolve incomplete or rejected Silver batches before financial reconciliation.")
if silver_runs.where((c("batch_id") == BATCH) & (c("status") == "SUCCEEDED")).count() != 1:
    raise RuntimeError("The selected batch must have a successful Silver audit record.")
# The batch ID identifies the run context, not a filter on current-state Silver tables.
# This is not a historical time-travel engine; run with an as-of date that includes all Silver updates.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read Silver and validate its grains

# COMMAND ----------

app = spark.table(f"{SILVER}.app_transactions")
bank = spark.table(f"{SILVER}.bank_transactions")
merchant = spark.table(f"{SILVER}.merchant_transactions")
refunds = spark.table(f"{SILVER}.refund_transactions")

for name, df, key in [
    ("app", app, "transaction_id"), ("bank", bank, "transaction_id"),
    ("merchant", merchant, "merchant_event_id"), ("refunds", refunds, "refund_id")
]:
    if df.where(c(key).isNull() | c("transaction_id").isNull() | c("updated_at").isNull()).limit(1).count():
        raise RuntimeError(f"{name}: missing required identifiers or update timestamp in Silver")
    if df.groupBy(key).count().where(c("count") > 1).limit(1).count():
        raise RuntimeError(f"{name}: duplicate Silver business key {key}")
    if df.where(ist_date("updated_at") > D).limit(1).count():
        raise RuntimeError(f"{name}: Silver contains updates after as_of_date; cannot reconstruct historical state")
    print(f"{name}: {df.count():,} current-state rows")

# Rename columns before joins; retain statuses and traceable source identifiers.
a = app.select(
    "transaction_id", "customer_id", "transaction_type", "currency", "app_status",
    "failure_reason", "initiated_at",
    c("bank_id").alias("app_bank_id"), c("merchant_id").alias("app_merchant_id"),
    c("amount_paise").alias("app_amount_paise"), c("updated_at").alias("app_updated_at"),
    c("duplicate_record_count").alias("app_duplicate_records"),
    F.lit(True).alias("has_app")
)
b = bank.select(
    "transaction_id", "bank_event_id", "debit_status", "beneficiary_status",
    "reversal_status", "debited_amount_paise", "reversal_amount_paise", "reversed_at",
    c("bank_id").alias("bank_source_id"), c("updated_at").alias("bank_updated_at"),
    c("duplicate_record_count").alias("bank_duplicate_records"),
    F.lit(True).alias("has_bank")
)
# Aggregate merchant events BEFORE joining to avoid fan-out and double counting debits.
m = merchant.groupBy("transaction_id").agg(
    F.count("*").alias("merchant_event_count"),
    F.sum("duplicate_record_count").alias("merchant_duplicate_records"),
    F.max("amount_paise").alias("_single_merchant_amount"),
    F.max("merchant_id").alias("_single_merchant_id"),
    F.max("confirmed_at").alias("merchant_confirmed_at"),
    F.max("updated_at").alias("merchant_updated_at"),
    F.sum(F.when(c("confirmation_status") == "CONFIRMED", 1).otherwise(0)).alias("merchant_confirmed_count"),
)
m = (m.withColumn("merchant_amount_paise", F.when(c("merchant_event_count") == 1, c("_single_merchant_amount")))
      .withColumn("merchant_source_id", F.when(c("merchant_event_count") == 1, c("_single_merchant_id")))
      .drop("_single_merchant_amount", "_single_merchant_id"))

# Full key universe: even records present only in bank, merchant or refunds must be visible.
keys = (app.select("transaction_id").unionByName(bank.select("transaction_id"))
        .unionByName(merchant.select("transaction_id")).unionByName(refunds.select("transaction_id"))
        .distinct())
p = (keys.join(a, "transaction_id", "left").join(b, "transaction_id", "left").join(m, "transaction_id", "left")
     .fillna({"has_app": False, "has_bank": False, "merchant_event_count": 0,
              "merchant_confirmed_count": 0, "merchant_duplicate_records": 0,
              "app_duplicate_records": 0, "bank_duplicate_records": 0})
     .withColumn("bank_id", F.coalesce(c("app_bank_id"), c("bank_source_id")))
     .withColumn("merchant_id", F.coalesce(c("app_merchant_id"), c("merchant_source_id")))
     .withColumn("transaction_date_ist", ist_date("initiated_at"))
     .withColumn("snapshot_date", D))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Detect mismatches and reconstruct the financial state

# COMMAND ----------

p = (p.withColumn("bank_id_mismatch", yes(c("has_app") & c("has_bank") & (c("app_bank_id") != c("bank_source_id"))))
     .withColumn("bank_amount_mismatch", yes(c("has_app") & c("has_bank") &
                    (c("debit_status") == "DEBITED") & (c("app_amount_paise") != c("debited_amount_paise")))))
p = (p.withColumn("merchant_amount_mismatch", yes(c("has_app") & (c("merchant_event_count") == 1) &
                    (c("transaction_type") == "P2M") & (c("app_amount_paise") != c("merchant_amount_paise"))))
     .withColumn("merchant_id_mismatch", yes(c("has_app") & (c("merchant_event_count") == 1) &
                    (c("transaction_type") == "P2M") & (c("app_merchant_id") != c("merchant_source_id"))))
     .withColumn("multiple_merchant_events", c("merchant_event_count") > 1)
     .withColumn("unexpected_merchant_for_p2p", yes((c("transaction_type") == "P2P") & (c("merchant_event_count") > 0)))
     .withColumn("merchant_duplicate_flag", c("merchant_duplicate_records") > 0)
     .withColumn("debit_missing_merchant_confirmation", yes(c("has_app") & c("has_bank") &
                    (c("transaction_type") == "P2M") & (c("debit_status") == "DEBITED") &
                    (c("merchant_confirmed_count") == 0)))
     .withColumn("debit_missing_beneficiary_credit", yes(c("has_app") & c("has_bank") &
                    (c("transaction_type") == "P2P") & (c("debit_status") == "DEBITED") &
                    (c("beneficiary_status") == "NOT_CREDITED")))
     .withColumn("reversal_complete", yes((c("reversal_status") == "COMPLETED") &
                    (c("debited_amount_paise") > 0) & (c("reversal_amount_paise") == c("debited_amount_paise")) &
                    c("reversed_at").isNotNull()))
     .withColumn("bank_reversal_inconsistent", yes(
         ((c("reversal_status") == "COMPLETED") & ~c("reversal_complete")) |
         ((c("reversal_status") == "NOT_REQUIRED") &
          ((c("reversal_amount_paise") > 0) | c("reversed_at").isNotNull())) |
         ((c("reversal_status") == "PENDING") &
          ((c("reversal_amount_paise") == c("debited_amount_paise")) | c("reversed_at").isNotNull())) |
         (c("reversed_at").isNotNull() & c("initiated_at").isNotNull() & (c("reversed_at") < c("initiated_at")))
     )))

p = p.withColumn("critical_mismatch",
    ~c("has_app") | ~c("has_bank") | c("bank_id_mismatch") | c("bank_amount_mismatch") |
    c("merchant_amount_mismatch") | c("merchant_id_mismatch") | c("multiple_merchant_events") |
    c("unexpected_merchant_for_p2p") | c("bank_reversal_inconsistent"))

# Model only clearly identified technical failure cases. Missing or conflicting
# information is sent to manual review, not assigned a compensation automatically.
p = p.withColumn("reversal_eligible_demo", yes(
    ~c("critical_mismatch") &
    (c("app_status") == "FAILED") & (c("failure_reason") == "TECHNICAL_FAILURE") &
    (c("reversal_status").isin("PENDING", "COMPLETED")) &
    (c("debit_missing_beneficiary_credit") | c("debit_missing_merchant_confirmation"))
))

success = yes((c("app_status") == "SUCCESS") & (c("debit_status") == "DEBITED") &
              (c("beneficiary_status") == "CREDITED") & (c("reversal_status") == "NOT_REQUIRED") &
              (c("reversal_amount_paise") == 0) &
              (((c("transaction_type") == "P2P") & (c("merchant_event_count") == 0)) |
               ((c("transaction_type") == "P2M") & (c("merchant_event_count") == 1) & (c("merchant_confirmed_count") == 1))))
no_debit = yes((c("debit_status") == "NOT_DEBITED") & (c("debited_amount_paise") == 0) &
               (c("beneficiary_status") == "NOT_APPLICABLE") & (c("reversal_status") == "NOT_REQUIRED") &
               (c("merchant_event_count") == 0))

p = p.withColumn("payment_state",
    F.when(~c("has_app") & ~c("has_bank"), "MISSING_APP_AND_BANK")
     .when(~c("has_app"), "MISSING_APP_RECORD")
     .when(~c("has_bank"), "MISSING_BANK_RECORD")
     .when(c("bank_id_mismatch") | c("merchant_id_mismatch"), "IDENTIFIER_MISMATCH")
     .when(c("bank_amount_mismatch") | c("merchant_amount_mismatch"), "AMOUNT_MISMATCH")
     .when(c("multiple_merchant_events"), "MULTIPLE_MERCHANT_EVENTS_REVIEW")
     .when(c("unexpected_merchant_for_p2p") | c("bank_reversal_inconsistent"), "STATUS_CONFLICT_REVIEW")
     .when(c("reversal_eligible_demo") & c("reversal_complete"), "REVERSAL_COMPLETED")
     .when(c("reversal_eligible_demo"), "REVERSAL_OUTSTANDING")
     .when(success, "RECONCILED_SUCCESS")
     .when(no_debit & (c("app_status") == "FAILED"), "FAILED_NO_DEBIT")
     .when(no_debit & (c("app_status") == "PENDING"), "PENDING_NO_DEBIT")
     .otherwise("STATUS_CONFLICT_REVIEW")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Failed-payment reversal deadline and estimated compensation
# MAGIC T is the transaction calendar date in India. A completed reversal on the deadline is on time.
# MAGIC An open case is evaluated at the end of the selected as-of date. Estimated compensation is not an actual payout.

# COMMAND ----------

p = (p.withColumn("reversal_deadline_days",
       F.when(c("reversal_eligible_demo") & (c("transaction_type") == "P2P"), F.lit(1))
        .when(c("reversal_eligible_demo") & (c("transaction_type") == "P2M"), F.lit(5)))
     .withColumn("reversal_due_date", F.date_add(c("transaction_date_ist"), c("reversal_deadline_days")))
     .withColumn("reversed_date_ist", ist_date("reversed_at"))
     .withColumn("reversal_evaluation_date",
          F.when(c("reversal_eligible_demo"), F.when(c("reversal_complete"), c("reversed_date_ist")).otherwise(D)))
     .withColumn("reversal_delay_days", F.when(c("reversal_eligible_demo"),
          F.greatest(F.datediff(c("reversal_evaluation_date"), c("reversal_due_date")), F.lit(0))))
     .withColumn("reversal_outstanding_paise", F.when(c("reversal_eligible_demo"),
          F.greatest(c("debited_amount_paise") - c("reversal_amount_paise"), F.lit(0))).otherwise(F.lit(0)).cast("long"))
     .withColumn("estimated_compensation_paise", F.when(c("reversal_eligible_demo"),
          c("reversal_delay_days").cast("long") * F.lit(10000)).otherwise(F.lit(0)).cast("long"))
     .withColumn("reversal_sla_status",
          F.when(~c("reversal_eligible_demo") &
              (c("debit_missing_beneficiary_credit") | c("debit_missing_merchant_confirmation")), "REVIEW_REQUIRED")
           .when(~c("reversal_eligible_demo"), "NOT_APPLICABLE")
           .when(c("reversal_complete") & (c("reversal_delay_days") == 0), "REVERSED_ON_TIME")
           .when(c("reversal_complete"), "REVERSED_LATE")
           .when(c("reversal_delay_days") > 0, "OPEN_OVERDUE")
           .otherwise("OPEN_WITHIN_SLA"))
     .withColumn("reversal_rule_version", F.lit(RULE_VERSION)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Ordinary merchant refunds (separate SLA)
# MAGIC Grain: one row per refund ID per snapshot. Aggregate to transaction grain only after evaluation.

# COMMAND ----------

refund_total = refunds.groupBy("transaction_id").agg(
    F.sum("requested_amount_paise").alias("_total_requested"),
    F.sum("refunded_amount_paise").alias("_total_refunded")
)
r = (refunds.select("refund_id", "transaction_id", "refund_type", "refund_status",
                    "requested_amount_paise", "refunded_amount_paise", "requested_at", "completed_at",
                    c("updated_at").alias("refund_updated_at"), c("duplicate_record_count").alias("refund_duplicate_records"))
     .join(p.select("transaction_id", "transaction_type", "payment_state", "app_amount_paise", "bank_id", "merchant_id"), "transaction_id", "left")
     .join(refund_total, "transaction_id", "left")
     .withColumn("snapshot_date", D)
     .withColumn("refund_sla_days", F.lit(REFUND_SLA))
     .withColumn("refund_requested_date_ist", ist_date("requested_at"))
     .withColumn("refund_completed_date_ist", ist_date("completed_at"))
     .withColumn("refund_due_date", F.date_add(c("refund_requested_date_ist"), REFUND_SLA))
     .withColumn("refund_outstanding_paise", F.greatest(c("requested_amount_paise") - c("refunded_amount_paise"), F.lit(0)).cast("long"))
     .withColumn("refund_complete", yes((c("refund_status") == "COMPLETED") &
                     (c("refund_outstanding_paise") == 0) & c("completed_at").isNotNull()))
     .withColumn("refund_delay_days", F.greatest(
          F.datediff(F.when(c("refund_complete"), c("refund_completed_date_ist")).otherwise(D), c("refund_due_date")), F.lit(0)))
     .withColumn("refund_sla_status",
          F.when(c("refund_complete") & (c("refund_delay_days") == 0), "REFUNDED_ON_TIME")
           .when(c("refund_complete"), "REFUNDED_LATE")
           .when(c("refund_delay_days") > 0, "OPEN_OVERDUE")
           .otherwise("OPEN_WITHIN_SLA"))
     .withColumn("refund_payment_review", ~yes((c("payment_state") == "RECONCILED_SUCCESS") & (c("transaction_type") == "P2M")))
     .withColumn("refund_amount_review", yes(c("app_amount_paise").isNull() |
          (c("_total_requested") > c("app_amount_paise")) | (c("_total_refunded") > c("app_amount_paise"))))
     .withColumn("refund_status_review", yes(((c("refund_status") == "COMPLETED") & ~c("refund_complete")) |
          ((c("refund_status") != "COMPLETED") & ((c("refund_outstanding_paise") == 0) | c("completed_at").isNotNull()))))
     .withColumn("refund_review_required", c("refund_payment_review") | c("refund_amount_review") | c("refund_status_review"))
     .drop("_total_requested", "_total_refunded"))

# Aggregate at transaction grain. Never join the unaggregated refund data to p.
rs = r.groupBy("transaction_id").agg(
    F.count("*").alias("refund_count"),
    F.sum("requested_amount_paise").alias("total_refund_requested_paise"),
    F.sum("refunded_amount_paise").alias("total_refunded_paise"),
    F.sum("refund_outstanding_paise").alias("total_refund_outstanding_paise"),
    F.sum(F.when(c("refund_sla_status") == "OPEN_OVERDUE", 1).otherwise(0)).alias("overdue_refund_count"),
    F.sum(F.when(c("refund_sla_status") == "REFUNDED_LATE", 1).otherwise(0)).alias("late_refund_count"),
    F.sum(F.when(~c("refund_complete"), 1).otherwise(0)).alias("open_refund_count"),
    F.sum(F.when(c("refund_review_required"), 1).otherwise(0)).alias("refund_review_count"),
    F.sum("refund_duplicate_records").alias("refund_duplicate_records"),
)

p = p.join(rs, "transaction_id", "left")
for name in ["refund_count", "total_refund_requested_paise", "total_refunded_paise",
             "total_refund_outstanding_paise", "overdue_refund_count", "late_refund_count",
             "open_refund_count", "refund_review_count", "refund_duplicate_records"]:
    p = p.withColumn(name, long_zero(name))
p = p.withColumn("merchant_refund_state",
    F.when(c("refund_count") == 0, "NO_REFUND")
     .when(c("overdue_refund_count") > 0, "REFUND_OVERDUE")
     .when(c("open_refund_count") > 0, "REFUND_OPEN")
     .when(c("late_refund_count") > 0, "REFUND_COMPLETED_LATE")
     .otherwise("REFUND_COMPLETED"))

p = p.withColumn("reconciliation_classification",
    F.when((c("payment_state") == "RECONCILED_SUCCESS") &
           ((c("merchant_duplicate_records") + c("app_duplicate_records") + c("bank_duplicate_records")) > 0),
           "DUPLICATE_SOURCE_RECORD")
     .otherwise(c("payment_state")))
p = p.withColumn("review_flags", F.concat_ws("|",
    nflag(~c("has_app"), "MISSING_APP"),
    nflag(~c("has_bank"), "MISSING_BANK"),
    nflag(c("bank_id_mismatch"), "BANK_ID_MISMATCH"),
    nflag(c("bank_amount_mismatch"), "BANK_AMOUNT_MISMATCH"),
    nflag(c("merchant_id_mismatch"), "MERCHANT_ID_MISMATCH"),
    nflag(c("merchant_amount_mismatch"), "MERCHANT_AMOUNT_MISMATCH"),
    nflag(c("multiple_merchant_events"), "MULTIPLE_MERCHANT_EVENTS"),
    nflag(c("unexpected_merchant_for_p2p"), "UNEXPECTED_MERCHANT_FOR_P2P"),
    nflag(c("merchant_duplicate_flag"), "DUPLICATE_MERCHANT_RECORD"),
    nflag(c("app_duplicate_records") > 0, "DUPLICATE_APP_RECORD"),
    nflag(c("bank_duplicate_records") > 0, "DUPLICATE_BANK_RECORD"),
    nflag(c("refund_duplicate_records") > 0, "DUPLICATE_REFUND_RECORD"),
    nflag(c("debit_missing_merchant_confirmation"), "DEBIT_NO_MERCHANT_CONFIRMATION"),
    nflag(c("debit_missing_beneficiary_credit"), "DEBIT_NO_BENEFICIARY_CREDIT"),
    nflag(c("bank_reversal_inconsistent"), "REVERSAL_STATUS_CONFLICT"),
    nflag(c("payment_state") == "STATUS_CONFLICT_REVIEW", "PAYMENT_STATUS_CONFLICT"),
    nflag(c("reversal_sla_status") == "OPEN_OVERDUE", "REVERSAL_OVERDUE"),
    nflag(c("reversal_sla_status") == "REVERSED_LATE", "LATE_REVERSAL"),
    nflag(c("overdue_refund_count") > 0, "REFUND_OVERDUE"),
    nflag(c("refund_review_count") > 0, "REFUND_REVIEW")
))

p = (p.withColumn("recon_batch_id", F.lit(BATCH))
     .withColumn("refund_policy_days", F.lit(REFUND_SLA))
     .withColumn("reconciled_at", F.lit(RUN_TIME).cast("timestamp")))
r = (r.withColumn("recon_batch_id", F.lit(BATCH))
     .withColumn("reconciled_at", F.lit(RUN_TIME).cast("timestamp")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Quality assertions and snapshot persistence
# MAGIC Each date has one current snapshot. Rerunning that date replaces that snapshot, not other dates.
# MAGIC A batch audit prevents successful-looking partial multi-table writes.

# COMMAND ----------

PREDICATE = f"snapshot_date = DATE '{AS_OF.isoformat()}'"

def write_snapshot(df, table, count=None):
    if not spark.catalog.tableExists(table):
        df.write.format("delta").mode("append").saveAsTable(table)
    elif count == 0:
        spark.sql(f"DELETE FROM {table} WHERE {PREDICATE}")
    else:
        (df.write.format("delta").mode("overwrite").option("replaceWhere", PREDICATE).saveAsTable(table))

def log_run(status, payment_rows=None, refund_rows=None, compensation=None, error=None):
    entry = spark.createDataFrame([(
        AS_OF, BATCH, RULE_VERSION, REFUND_SLA, status, payment_rows, refund_rows,
        compensation, error, RUN_TIME, datetime.now(timezone.utc)
    )], """snapshot_date date, recon_batch_id string, reversal_rule_version string, merchant_refund_sla_days int,
        status string, payment_rows long, refund_rows long, estimated_compensation_paise long,
        error_type string, started_at timestamp, updated_at timestamp""")
    write_snapshot(entry, RUN_TABLE)

log_run("RUNNING")
try:
    payment_count = p.count()
    refund_count = r.count()
    if payment_count != keys.count() or p.groupBy("transaction_id").count().where(c("count") > 1).limit(1).count():
        raise RuntimeError("Payment reconciliation grain violated")
    if refund_count != refunds.count() or r.groupBy("refund_id").count().where(c("count") > 1).limit(1).count():
        raise RuntimeError("Refund reconciliation grain violated")
    if p.where((c("reversal_outstanding_paise") < 0) | (c("estimated_compensation_paise") < 0) |
               (~c("reversal_eligible_demo") & (c("estimated_compensation_paise") > 0))).limit(1).count():
        raise RuntimeError("Invalid reversal calculations")
    # Compare the payment-level refund summary to the detail refund grain.
    detail_totals = r.agg(F.coalesce(F.sum("refunded_amount_paise"), F.lit(0)).alias("paid"),
                         F.coalesce(F.sum("refund_outstanding_paise"), F.lit(0)).alias("open")).first()
    payment_totals = p.agg(F.coalesce(F.sum("total_refunded_paise"), F.lit(0)).alias("paid"),
                          F.coalesce(F.sum("total_refund_outstanding_paise"), F.lit(0)).alias("open"),
                          F.coalesce(F.sum("estimated_compensation_paise"), F.lit(0)).alias("compensation")).first()
    if detail_totals["paid"] != payment_totals["paid"] or detail_totals["open"] != payment_totals["open"]:
        raise RuntimeError("Refund aggregate does not reconcile to detail")
    write_snapshot(p, PAYMENT_TABLE, payment_count)
    write_snapshot(r, REFUND_TABLE, refund_count)
    if spark.table(PAYMENT_TABLE).where(c("snapshot_date") == D).count() != payment_count:
        raise RuntimeError("Payment write count mismatch")
    if spark.table(REFUND_TABLE).where(c("snapshot_date") == D).count() != refund_count:
        raise RuntimeError("Refund write count mismatch")
    log_run("SUCCEEDED", payment_count, refund_count, int(payment_totals["compensation"]))
    print(f"Reconciliation succeeded: {payment_count:,} payments, {refund_count:,} refunds")
except Exception as exc:
    try:
        log_run("FAILED", error=type(exc).__name__)
    except Exception as audit_exc:
        print("Could not log failure:", type(audit_exc).__name__)
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Results

# COMMAND ----------

payments_out = spark.table(PAYMENT_TABLE).where(c("snapshot_date") == D)
refunds_out = spark.table(REFUND_TABLE).where(c("snapshot_date") == D)
display(payments_out.groupBy("payment_state").count().orderBy(F.desc("count")))
display(payments_out.groupBy("reversal_sla_status").count().orderBy(F.desc("count")))
display(refunds_out.groupBy("refund_sla_status").count().orderBy(F.desc("count")))
display(payments_out.agg(
    F.count("*").alias("total_payments"),
    F.sum("reversal_outstanding_paise").alias("outstanding_reversal_paise"),
    F.sum("estimated_compensation_paise").alias("estimated_compensation_paise"),
    F.sum("total_refund_outstanding_paise").alias("outstanding_refund_paise"),
    F.sum(F.when(c("merchant_duplicate_flag"), 1).otherwise(0)).alias("payments_with_duplicate_merchant_records")
))
display(payments_out.where(c("reversal_sla_status").isin("OPEN_OVERDUE", "REVERSED_LATE"))
        .select("transaction_id", "transaction_type", "transaction_date_ist", "reversal_due_date",
                "reversed_date_ist", "reversal_sla_status", "reversal_delay_days", "estimated_compensation_paise")
        .orderBy(F.desc("reversal_delay_days")).limit(20))
display(spark.table(RUN_TABLE).where(c("snapshot_date") == D))
