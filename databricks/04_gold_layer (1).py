# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from datetime import date, datetime, timezone
from pyspark.sql import functions as F, Window

dbutils.widgets.text("snapshot_date", "2026-12-23")
dbutils.widgets.dropdown("demo_scd2_changes", "true", ["true", "false"])
AS_OF = date.fromisoformat(dbutils.widgets.get("snapshot_date").strip())
DEMO = dbutils.widgets.get("demo_scd2_changes") == "true"
D = F.lit(AS_OF).cast("date")
START = datetime.now(timezone.utc)
CATALOG = "upi_project"
SILVER, GOLD, AUDIT = [f"{CATALOG}.{s}" for s in ("silver", "gold", "audit")]
RUN_TABLE = f"{AUDIT}.gold_refresh_runs"
RECON_RUN = f"{AUDIT}.reconciliation_runs"
PREDICATE = f"snapshot_date = DATE '{AS_OF.isoformat()}'"
UNKNOWN = "__UNKNOWN__"
NA = "__NOT_APPLICABLE__"
BASE_DATE = "1900-01-01"
CHANGE_DATE = "2026-12-15"
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {AUDIT}")

def c(name):
    return F.col(name)

def unique(df, key, description):
    if df.where(c(key).isNull()).limit(1).count() or df.groupBy(key).count().where(c("count") > 1).limit(1).count():
        raise RuntimeError(f"{description}: null or duplicate {key}")

def sk(*cols):
    return F.sha2(F.to_json(F.struct(*cols)), 256)

def money(df, *names):
    for name in names:
        df = df.withColumn(name.replace("_paise", "_inr"),
            (c(name).cast("decimal(28,0)") / F.lit(100)).cast("decimal(28,2)"))
    return df

def zero_sum(name, alias=None):
    return F.coalesce(F.sum(c(name)), F.lit(0)).cast("long").alias(alias or name)

def count_if(condition, alias):
    return F.count(F.when(condition, 1)).alias(alias)

def rate(numerator, denominator):
    return F.when(denominator > 0, F.round(100.0 * numerator / denominator, 4))

def date_key(name):
    return F.date_format(c(name), "yyyyMMdd").cast("int")

def write_snapshot(df, table):
    if not spark.catalog.tableExists(table):
        df.write.format("delta").mode("append").saveAsTable(table)
    elif not df.limit(1).count():
        spark.sql(f"DELETE FROM {table} WHERE {PREDICATE}")
    else:
        (df.write.format("delta").mode("overwrite")
         .option("replaceWhere", PREDICATE).saveAsTable(table))

def merge_dim(df, table, key):
    unique(df, key, table)
    if not spark.catalog.tableExists(table):
        df.write.format("delta").mode("append").saveAsTable(table)
    else:
        # Staged source includes stable keys and existing history. Only matching
        # versions are updated, and new versions are inserted.
        df.createOrReplaceTempView("_gold_dimension_stage")
        spark.sql(f"""MERGE INTO {table} t USING _gold_dimension_stage s
             ON t.{key} = s.{key}
             WHEN MATCHED THEN UPDATE SET *
             WHEN NOT MATCHED THEN INSERT *""")
        spark.catalog.dropTempView("_gold_dimension_stage")

# COMMAND ----------

runs = spark.table(RECON_RUN).where(c("snapshot_date") == D).collect()
if len(runs) != 1 or runs[0]["status"] != "SUCCEEDED":
    raise RuntimeError("Run Phase 7 successfully for the selected snapshot_date first.")
upstream = runs[0]
RECON_BATCH = upstream["recon_batch_id"]
p = spark.table(f"{SILVER}.payment_reconciliation").where(c("snapshot_date") == D)
r = spark.table(f"{SILVER}.refund_reconciliation").where(c("snapshot_date") == D)
if p.where(~c("recon_batch_id").eqNullSafe(F.lit(RECON_BATCH))).limit(1).count() or r.where(~c("recon_batch_id").eqNullSafe(F.lit(RECON_BATCH))).limit(1).count():
    raise RuntimeError("Upstream batch ID mismatch.")
if p.count() != upstream["payment_rows"] or r.count() != upstream["refund_rows"]:
    raise RuntimeError("Upstream row count does not match reconciliation audit.")
unique(p, "transaction_id", "Silver payment")
unique(r, "refund_id", "Silver refund")

def log_run(status, payment_rows=None, refund_rows=None, error=None):
    entry = spark.createDataFrame([(
        AS_OF, RECON_BATCH, status, payment_rows, refund_rows, DEMO, error,
        START, datetime.now(timezone.utc)
    )], """snapshot_date date, recon_batch_id string, status string,
           payment_rows long, refund_rows long, demo_scd2_changes boolean,
           error_type string, started_at timestamp, updated_at timestamp""")
    write_snapshot(entry, RUN_TABLE)

# COMMAND ----------

def build_scd(ids, entity):
    natural = f"{entity}_id"
    key = f"{entity}_key"
    name = f"{entity}_name"
    table = f"{GOLD}.dim_{entity}"
    ids = ids.select(c(natural).cast("string")).where(c(natural).isNotNull()).distinct()
    specials = [UNKNOWN] if entity == "bank" else [UNKNOWN, NA]
    ids = ids.unionByName(spark.createDataFrame([(x,) for x in specials], f"{natural} string")).distinct()
    label = (F.when(c(natural) == UNKNOWN, "Unknown")
             .when(c(natural) == NA, "Not applicable")
             .otherwise(F.concat(F.lit(f"Demo {entity.title()} "), c(natural))))
    base = (ids.withColumn(name, label)
            .withColumn("support_tier", F.when(c(natural).isin(*specials), "NOT_APPLICABLE").otherwise("STANDARD"))
            .withColumn("effective_from", F.to_date(F.lit(BASE_DATE))))
    incoming = base
    change_id = "BANK_A" if entity == "bank" else "M0001"
    if DEMO and AS_OF >= date.fromisoformat(CHANGE_DATE):
        changes = (base.where(c(natural) == change_id)
                   .withColumn("support_tier", F.lit("PRIORITY"))
                   .withColumn("effective_from", F.to_date(F.lit(CHANGE_DATE))))
        incoming = incoming.unionByName(changes)
    event_cols = [natural, name, "support_tier", "effective_from"]
    if spark.catalog.tableExists(table):
        incoming = incoming.select(*event_cols).unionByName(spark.table(table).select(*event_cols))
    incoming = incoming.distinct()
    if incoming.groupBy(natural, "effective_from").count().where(c("count") > 1).limit(1).count():
        raise RuntimeError(f"Conflicting {entity} reference versions")
    w = Window.partitionBy(natural).orderBy("effective_from")
    dim = (incoming.withColumn("effective_to", F.lead("effective_from").over(w))
           .withColumn("is_current", c("effective_to").isNull())
           .withColumn(key, sk(c(natural), c("effective_from")))
           .withColumn("attribute_source", F.lit("SYNTHETIC_DEMO_REFERENCE"))
           .select(key, *event_cols, "effective_to", "is_current", "attribute_source"))
    merge_dim(dim, table, key)
    return spark.table(table)

def build_customer():
    ids = (p.select("customer_id").where(c("customer_id").isNotNull())
           .unionByName(spark.createDataFrame([(UNKNOWN,)], "customer_id string")).distinct())
    dim = ids.withColumn("customer_key", sk(c("customer_id"))).select("customer_key", "customer_id")
    merge_dim(dim, f"{GOLD}.dim_customer", "customer_key")
    return spark.table(f"{GOLD}.dim_customer")

def build_date():
    dates = p.select(c("transaction_date_ist").alias("calendar_date"))
    for frame, names in [(p, ["reversal_due_date", "reversed_date_ist"]),
                         (r, ["refund_requested_date_ist", "refund_completed_date_ist", "refund_due_date"])]:
        for name in names:
            dates = dates.unionByName(frame.select(c(name).alias("calendar_date")))
    dates = dates.unionByName(spark.createDataFrame([(AS_OF,)], "calendar_date date"))
    span = dates.agg(F.min("calendar_date").alias("lo"), F.max("calendar_date").alias("hi")).first()
    # Whole calendar years keep the Power BI date dimension contiguous.
    first_day, last_day = date(span["lo"].year, 1, 1), date(span["hi"].year, 12, 31)
    table = f"{GOLD}.dim_date"
    if spark.catalog.tableExists(table):
        previous = spark.table(table).agg(F.min("calendar_date"), F.max("calendar_date")).first()
        first_day, last_day = min(first_day, previous[0]), max(last_day, previous[1])
    dim = (spark.range(1).select(F.explode(F.sequence(F.lit(first_day), F.lit(last_day))).alias("calendar_date"))
           .withColumn("date_key", date_key("calendar_date"))
           .withColumn("year", F.year("calendar_date"))
           .withColumn("quarter", F.quarter("calendar_date"))
           .withColumn("month_number", F.month("calendar_date"))
           .withColumn("month_name", F.date_format("calendar_date", "MMMM"))
           .withColumn("year_month", F.date_format("calendar_date", "yyyy-MM"))
           .withColumn("day_of_month", F.dayofmonth("calendar_date"))
           .withColumn("weekday_name", F.date_format("calendar_date", "EEEE"))
           .withColumn("is_weekend", F.dayofweek("calendar_date").isin(1, 7))
           .select("date_key", "calendar_date", "year", "quarter", "month_number", "month_name",
                   "year_month", "day_of_month", "weekday_name", "is_weekend"))
    merge_dim(dim, table, "date_key")

def temporal_lookup(df, dim, entity, lookup_col):
    natural, key = f"{entity}_id", f"{entity}_key"
    x, y = df.alias("x"), dim.alias("y")
    condition = ((F.col(f"x.{lookup_col}") == F.col(f"y.{natural}")) &
        (F.col("x._dimension_date") >= F.col("y.effective_from")) &
        (F.col("y.effective_to").isNull() | (F.col("x._dimension_date") < F.col("y.effective_to"))))
    return x.join(y, condition, "left").select("x.*", F.col(f"y.{key}").alias(key))

# COMMAND ----------

def build_facts(bank, merchant, customer):
    fp = (p.withColumn("_dimension_date", F.coalesce(c("transaction_date_ist"), D))
          .withColumn("_bank_lookup", F.coalesce(c("bank_id"), F.lit(UNKNOWN)))
          .withColumn("_merchant_lookup", F.when(c("transaction_type") == "P2P", F.lit(NA))
                       .otherwise(F.coalesce(c("merchant_id"), F.lit(UNKNOWN))))
          .withColumn("_customer_lookup", F.coalesce(c("customer_id"), F.lit(UNKNOWN))))
    fp = temporal_lookup(fp, bank, "bank", "_bank_lookup")
    fp = temporal_lookup(fp, merchant, "merchant", "_merchant_lookup")
    fp = (fp.alias("x").join(customer.alias("y"), F.col("x._customer_lookup") == F.col("y.customer_id"), "left")
          .select("x.*", F.col("y.customer_key").alias("customer_key"))
          .drop("_dimension_date", "_bank_lookup", "_merchant_lookup", "_customer_lookup")
          .withColumn("payment_fact_key", sk(c("transaction_id"), c("snapshot_date")))
          .withColumn("transaction_date_key", date_key("transaction_date_ist"))
          .withColumn("snapshot_date_key", date_key("snapshot_date")))
    fp = money(fp, "app_amount_paise", "debited_amount_paise", "reversal_amount_paise",
               "reversal_outstanding_paise", "estimated_compensation_paise")
    # Keep refund detail separate: do not join refunds to the payment fact in BI.
    # Existing refund summary columns in payment facts are excluded to prevent double counting.
    fp = fp.drop("refund_count", "total_refund_requested_paise", "total_refunded_paise",
                 "total_refund_outstanding_paise", "overdue_refund_count", "late_refund_count",
                 "open_refund_count", "refund_review_count", "refund_duplicate_records")
    fk = fp.select("transaction_id", "bank_key", "merchant_key", "customer_key", "transaction_date_key")
    fr = (r.join(fk, "transaction_id", "left")
          .withColumn("refund_fact_key", sk(c("refund_id"), c("snapshot_date")))
          .withColumn("refund_requested_date_key", date_key("refund_requested_date_ist"))
          .withColumn("snapshot_date_key", date_key("snapshot_date")))
    fr = money(fr, "requested_amount_paise", "refunded_amount_paise", "refund_outstanding_paise")
    return fp, fr

# COMMAND ----------

def payment_metrics(df, groups=()):
    g = df.groupBy(*groups) if groups else df.groupBy()
    out = g.agg(
        F.count("*").alias("total_transactions"),
        count_if(c("has_app"), "app_transactions"),
        count_if(~c("has_app"), "missing_app_transactions"),
        count_if(c("has_app") & (c("app_status") == "SUCCESS"), "app_success_count"),
        count_if(c("has_app") & (c("app_status") == "FAILED"), "app_failure_count"),
        count_if(c("has_app") & (c("app_status") == "PENDING"), "app_pending_count"),
        count_if(c("payment_state") == "RECONCILED_SUCCESS", "reconciled_success_count"),
        count_if(c("payment_state") == "REVERSAL_OUTSTANDING", "open_reversal_count"),
        count_if(c("reversal_sla_status") == "OPEN_OVERDUE", "overdue_reversal_count"),
        count_if(c("reversal_sla_status") == "REVERSED_LATE", "late_reversal_count"),
        count_if(c("reconciliation_classification") == "DUPLICATE_SOURCE_RECORD", "duplicate_source_transaction_count"),
        count_if(c("payment_state") == "AMOUNT_MISMATCH", "amount_mismatch_count"),
        zero_sum("app_amount_paise", "initiated_amount_paise"),
        zero_sum("debited_amount_paise"),
        zero_sum("reversal_amount_paise"),
        zero_sum("reversal_outstanding_paise", "outstanding_reversal_paise"),
        zero_sum("estimated_compensation_paise")
    )
    for status in ("success", "failure", "pending"):
        out = out.withColumn(f"app_{status}_rate_percent", rate(c(f"app_{status}_count"), c("app_transactions")))
    return money(out, "initiated_amount_paise", "debited_amount_paise", "reversal_amount_paise",
                 "outstanding_reversal_paise", "estimated_compensation_paise")

def refund_metrics(df, groups=()):
    g = df.groupBy(*groups) if groups else df.groupBy()
    out = g.agg(
        F.count("*").alias("total_refunds"),
        count_if(c("refund_complete"), "completed_refund_count"),
        count_if(~c("refund_complete"), "open_refund_count"),
        count_if(c("refund_sla_status") == "OPEN_OVERDUE", "overdue_refund_count"),
        count_if(c("refund_sla_status") == "REFUNDED_LATE", "late_refund_count"),
        count_if(c("refund_review_required"), "refund_review_count"),
        zero_sum("requested_amount_paise", "refund_requested_paise"),
        zero_sum("refunded_amount_paise"),
        zero_sum("refund_outstanding_paise", "outstanding_refund_paise")
    )
    return money(out, "refund_requested_paise", "refunded_amount_paise", "outstanding_refund_paise")

def make_bank_daily(fp):
    # One bank/day row: stable business identity (bank_id) for rolling baseline.
    bd = payment_metrics(fp.withColumn("bank_id", F.coalesce(c("bank_id"), F.lit(UNKNOWN))),
        ["snapshot_date", "transaction_date_ist", "bank_id", "bank_key"])
    bd = bd.withColumn("_day_index", F.datediff("transaction_date_ist", F.lit(date(1970, 1, 1))))
    w = Window.partitionBy("snapshot_date", "bank_id").orderBy("_day_index").rangeBetween(-7, -1)
    bd = (bd.withColumn("baseline_app_transactions", F.coalesce(F.sum("app_transactions").over(w), F.lit(0)))
          .withColumn("baseline_failures", F.coalesce(F.sum("app_failure_count").over(w), F.lit(0)))
          .withColumn("baseline_observed_days", F.count(F.when(c("app_transactions") > 0, 1)).over(w))
          .withColumn("baseline_failure_rate_percent", rate(c("baseline_failures"), c("baseline_app_transactions")))
          .withColumn("failure_rate_change_pp", F.round(c("app_failure_rate_percent") - c("baseline_failure_rate_percent"), 4))
          .withColumn("failure_spike_flag", F.coalesce(
              c("transaction_date_ist").isNotNull() & (c("app_transactions") >= 20) &
              (c("baseline_app_transactions") >= 100) & (c("baseline_observed_days") >= 3) &
              (c("failure_rate_change_pp") >= 3.0), F.lit(False)))
          .drop("_day_index"))
    return bd

# COMMAND ----------

log_run("RUNNING")
try:
    bank = build_scd(p.select("bank_id"), "bank")
    merchant = build_scd(p.select("merchant_id"), "merchant")
    customer = build_customer()
    build_date()
    fp, fr = build_facts(bank, merchant, customer)
    unique(fp, "payment_fact_key", "Gold payment")
    unique(fr, "refund_fact_key", "Gold refund")
    payment_rows, refund_rows = fp.count(), fr.count()
    if payment_rows != upstream["payment_rows"] or refund_rows != upstream["refund_rows"]:
        raise RuntimeError("Dimension joins changed fact grain.")
    for frame in [fp, fr]:
        if frame.where(c("bank_key").isNull() | c("merchant_key").isNull() | c("customer_key").isNull()).limit(1).count():
            raise RuntimeError("Missing dimension reference")
    kpi = payment_metrics(fp).crossJoin(refund_metrics(fr)).withColumn("snapshot_date", D)
    kpi = kpi.withColumn("recon_batch_id", F.lit(RECON_BATCH))
    daily = payment_metrics(fp, ["snapshot_date", "transaction_date_ist"])
    bank_daily = make_bank_daily(fp)
    refund_daily = refund_metrics(fr, ["snapshot_date", "refund_requested_date_ist"])
    k = kpi.first()
    if k["estimated_compensation_paise"] != upstream["estimated_compensation_paise"]:
        raise RuntimeError("Gold compensation must match upstream reconciliation.")
    refund_check = p.agg(zero_sum("total_refund_outstanding_paise")).first()[0]
    if k["outstanding_refund_paise"] != refund_check:
        raise RuntimeError("Gold refund balance must match upstream reconciliation.")
    objects = {
        "fact_payments": (fp, payment_rows),
        "fact_refunds": (fr, refund_rows),
        "agg_snapshot_kpis": (kpi, 1),
        "agg_daily_payments": (daily, daily.count()),
        "agg_bank_daily": (bank_daily, bank_daily.count()),
        "agg_refund_daily": (refund_daily, refund_daily.count()),
    }
    for name, (df, expected) in objects.items():
        target = f"{GOLD}.{name}"
        write_snapshot(df, target)
        actual = spark.table(target).where(c("snapshot_date") == D).count()
        if actual != expected:
            raise RuntimeError(f"{name}: expected {expected} rows, got {actual}")
        print(f"{target}: {actual:,} rows for {AS_OF}")
    # A later failed/running upstream rerun also hides that snapshot.
    views = {
        "vw_payment_current": "fact_payments",
        "vw_refund_current": "fact_refunds",
        "vw_kpi_current": "agg_snapshot_kpis",
        "vw_daily_payment_current": "agg_daily_payments",
        "vw_bank_daily_current": "agg_bank_daily",
        "vw_refund_daily_current": "agg_refund_daily",
    }
    for view, table in views.items():
        spark.sql(f"""CREATE OR REPLACE VIEW {GOLD}.{view} AS
            SELECT t.* FROM {GOLD}.{table} t
            WHERE t.snapshot_date = (
                SELECT MAX(g.snapshot_date)
                FROM {RUN_TABLE} g
                INNER JOIN {RECON_RUN} q
                   ON g.snapshot_date = q.snapshot_date AND g.recon_batch_id = q.recon_batch_id
                WHERE g.status = 'SUCCEEDED' AND q.status = 'SUCCEEDED'
                  AND g.started_at >= q.updated_at
            )""")
    log_run("SUCCEEDED", payment_rows, refund_rows)
    print(f"Gold refresh succeeded: {payment_rows:,} payments; {refund_rows:,} refunds")
except Exception as exc:
    try:
        log_run("FAILED", error=type(exc).__name__)
    except Exception as audit_exc:
        print(f"Could not record failure: {type(audit_exc).__name__}")
    raise

# COMMAND ----------

display(spark.table(f"{GOLD}.agg_snapshot_kpis").where(c("snapshot_date") == D))
display(spark.table(f"{GOLD}.dim_bank").where(c("bank_id") == "BANK_A").orderBy("effective_from"))
display(spark.table(f"{GOLD}.dim_merchant").where(c("merchant_id") == "M0001").orderBy("effective_from"))
display(spark.table(f"{GOLD}.agg_bank_daily").where(c("snapshot_date") == D)
        .orderBy(c("failure_spike_flag").desc(), c("app_failure_rate_percent").desc()).limit(20))
display(spark.table(RUN_TABLE).where(c("snapshot_date") == D))
