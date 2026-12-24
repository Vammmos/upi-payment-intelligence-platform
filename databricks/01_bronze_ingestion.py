# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType

import re

# COMMAND ----------

dbutils.widgets.text(
    "batch_id",
    "initial_20261223"
)

dbutils.widgets.text(
    "window_from_utc",
    "2026-11-01T00:00:00Z"
)

dbutils.widgets.text(
    "window_to_utc",
    "2026-12-24T00:00:00Z"
)

dbutils.widgets.text("expected_app", "10000")
dbutils.widgets.text("expected_bank", "10000")
dbutils.widgets.text("expected_merchant", "4878")
dbutils.widgets.text("expected_refunds", "417")

# COMMAND ----------

batch_id = dbutils.widgets.get("batch_id")

window_from_utc = dbutils.widgets.get(
    "window_from_utc"
)

window_to_utc = dbutils.widgets.get(
    "window_to_utc"
)

expected_counts = {
    "app": int(dbutils.widgets.get("expected_app")),
    "bank": int(dbutils.widgets.get("expected_bank")),
    "merchant": int(dbutils.widgets.get("expected_merchant")),
    "refunds": int(dbutils.widgets.get("expected_refunds"))
}

if not re.fullmatch(r"[A-Za-z0-9_-]+", batch_id):
    raise ValueError("Invalid batch ID")

spark.conf.set("spark.sql.session.timeZone", "UTC")

print("Batch ID:", batch_id)
print("Window start:", window_from_utc)
print("Window end:", window_to_utc)
print("Expected counts:", expected_counts)

# COMMAND ----------

base_path = "/Volumes/upi_project/bronze"

sources = {
    "app": {
        "path": f"{base_path}/app_landing/batch_id={batch_id}/",
        "format": "json",
        "table": "upi_project.bronze.app_transactions",
        "required": ["transaction_id"]
    },

    "bank": {
        "path": f"{base_path}/bank_landing/batch_id={batch_id}/",
        "format": "csv",
        "table": "upi_project.bronze.bank_transactions",
        "required": ["transaction_id"]
    },

    "merchant": {
        "path": f"{base_path}/merchant_landing/batch_id={batch_id}/",
        "format": "csv",
        "table": "upi_project.bronze.merchant_transactions",
        "required": ["transaction_id", "merchant_event_id"]
    },

    "refunds": {
        "path": f"{base_path}/refunds_landing/batch_id={batch_id}/",
        "format": "json",
        "table": "upi_project.bronze.refund_transactions",
        "required": ["transaction_id"]
    }
}

for name, config in sources.items():
    print(name, ":", config["path"])

# COMMAND ----------

def read_source(config):

    path = config["path"]
    file_format = config["format"]

    if file_format == "csv":

        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "FAILFAST")
            .option("pathGlobFilter", "*.csv")
            .csv(path)
        )

    elif file_format == "json":

        df = (
            spark.read
            .option("multiLine", "true")
            .option("mode", "FAILFAST")
            .option("pathGlobFilter", "*.json")
            .json(path)
        )

    else:
        raise ValueError(
            f"Unsupported format: {file_format}"
        )

    # Capture original file information
    df = df.select(
        "*",
        F.col("_metadata.file_path").alias("source_file"),

        F.col("_metadata.file_name").alias(
            "source_file_name"
        ),

        F.col("_metadata.file_modification_time").alias(
            "source_file_modified_at"
        )
    )

    # Flatten JSON API response, if required
    if "data" in df.columns:

        data_type = df.schema["data"].dataType

        if (
            isinstance(data_type, ArrayType)
            and isinstance(data_type.elementType, StructType)
        ):

            df = (
                df.select(
                    F.explode("data").alias("record"),
                    "source_file",
                    "source_file_name",
                    "source_file_modified_at"
                )
                .select(
                    "record.*",
                    "source_file",
                    "source_file_name",
                    "source_file_modified_at"
                )
            )

    return df

# COMMAND ----------

df_app = read_source(sources["app"])

df_app.printSchema()

display(df_app.limit(10))

print("App records:", df_app.count())

# COMMAND ----------

df_bank = read_source(sources["bank"])

df_bank.printSchema()

display(df_bank.limit(10))

print("Bank records:", df_bank.count())

# COMMAND ----------

df_merchant = read_source(sources["merchant"])

df_merchant.printSchema()

display(df_merchant.limit(10))

print("Merchant records:", df_merchant.count())

# COMMAND ----------

df_refunds = read_source(sources["refunds"])

df_refunds.printSchema()

display(df_refunds.limit(10))

print("Refund records:", df_refunds.count())

# COMMAND ----------

def add_metadata(df, source_system):

    file_metadata = [
        "source_file",
        "source_file_name",
        "source_file_modified_at"
    ]

    business_columns = [
        column
        for column in df.columns
        if column not in file_metadata
    ]

    # Preserve parsed original business record as JSON
    df = df.withColumn(
        "raw_payload",
        F.to_json(
            F.struct(*[F.col(c) for c in business_columns]),
            {"ignoreNullFields": "false"}
        )
    )

    # Preserve business fields as strings in Bronze
    for column in business_columns:

        datatype = df.schema[column].dataType

        if datatype.typeName() in ["array", "struct", "map"]:

            df = df.withColumn(
                column,
                F.to_json(F.col(column))
            )

        else:

            df = df.withColumn(
                column,
                F.col(column).cast("string")
            )

    df = (
        df
        .withColumn(
            "source_system",
            F.lit(source_system)
        )
        .withColumn(
            "batch_id",
            F.lit(batch_id)
        )
        .withColumn(
            "ingestion_timestamp",
            F.current_timestamp()
        )
    )

    return df

# COMMAND ----------

df_app_bronze = add_metadata(df_app, "app")

display(
    df_app_bronze.select(
        "transaction_id",
        "source_system",
        "source_file_name",
        "batch_id",
        "ingestion_timestamp",
        "raw_payload"
    ).limit(5)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC upi_project.audit.batch_ingestion
# MAGIC (
# MAGIC     batch_id STRING,
# MAGIC
# MAGIC     window_from_utc STRING,
# MAGIC     window_to_utc STRING,
# MAGIC
# MAGIC     app_rows BIGINT,
# MAGIC     bank_rows BIGINT,
# MAGIC     merchant_rows BIGINT,
# MAGIC     refund_rows BIGINT,
# MAGIC
# MAGIC     status STRING,
# MAGIC     error_message STRING,
# MAGIC
# MAGIC     audit_updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

from delta.tables import DeltaTable

audit_table = "upi_project.audit.batch_ingestion"

def update_audit(
    status,
    counts=None,
    error_message=None
):

    counts = counts or {}

    audit_data = [(
        batch_id,
        window_from_utc,
        window_to_utc,
        counts.get("app", 0),
        counts.get("bank", 0),
        counts.get("merchant", 0),
        counts.get("refunds", 0),
        status,
        error_message
    )]

    schema = """
        batch_id STRING,
        window_from_utc STRING,
        window_to_utc STRING,
        app_rows BIGINT,
        bank_rows BIGINT,
        merchant_rows BIGINT,
        refund_rows BIGINT,
        status STRING,
        error_message STRING
    """

    audit_df = (
        spark.createDataFrame(
            audit_data,
            schema=schema
        )
        .withColumn(
            "audit_updated_at",
            F.current_timestamp()
        )
    )

    target = DeltaTable.forName(
        spark,
        audit_table
    )

    (
        target.alias("t")
        .merge(
            audit_df.alias("s"),
            "t.batch_id = s.batch_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

def validate_source(df, source_name, config):

    missing_columns = [
        column
        for column in config["required"]
        if column not in df.columns
    ]

    if missing_columns:

        raise ValueError(
            f"{source_name}: Missing columns "
            f"{missing_columns}"
        )

    actual_count = df.count()

    expected_count = expected_counts[source_name]

    if actual_count != expected_count:

        raise ValueError(
            f"{source_name}: Expected "
            f"{expected_count} records, "
            f"but received {actual_count}"
        )

    print(
        f"{source_name}: "
        f"{actual_count} records validated"
    )

    return actual_count

# COMMAND ----------

def write_bronze(df, table_name, expected_count):

    if spark.catalog.tableExists(table_name):

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"batch_id = '{batch_id}'"
            )
            .saveAsTable(table_name)
        )

    else:

        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(table_name)
        )

    destination_count = (
        spark.table(table_name)
        .filter(F.col("batch_id") == batch_id)
        .count()
    )

    if destination_count != expected_count:

        raise ValueError(
            f"{table_name}: Destination count mismatch. "
            f"Expected {expected_count}, "
            f"found {destination_count}"
        )

    print(
        f"Written and verified: {table_name} "
        f"({destination_count} rows)"
    )

# COMMAND ----------

def write_bronze(df, table_name, expected_count):

    print(f"\nWriting table: {table_name}")

    if spark.catalog.tableExists(table_name):

        print("Table exists. Replacing current batch.")

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"batch_id = '{batch_id}'"
            )
            .saveAsTable(table_name)
        )

    else:

        print("Creating new Delta table.")

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(table_name)
        )

    destination_count = (
        spark.table(table_name)
        .filter(F.col("batch_id") == batch_id)
        .count()
    )

    if destination_count != expected_count:
        raise ValueError(
            f"Count mismatch: {table_name}. "
            f"Expected {expected_count}, "
            f"Found {destination_count}"
        )

    print(f"SUCCESS: {destination_count} rows written")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN upi_project.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT batch_id, status, error_message
# MAGIC FROM upi_project.audit.batch_ingestion;

# COMMAND ----------

df_bank_bronze = add_metadata(df_bank, "bank")

write_bronze(
    df_bank_bronze,
    "upi_project.bronze.bank_transactions",
    10000
)

# COMMAND ----------

df_merchant_bronze = add_metadata(
    df_merchant, "merchant"
)

write_bronze(
    df_merchant_bronze,
    "upi_project.bronze.merchant_transactions",
    4878
)

# COMMAND ----------

df_refunds_bronze = add_metadata(
    df_refunds, "refunds"
)

write_bronze(
    df_refunds_bronze,
    "upi_project.bronze.refund_transactions",
    417
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN upi_project.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT 'App' AS source, COUNT(*) AS total_rows
# MAGIC FROM upi_project.bronze.app_transactions
# MAGIC WHERE batch_id = 'initial_20261223'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Bank', COUNT(*)
# MAGIC FROM upi_project.bronze.bank_transactions
# MAGIC WHERE batch_id = 'initial_20261223'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Merchant', COUNT(*)
# MAGIC FROM upi_project.bronze.merchant_transactions
# MAGIC WHERE batch_id = 'initial_20261223'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Refunds', COUNT(*)
# MAGIC FROM upi_project.bronze.refund_transactions
# MAGIC WHERE batch_id = 'initial_20261223';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     merchant_event_id,
# MAGIC     COUNT(*) AS record_count
# MAGIC
# MAGIC FROM upi_project.bronze.merchant_transactions
# MAGIC
# MAGIC WHERE batch_id = 'initial_20261223'
# MAGIC
# MAGIC GROUP BY merchant_event_id
# MAGIC
# MAGIC HAVING COUNT(*) > 1
# MAGIC
# MAGIC ORDER BY record_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS duplicate_groups
# MAGIC
# MAGIC FROM
# MAGIC (
# MAGIC     SELECT merchant_event_id
# MAGIC
# MAGIC     FROM upi_project.bronze.merchant_transactions
# MAGIC
# MAGIC     WHERE batch_id = 'initial_20261223'
# MAGIC
# MAGIC     GROUP BY merchant_event_id
# MAGIC
# MAGIC     HAVING COUNT(*) > 1
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM upi_project.audit.batch_ingestion
# MAGIC ORDER BY audit_updated_at DESC;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC upi_project.bronze.app_transactions;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     transaction_id,
# MAGIC     source_system,
# MAGIC     source_file_name,
# MAGIC     batch_id,
# MAGIC     ingestion_timestamp,
# MAGIC     raw_payload
# MAGIC
# MAGIC FROM upi_project.bronze.app_transactions
# MAGIC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC upi_project.bronze.app_transactions;

# COMMAND ----------

bronze_tables = {
    "app": "upi_project.bronze.app_transactions",
    "bank": "upi_project.bronze.bank_transactions",
    "merchant": "upi_project.bronze.merchant_transactions",
    "refunds": "upi_project.bronze.refund_transactions"
}

before_counts = {}

for source, table in bronze_tables.items():

    before_counts[source] = (
        spark.table(table)
        .filter(F.col("batch_id") == batch_id)
        .count()
    )

print("Before rerun:", before_counts)

# COMMAND ----------

counts = {}
validated_data = {}

try:

    update_audit("RUNNING")

    print("Starting Bronze ingestion")
    print("Batch:", batch_id)
    print("-" * 60)

    for source_name, config in sources.items():

        print(f"\nReading: {source_name}")

        df = read_source(config)

        counts[source_name] = validate_source(
            df,
            source_name,
            config
        )

        validated_data[source_name] = add_metadata(
            df,
            source_name
        )

    for source_name, config in sources.items():

        write_bronze(
            validated_data[source_name],
            config["table"],
            counts[source_name]
        )

    update_audit(
        status="SUCCEEDED",
        counts=counts
    )

    print("\n" + "=" * 60)
    print("BRONZE INGESTION SUCCESSFUL")
    print("Total records:", sum(counts.values()))
    print("=" * 60)

except Exception as e:

    try:

        update_audit(
            status="FAILED",
            counts=counts,
            error_message=str(e)[:4000]
        )

    except Exception as audit_error:

        print(
            "Audit logging failed:",
            str(audit_error)
        )

    print("BRONZE INGESTION FAILED")
    print("Error:", str(e))

    raise

# COMMAND ----------

after_counts = {}

for source, table in bronze_tables.items():

    after_counts[source] = (
        spark.table(table)
        .filter(F.col("batch_id") == batch_id)
        .count()
    )

results = []

for source in bronze_tables:

    before = before_counts[source]
    after = after_counts[source]

    status = "PASS" if before == after else "FAIL"

    results.append(
        (source, before, after, status)
    )

result_df = spark.createDataFrame(
    results,
    ["source", "before_rerun", "after_rerun", "status"]
)

display(result_df)

if before_counts == after_counts:

    print("IDEMPOTENCY COUNT TEST PASSED")

else:

    raise ValueError("IDEMPOTENCY TEST FAILED")

# COMMAND ----------

print("=" * 60)
print("UPI PAYMENT FAILURE AND REFUND TRACKER")
print("BRONZE LAYER SUMMARY")
print("=" * 60)

total_records = 0

for source, table in bronze_tables.items():

    count = (
        spark.table(table)
        .filter(F.col("batch_id") == batch_id)
        .count()
    )

    total_records += count

    print(f"{source.upper():15} : {count:,}")

print("-" * 60)

print(f"TOTAL RECORDS   : {total_records:,}")

print(f"BATCH ID        : {batch_id}")

print("=" * 60)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     batch_id,
# MAGIC     app_rows,
# MAGIC     bank_rows,
# MAGIC     merchant_rows,
# MAGIC     refund_rows,
# MAGIC     app_rows + bank_rows + merchant_rows + refund_rows
# MAGIC         AS total_records,
# MAGIC     status,
# MAGIC     error_message,
# MAGIC     audit_updated_at
# MAGIC
# MAGIC FROM upi_project.audit.batch_ingestion
# MAGIC
# MAGIC WHERE batch_id = 'initial_20261223';