# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS upi_project
# MAGIC MANAGED LOCATION
# MAGIC 'abfss://lakehouse@YOUR_STORAGE_ACCOUNT.dfs.core.windows.net/managed';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS upi_project.bronze;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS upi_project.silver;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS upi_project.gold;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS upi_project.audit;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW SCHEMAS IN upi_project;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER EXTERNAL LOCATION el_upi_landing
# MAGIC SET URL 'abfss://landing@stupiadls2026ys.dfs.core.windows.net/';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE EXTERNAL VOLUME IF NOT EXISTS
# MAGIC upi_project.bronze.app_landing
# MAGIC LOCATION
# MAGIC 'abfss://landing@stupiadls2026ys.dfs.core.windows.net/app';
# MAGIC
# MAGIC CREATE EXTERNAL VOLUME IF NOT EXISTS
# MAGIC upi_project.bronze.bank_landing
# MAGIC LOCATION
# MAGIC 'abfss://landing@stupiadls2026ys.dfs.core.windows.net/bank';
# MAGIC
# MAGIC CREATE EXTERNAL VOLUME IF NOT EXISTS
# MAGIC upi_project.bronze.merchant_landing
# MAGIC LOCATION
# MAGIC 'abfss://landing@stupiadls2026ys.dfs.core.windows.net/merchant';
# MAGIC
# MAGIC CREATE EXTERNAL VOLUME IF NOT EXISTS
# MAGIC upi_project.bronze.refunds_landing
# MAGIC LOCATION
# MAGIC 'abfss://landing@stupiadls2026ys.dfs.core.windows.net/refunds';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN upi_project.bronze;

# COMMAND ----------

sources = [
    "app_landing",
    "bank_landing",
    "merchant_landing",
    "refunds_landing"
]

for source in sources:

    path = f"/Volumes/upi_project/bronze/{source}/"

    print(f"\nChecking: {source}")

    display(dbutils.fs.ls(path))

# COMMAND ----------

batch_id = "initial_20261223"

for source in sources:

    path = (
        f"/Volumes/upi_project/bronze/"
        f"{source}/batch_id={batch_id}/"
    )

    print(f"\nFiles in {source}")

    try:
        display(dbutils.fs.ls(path))
    except Exception as e:
        print(f"Warning: Could not list directory {path}: {e}")

# COMMAND ----------

sources = [
    "app_landing",
    "bank_landing",
    "merchant_landing",
    "refunds_landing"
]

for source in sources:
    path = f"/Volumes/upi_project/bronze/{source}/"

    print(f"\n===== {source} =====")

    try:
        files = dbutils.fs.ls(path)

        if not files:
            print("EMPTY DIRECTORY")
        else:
            display(files)

    except Exception as e:
        print(str(e))

# COMMAND ----------

storage_account = "stupiadls2026ys"

containers = [
    "source-files",
    "landing",
    "lakehouse"
]

def find_files(path):
    for item in dbutils.fs.ls(path):
        if item.isDir():
            find_files(item.path)
        else:
            print(f"{item.path} | Size: {item.size} bytes")

for container in containers:

    print(f"\n===== {container} =====")

    path = (
        f"abfss://{container}@"
        f"{storage_account}.dfs.core.windows.net/"
    )

    try:
        find_files(path)
    except Exception as e:
        print(str(e))

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

path = "/Volumes/upi_project/bronze/app_landing/"

display(dbutils.fs.ls(path))

# COMMAND ----------

typeProperties = {
    "location": {
        "type": "AzureBlobFSLocation",
        "fileName": "app_transactions.json",
        "folderPath": "app/batch_id=initial_20261223",
        "fileSystem": "landing"
    }
}

# COMMAND ----------

base_path = "/Volumes/upi_project/bronze"

sources = [
    "app_landing",
    "bank_landing",
    "merchant_landing",
    "refunds_landing"
]

available_files = {}

def find_files(path):
    files = []

    for item in dbutils.fs.ls(path):
        if item.isDir():
            files.extend(find_files(item.path))
        else:
            files.append(item.path)

    return files


for source in sources:

    path = f"{base_path}/{source}/"

    print(f"\n===== {source} =====")

    try:
        files = find_files(path)
        available_files[source] = files

        if files:
            for file in files:
                print(file)
        else:
            print("No data available. Skipping source.")

    except Exception as e:
        print(f"Unable to access {source}")
        print(str(e).split("\n")[0])

# COMMAND ----------

batch_id = "initial_20261223"

for source in sources:

    path = (
        f"/Volumes/upi_project/bronze/"
        f"{source}/batch_id={batch_id}/"
    )

    print(f"\nFiles in {source}")

    display(dbutils.fs.ls(path))

# COMMAND ----------

batch_id = "initial_20261223"

expected_files = {
    "app_landing": 1,
    "bank_landing": 1,
    "merchant_landing": 20,
    "refunds_landing": 1
}

all_passed = True

for source, expected in expected_files.items():

    path = (
        f"/Volumes/upi_project/bronze/"
        f"{source}/batch_id={batch_id}/"
    )

    files = [
        f for f in dbutils.fs.ls(path)
        if not f.isDir()
    ]

    passed = len(files) == expected

    if not passed:
        all_passed = False

    status = "PASS" if passed else "FAIL"

    print(f"{source}: {len(files)}/{expected} files - {status}")

print("\nFinal Status:", "SUCCESS" if all_passed else "FAILED")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS el_upi_lakehouse
# MAGIC URL 'abfss://lakehouse@stupiadls2026ys.dfs.core.windows.net/'
# MAGIC WITH (STORAGE CREDENTIAL sc_upi_storage);

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE EXTERNAL LOCATION el_upi_lakehouse;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS el_upi_lakehouse_v2
# MAGIC URL 'abfss://lakehouse@stupiadls2026ys.dfs.core.windows.net/'
# MAGIC WITH (STORAGE CREDENTIAL sc_upi_storage);

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE EXTERNAL LOCATION el_upi_lakehouse_v2;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ALTER CATALOG upi_project
# MAGIC SET MANAGED LOCATION
# MAGIC 'abfss://lakehouse@stupiadls2026ys.dfs.core.windows.net/managed';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     table_type,
# MAGIC     storage_path
# MAGIC FROM upi_project.information_schema.tables
# MAGIC WHERE table_type = 'MANAGED';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE upi_project.audit.storage_test_v2
# MAGIC USING DELTA
# MAGIC AS SELECT 1 AS test_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT * FROM upi_project.audit.storage_test_v2;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DROP TABLE upi_project.audit.storage_test_v2;
# MAGIC