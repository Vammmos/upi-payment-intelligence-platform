"""Import the generated bank snapshot into MySQL, without duplicating payments."""
import csv
import os
from datetime import datetime, timezone
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT / "data/source/bank/bank_transactions.csv"
COLUMNS = (
    "transaction_id", "bank_event_id", "bank_id", "debit_status",
    "debited_amount_paise", "beneficiary_status", "reversal_status",
    "reversal_amount_paise", "reversed_at", "updated_at",
)
# MySQL 8.0.19+ supports a row alias for INSERT ... ON DUPLICATE KEY UPDATE.
# Keep updated_at last so earlier assignments compare the original timestamp.
MUTABLE = COLUMNS[2:-1]
UPSERT = (
    f"INSERT INTO bank_transactions ({', '.join(COLUMNS)}) "
    f"VALUES ({', '.join(['%s'] * len(COLUMNS))}) AS incoming "
    "ON DUPLICATE KEY UPDATE "
    + ", ".join(
        f"{c} = IF(incoming.updated_at >= bank_transactions.updated_at, incoming.{c}, bank_transactions.{c})"
        for c in MUTABLE
    )
    + ", updated_at = GREATEST(bank_transactions.updated_at, incoming.updated_at)"
)

def mysql_datetime(value):
    if not value:
        return None
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Source timestamp must include timezone")
    return dt.astimezone(timezone.utc).replace(tzinfo=None)

def parse_row(row):
    debit = int(row["debited_amount_paise"])
    reversal = int(row["reversal_amount_paise"])
    if not 0 <= reversal <= debit:
        raise ValueError(f"Invalid amounts for {row['transaction_id']}")
    updated = mysql_datetime(row["updated_at"])
    if updated is None:
        raise ValueError("updated_at is required")
    return (
        row["transaction_id"], row["bank_event_id"], row["bank_id"], row["debit_status"],
        debit, row["beneficiary_status"], row["reversal_status"], reversal,
        mysql_datetime(row["reversed_at"]), updated,
    )

def load():
    import mysql.connector
    load_dotenv(ROOT / ".env")
    password = os.getenv("MYSQL_PASSWORD")
    if not password or password == "replace_with_your_local_password":
        raise RuntimeError("Set your local MYSQL_PASSWORD in .env")
    connection = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        database=os.getenv("MYSQL_DATABASE", "upi_bank"),
        user=os.getenv("MYSQL_USER", "upi_loader"),
        password=password,
        connection_timeout=10,
        autocommit=False,
    )
    cursor = connection.cursor()
    try:
        processed = 0
        seen = set()
        batch = []
        with CSV_PATH.open(newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                txn = row["transaction_id"]
                if txn in seen:
                    raise ValueError(f"Duplicate source transaction ID: {txn}")
                seen.add(txn)
                batch.append(parse_row(row))
                if len(batch) == 500:
                    cursor.executemany(UPSERT, batch)
                    processed += len(batch)
                    batch.clear()
            if batch:
                cursor.executemany(UPSERT, batch)
                processed += len(batch)
        cursor.execute("SELECT COUNT(*) FROM bank_transactions")
        count = cursor.fetchone()[0]
        connection.commit()
        print(f"CSV records processed: {processed}")
        print(f"Total rows in bank_transactions: {count}")
        print("Bank load committed successfully.")
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()

if __name__ == "__main__":
    load()
