"""Generate reproducible, fictional UPI source snapshots, as of an IST date."""
import argparse
import csv
import json
import random
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))
SCENARIOS = [
    "success", "failed_no_debit", "p2p_credit_missing", "p2m_confirmation_missing",
    "reversed_on_time", "reversed_late", "pending", "duplicate_merchant_record",
    "amount_mismatch", "refund_completed", "refund_overdue", "refund_partial",
]
WEIGHTS = [84, 3, 1, 1, 2, 1, 2, 1, 1, 2, 1, 1]
MERCHANT_COLUMNS = [
    "merchant_event_id", "transaction_id", "merchant_id", "amount_paise",
    "confirmation_status", "confirmed_at", "updated_at"
]

def iso(value):
    return value.isoformat(timespec="seconds") if value else None

def write_csv(path, rows, columns=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns or list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

def write_json(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")

def generate(count, seed, as_of, output):
    if count < len(SCENARIOS):
        raise ValueError(f"Use at least {len(SCENARIOS)} transactions")
    rng = random.Random(seed)
    cutoff = datetime.combine(as_of, time(23, 59, 59), IST)
    app, bank, refunds, expected = [], [], [], []
    merchants = defaultdict(list)

    for i in range(count):
        scenario = SCENARIOS[i] if i < len(SCENARIOS) else rng.choices(SCENARIOS, WEIGHTS)[0]
        txn = f"TXN{i+1:08d}"
        days_ago = 0 if scenario == "pending" else rng.randint(10, 29)
        started = datetime.combine(as_of - timedelta(days=days_ago), time(9), IST)
        started += timedelta(seconds=rng.randint(0, 8 * 3600))
        confirmed = started + timedelta(seconds=5)
        kind = ("P2P" if scenario == "p2p_credit_missing" else
                rng.choice(["P2P", "P2M"]) if scenario in
                {"success", "failed_no_debit", "pending", "reversed_on_time", "reversed_late"}
                else "P2M")
        amount = rng.randint(10, 5000) * 100
        bank_id = f"BANK_{rng.choice('ABCDE')}"
        merchant_id = f"M{rng.randint(1, 50):04d}" if kind == "P2M" else None
        successful = scenario in {"success", "duplicate_merchant_record", "amount_mismatch",
                                  "refund_completed", "refund_overdue", "refund_partial"}
        debited = scenario not in {"pending", "failed_no_debit"}
        reversed_at = None
        if scenario.startswith("reversed_"):
            deadline = 1 if kind == "P2P" else 5
            lag = deadline if scenario == "reversed_on_time" else deadline + 2
            reversed_at = started + timedelta(days=lag)
        app_status = "SUCCESS" if successful else "PENDING" if scenario == "pending" else "FAILED"
        app.append({
            "transaction_id": txn, "customer_id": f"C{rng.randint(1, 5000):05d}",
            "transaction_type": kind, "bank_id": bank_id, "merchant_id": merchant_id,
            "amount_paise": amount, "currency": "INR",
            "app_status": app_status,
            "failure_reason": ("TECHNICAL_FAILURE" if debited and not successful else
                               "DECLINED" if scenario == "failed_no_debit" else None),
            "initiated_at": iso(started), "updated_at": iso(confirmed)
        })
        bank.append({
            "bank_event_id": f"BE{i+1:08d}", "transaction_id": txn, "bank_id": bank_id,
            "debit_status": "DEBITED" if debited else "NOT_DEBITED",
            "debited_amount_paise": amount if debited else 0,
            "beneficiary_status": ("CREDITED" if successful else "NOT_CREDITED" if debited else "NOT_APPLICABLE"),
            "reversal_status": ("COMPLETED" if reversed_at else "PENDING" if debited and not successful else "NOT_REQUIRED"),
            "reversal_amount_paise": amount if reversed_at else 0,
            "reversed_at": iso(reversed_at), "updated_at": iso(reversed_at or confirmed)
        })
        if kind == "P2M" and successful:
            record = {
                "merchant_event_id": f"ME{i+1:08d}", "transaction_id": txn,
                "merchant_id": merchant_id,
                "amount_paise": amount + 100 if scenario == "amount_mismatch" else amount,
                "confirmation_status": "CONFIRMED", "confirmed_at": iso(confirmed),
                "updated_at": iso(confirmed),
            }
            rows = merchants[str(confirmed.date())]
            rows.append(record)
            if scenario == "duplicate_merchant_record":
                rows.append(record.copy())  # Exact duplicate, NOT a second monetary movement.
        if scenario.startswith("refund_"):
            requested = started + timedelta(days=1)
            completed = requested + timedelta(days=2) if scenario != "refund_overdue" else None
            refund_amount = amount // 2 if scenario == "refund_partial" else amount
            refunds.append({
                "refund_id": f"RF{i+1:08d}", "transaction_id": txn,
                "refund_type": "MERCHANT_REFUND", "requested_amount_paise": refund_amount,
                "refunded_amount_paise": refund_amount if completed else 0,
                "refund_status": "COMPLETED" if completed else "PENDING",
                "requested_at": iso(requested), "completed_at": iso(completed),
                "updated_at": iso(completed or requested),
            })
        expected.append({"transaction_id": txn, "scenario": scenario})
        assert confirmed <= cutoff and (reversed_at is None or reversed_at <= cutoff)

    output = Path(output)
    merchant_dir = output / "merchant"
    merchant_dir.mkdir(parents=True, exist_ok=True)
    # Replace this generator's previous daily exports only, preserving unrelated files.
    for old in merchant_dir.glob("merchant_????-??-??.csv"):
        old.unlink()
    write_json(output / "app" / "transactions.json", app)
    write_csv(output / "bank" / "bank_transactions.csv", bank)
    for day, rows in sorted(merchants.items()):
        write_csv(merchant_dir / f"merchant_{day}.csv", rows, MERCHANT_COLUMNS)
    write_json(output / "refunds" / "refunds.json", refunds)
    write_json(output / "test_only" / "expected_scenarios.json", expected)
    write_json(output / "manifest.json", {
        "synthetic": True, "seed": seed, "as_of_date_ist": str(as_of),
        "transactions": len(app), "bank_rows": len(bank),
        "merchant_rows": sum(map(len, merchants.values())),
        "refund_rows": len(refunds),
    })
    print((output / "manifest.json").read_text(), end="")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--as-of", type=date.fromisoformat, required=True)
    parser.add_argument("--output", type=Path, default=Path("data/source"))
    args = parser.parse_args()
    generate(args.count, args.seed, args.as_of, args.output)

