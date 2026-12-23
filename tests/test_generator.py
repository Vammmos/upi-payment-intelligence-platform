import csv
import json
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from src.generate_data import generate, SCENARIOS

class GeneratorTests(unittest.TestCase):
    def test_sources_reproducible_and_consistent(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "first"
            other = Path(tmp) / "second"
            for path in (root, other):
                generate(100, 42, date(2026, 12, 23), path)
            self.assertEqual(
                (root / "app/transactions.json").read_bytes(),
                (other / "app/transactions.json").read_bytes()
            )
            apps = json.loads((root / "app/transactions.json").read_text())
            with (root / "bank/bank_transactions.csv").open() as f:
                banks = list(csv.DictReader(f))
            ids = {r["transaction_id"] for r in apps}
            self.assertEqual(len(ids), 100)
            self.assertEqual(ids, {r["transaction_id"] for r in banks})
            merchants = []
            for path in (root / "merchant").glob("merchant_*.csv"):
                with path.open() as f:
                    merchants.extend(csv.DictReader(f))
            merchant_ids = [r["merchant_event_id"] for r in merchants]
            self.assertLess(len(set(merchant_ids)), len(merchant_ids))
            self.assertTrue(all(r["transaction_id"] in ids for r in merchants))
            expected = json.loads((root / "test_only/expected_scenarios.json").read_text())
            self.assertTrue(set(SCENARIOS).issubset({r["scenario"] for r in expected}))
            for r in apps:
                self.assertLessEqual(datetime.fromisoformat(r["updated_at"]).date(), date(2026,12,23))
                self.assertGreater(r["amount_paise"], 0)
            refunds = json.loads((root / "refunds/refunds.json").read_text())
            self.assertTrue(all(r["transaction_id"] in ids for r in refunds))
            self.assertTrue(all(0 <= r["refunded_amount_paise"] <= r["requested_amount_paise"] for r in refunds))

if __name__ == "__main__":
    unittest.main()
