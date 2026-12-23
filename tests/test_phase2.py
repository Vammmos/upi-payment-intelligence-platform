import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from fastapi.testclient import TestClient
from src.api import create_app
from src.load_bank_data import mysql_datetime, parse_row

class SourceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        path = Path(self.temp.name) / "app.json"
        rows = [
            {"transaction_id": "TXN2", "updated_at": "2026-12-22T10:00:00+05:30"},
            {"transaction_id": "TXN1", "updated_at": "2026-12-21T10:00:00+05:30"},
            {"transaction_id": "TXN3", "updated_at": "2026-12-22T10:00:00+05:30"},
        ]
        path.write_text(json.dumps(rows))
        self.client = self.enterContext(TestClient(create_app(path)))

    def test_pagination(self):
        page = self.client.get("/transactions?limit=1").json()
        ids = []
        while True:
            ids.extend(r["transaction_id"] for r in page["data"])
            if not page["next"]:
                break
            page = self.client.get(page["next"]).json()
        self.assertEqual(ids, ["TXN1", "TXN2", "TXN3"])

    def test_incremental_window(self):
        result = self.client.get("/transactions", params={
            "updated_after": "2026-12-21T04:30:00Z",
            "updated_before": "2026-12-22T04:30:00Z"
        }).json()
        self.assertEqual(result["total"], 2)
        self.assertEqual([r["transaction_id"] for r in result["data"]], ["TXN2", "TXN3"])

    def test_health_and_lookup(self):
        self.assertEqual(self.client.get("/health").json()["records"], 3)
        self.assertEqual(self.client.get("/transactions/TXN1").status_code, 200)
        self.assertEqual(self.client.get("/transactions/unknown").status_code, 404)
        self.assertEqual(self.client.get("/transactions?limit=0").status_code, 422)
        self.assertEqual(self.client.get("/transactions?updated_after=2026-12-01").status_code, 400)

    def test_mysql_timestamp_and_amount(self):
        self.assertEqual(mysql_datetime("2026-12-22T10:00:00+05:30"), datetime(2026,12,22,4,30))
        self.assertIsNone(mysql_datetime(""))
        with self.assertRaises(ValueError):
            parse_row({"debited_amount_paise": "100", "reversal_amount_paise": "200", "transaction_id": "bad"})

if __name__ == "__main__":
    unittest.main()
