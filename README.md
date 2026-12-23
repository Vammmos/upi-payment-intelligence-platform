# UPI Payment Reconciliation, Failure Analytics & Refund Intelligence Platform

A data engineering portfolio project using fictional transactions only.

## Phase 1: Source data generator
Python 3.10+; no third-party dependencies for this phase.

From the project root:
```powershell
python src/generate_data.py --count 10000 --seed 42 --as-of 2026-12-23
python -m unittest discover -s tests -v
```

Sources are snapshots at the supplied as-of date, not real event feeds yet.
- App JSON will feed a mock REST API.
- Bank CSV will be imported into MySQL.
- Merchant CSVs simulate daily exports.
- Refund JSON models ordinary merchant refunds, distinct from failed payment reversals.
- test_only/expected_scenarios.json is an oracle for tests, not a production input.
- manifest.json contains record counts and generation parameters.

All money is stored in integer paise (100 paise = INR 1), and time is ISO 8601 in IST.
At least one example of each scenario is generated. Daily files are grouped by merchant confirmation date.
Duplicate merchant rows intentionally repeat the same event ID and are not additional payments.
A partial merchant refund means a completed refund of only part of the original payment amount.

## Planned architecture
FastAPI + MySQL + CSV/JSON -> Azure Data Factory -> ADLS Gen2 -> Azure Databricks
(Bronze, Silver, reconciliation, Gold) -> Databricks SQL + Power BI.

## Regulatory reference
RBI circular RBI/2019-20/67, dated 20 September 2019:
https://www.rbi.org.in/scripts/NotificationUser.aspx?Id=11693

The simulated rule engine will use separate policies for UPI failed-payment reversals and ordinary merchant refunds.
This is an educational project, not a real financial compliance system.

## Status
Phase 1 source generator and basic tests only. Cloud infrastructure, API, database, and reconciliation are upcoming.
