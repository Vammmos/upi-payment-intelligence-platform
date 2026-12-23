# Phase 2: Local sources

Run from project root after generating Phase 1 data.

1. Activate the existing .venv.
2. Install dependencies: `python -m pip install -r requirements.txt`.
3. Start API: `python -m uvicorn src.api:app --host 127.0.0.1 --port 8000`.
4. Visit http://127.0.0.1:8000/docs and http://127.0.0.1:8000/health.
5. Install MySQL Community Server 8.0.19+ (or 8.4 LTS) and MySQL Workbench if not installed.
6. Connect as root in Workbench; execute sql/01_create_bank_schema.sql.
7. Create a local user with SELECT, INSERT, UPDATE on upi_bank.bank_transactions. Replace the password placeholder:

```sql
CREATE USER 'upi_loader'@'127.0.0.1' IDENTIFIED BY 'YOUR_PRIVATE_STRONG_PASSWORD';
GRANT SELECT, INSERT, UPDATE ON upi_bank.bank_transactions TO 'upi_loader'@'127.0.0.1';
```

8. Copy .env.example to .env and edit the password (never commit .env).
9. Run `python src/load_bank_data.py` twice. For the initial 10,000-row snapshot, both times the stored row count should be 10,000.
10. Run sql/02_validate_bank.sql in Workbench.
11. Run `python -m unittest discover -s tests -v`.

API uses stable sorting on updated_at plus transaction_id, offset pagination, and optional incremental timestamp filters (exclusive lower, inclusive upper). Keep the snapshot unchanged during a pagination run. Restart after regenerating the snapshot. API response has 'data' and a 'next' URL (null on the last page). All source timestamps include timezones; MySQL stores normalized UTC DATETIME values. Future ADF watermarks must use UTC. The loader performs guarded upserts, not deletes, and assumes a stable bank_event_id per transaction. It does not generate historical bank events.

Keep source data and secrets ignored by Git. Use a dedicated read-only database account for ADF in Phase 4. Localhost is reachable via a self-hosted integration runtime installed on the same Windows PC; no public port forwarding needed.

API and parser unit tests are local; the real MySQL import needs user-side MySQL setup.
