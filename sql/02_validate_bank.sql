USE upi_bank;
SELECT COUNT(*) AS total_rows,
       COUNT(DISTINCT transaction_id) AS unique_transactions
FROM bank_transactions;

SELECT * FROM bank_transactions ORDER BY transaction_id LIMIT 10;

SELECT debit_status, COUNT(*) AS payments,
       SUM(debited_amount_paise) / 100.0 AS debited_rupees
FROM bank_transactions GROUP BY debit_status;

SELECT reversal_status, COUNT(*) AS payments
FROM bank_transactions GROUP BY reversal_status;

SELECT transaction_id, bank_id, debited_amount_paise / 100.0 AS debited_rupees
FROM bank_transactions
WHERE debit_status = 'DEBITED'
  AND beneficiary_status = 'NOT_CREDITED'
  AND reversal_status = 'PENDING'
ORDER BY transaction_id LIMIT 20;

SELECT MIN(updated_at) AS earliest_update_utc,
       MAX(updated_at) AS latest_update_utc
FROM bank_transactions;
