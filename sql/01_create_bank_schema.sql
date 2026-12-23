CREATE DATABASE IF NOT EXISTS upi_bank
    CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;

USE upi_bank;

-- Source snapshot: one record per transaction; monetary amounts in integer paise.
-- All DATETIME columns are UTC (conversion occurs during Python import).
CREATE TABLE IF NOT EXISTS bank_transactions (
    transaction_id VARCHAR(32) PRIMARY KEY,
    bank_event_id VARCHAR(32) NOT NULL UNIQUE,
    bank_id VARCHAR(20) NOT NULL,
    debit_status VARCHAR(20) NOT NULL,
    debited_amount_paise BIGINT UNSIGNED NOT NULL,
    beneficiary_status VARCHAR(20) NOT NULL,
    reversal_status VARCHAR(20) NOT NULL,
    reversal_amount_paise BIGINT UNSIGNED NOT NULL,
    reversed_at DATETIME(6) NULL,
    updated_at DATETIME(6) NOT NULL,
    CONSTRAINT chk_reversal_amount CHECK (reversal_amount_paise <= debited_amount_paise),
    KEY idx_bank_updated_at (updated_at, transaction_id),
    KEY idx_bank_status (bank_id, debit_status)
);
