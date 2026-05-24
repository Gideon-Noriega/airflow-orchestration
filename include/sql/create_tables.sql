-- Warehouse tables for the data pipeline
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS raw.transactions (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(64) UNIQUE NOT NULL,
    merchant_id VARCHAR(32) NOT NULL,
    amount DECIMAL(12, 2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP DEFAULT NOW(),
    raw_payload JSONB
);

CREATE TABLE IF NOT EXISTS warehouse.fact_transactions (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(64) UNIQUE NOT NULL,
    merchant_id VARCHAR(32) NOT NULL,
    amount_usd DECIMAL(12, 2) NOT NULL,
    original_amount DECIMAL(12, 2) NOT NULL,
    original_currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    is_fraud BOOLEAN DEFAULT FALSE,
    fraud_score DECIMAL(5, 4),
    transaction_date DATE NOT NULL,
    created_at TIMESTAMP NOT NULL,
    loaded_at TIMESTAMP DEFAULT NOW()
) PARTITION BY RANGE (transaction_date);

CREATE TABLE IF NOT EXISTS warehouse.dim_merchants (
    merchant_id VARCHAR(32) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    category VARCHAR(64),
    risk_tier VARCHAR(10),
    country VARCHAR(3),
    onboarded_at DATE,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_txn_merchant ON warehouse.fact_transactions(merchant_id);
CREATE INDEX IF NOT EXISTS idx_fact_txn_date ON warehouse.fact_transactions(transaction_date);
