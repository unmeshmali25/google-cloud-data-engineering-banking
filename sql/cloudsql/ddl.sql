-- PostgreSQL 15 OLTP schema for the core_banking Cloud SQL database.
-- Idempotent and safe to run via gcloud sql import sql under banking_app.

CREATE TABLE IF NOT EXISTS customers (
    customer_id    BIGINT PRIMARY KEY,
    first_name     VARCHAR(50)  NOT NULL,
    last_name      VARCHAR(50)  NOT NULL,
    date_of_birth  DATE         NOT NULL,
    email          VARCHAR(100) NOT NULL,
    phone          VARCHAR(15)  NOT NULL,
    kyc_status     VARCHAR(20)  NOT NULL CHECK (kyc_status IN ('PENDING', 'VERIFIED', 'REJECTED')),
    created_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id     BIGINT PRIMARY KEY,
    customer_id    BIGINT         NOT NULL REFERENCES customers(customer_id),
    account_type   VARCHAR(20)    NOT NULL CHECK (account_type IN ('SAVINGS', 'CURRENT', 'CREDIT')),
    balance        NUMERIC(15, 2) NOT NULL,
    currency       VARCHAR(3)     NOT NULL,
    status         VARCHAR(20)    NOT NULL CHECK (status IN ('ACTIVE', 'CLOSED', 'FROZEN')),
    opened_date    DATE           NOT NULL,
    created_at     TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at     TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id   BIGINT PRIMARY KEY,
    account_id       BIGINT         NOT NULL REFERENCES accounts(account_id),
    transaction_type VARCHAR(20)    NOT NULL CHECK (transaction_type IN ('DEBIT', 'CREDIT')),
    amount           NUMERIC(15, 2) NOT NULL CHECK (amount > 0),
    transaction_ts   TIMESTAMP      NOT NULL,
    channel          VARCHAR(20)    NOT NULL CHECK (channel IN ('ATM', 'UPI', 'ONLINE', 'BRANCH')),
    status           VARCHAR(20)    NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'REVERSED')),
    created_at       TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at       TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_customers_updated_at    ON customers (updated_at);
CREATE INDEX IF NOT EXISTS idx_accounts_updated_at     ON accounts (updated_at);
CREATE INDEX IF NOT EXISTS idx_accounts_customer_id    ON accounts (customer_id);
CREATE INDEX IF NOT EXISTS idx_transactions_updated_at ON transactions (updated_at);
CREATE INDEX IF NOT EXISTS idx_transactions_account_id ON transactions (account_id);
