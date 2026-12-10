-- Batch 2: incremental load (10 new customers/accounts/transactions + SCD Type 2 updates).

BEGIN;

INSERT INTO customers (customer_id, first_name, last_name, date_of_birth, email, phone, kyc_status)
VALUES
    (51, 'Priya', 'Reed', '2002-09-04', 'priya.reed51@bank.example', '5559010256', 'VERIFIED'),
    (52, 'Kavya', 'Nair', '1985-08-09', 'kavya.nair52@bank.example', '5551992583', 'VERIFIED'),
    (53, 'Daniel', 'Hayes', '1963-05-07', 'daniel.hayes53@bank.example', '5553937099', 'REJECTED'),
    (54, 'Priya', 'Carter', '1995-08-13', 'priya.carter54@bank.example', '5559311162', 'VERIFIED'),
    (55, 'Kavya', 'Carter', '1960-10-30', 'kavya.carter55@bank.example', '5556006190', 'VERIFIED'),
    (56, 'Mateo', 'Foster', '2000-10-05', 'mateo.foster56@bank.example', '5559796605', 'REJECTED'),
    (57, 'Ethan', 'Mehta', '2001-12-27', 'ethan.mehta57@bank.example', '5555577446', 'VERIFIED'),
    (58, 'Neha', 'Nair', '1974-07-30', 'neha.nair58@bank.example', '5558699307', 'PENDING'),
    (59, 'Priya', 'Patel', '1990-03-30', 'priya.patel59@bank.example', '5555949685', 'VERIFIED'),
    (60, 'Priya', 'Collins', '1996-05-18', 'priya.collins60@bank.example', '5558175669', 'PENDING')
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO accounts (account_id, customer_id, account_type, balance, currency, status, opened_date)
VALUES
    (1101, 51, 'SAVINGS', 167347.04, 'USD', 'CLOSED', '2017-01-26'),
    (1102, 52, 'SAVINGS', 80968.06, 'USD', 'CLOSED', '2017-10-13'),
    (1103, 53, 'SAVINGS', 95955.24, 'USD', 'ACTIVE', '2020-01-04'),
    (1104, 54, 'CURRENT', 75556.27, 'USD', 'ACTIVE', '2023-02-08'),
    (1105, 55, 'CREDIT', 65462.13, 'USD', 'ACTIVE', '2019-01-12'),
    (1106, 56, 'CREDIT', 15624.87, 'USD', 'ACTIVE', '2016-04-29'),
    (1107, 57, 'CURRENT', 40013.23, 'USD', 'ACTIVE', '2022-09-11'),
    (1108, 58, 'CREDIT', 172603.57, 'USD', 'ACTIVE', '2022-03-01'),
    (1109, 59, 'CURRENT', 153694.90, 'USD', 'ACTIVE', '2017-06-16'),
    (1110, 60, 'SAVINGS', 38381.07, 'USD', 'CLOSED', '2023-05-21')
ON CONFLICT (account_id) DO NOTHING;

INSERT INTO transactions (transaction_id, account_id, transaction_type, amount, transaction_ts, channel, status)
VALUES
    (50251, 1101, 'CREDIT', 10399.06, '2026-08-23 07:48:32', 'BRANCH', 'REVERSED'),
    (50252, 1102, 'DEBIT', 19047.68, '2026-09-05 01:18:41', 'ATM', 'REVERSED'),
    (50253, 1103, 'CREDIT', 13206.69, '2026-08-05 03:01:11', 'ATM', 'REVERSED'),
    (50254, 1104, 'DEBIT', 1548.64, '2026-08-23 04:06:54', 'UPI', 'REVERSED'),
    (50255, 1105, 'DEBIT', 4117.61, '2026-09-21 23:05:48', 'BRANCH', 'SUCCESS'),
    (50256, 1106, 'DEBIT', 17924.36, '2026-08-17 11:03:06', 'ATM', 'REVERSED'),
    (50257, 1107, 'CREDIT', 20218.26, '2026-08-14 00:34:25', 'UPI', 'REVERSED'),
    (50258, 1108, 'CREDIT', 11422.68, '2026-07-06 14:32:11', 'BRANCH', 'SUCCESS'),
    (50259, 1109, 'DEBIT', 9901.74, '2026-09-18 06:28:26', 'ATM', 'SUCCESS'),
    (50260, 1110, 'DEBIT', 1137.02, '2026-08-03 10:48:37', 'ATM', 'REVERSED')
ON CONFLICT (transaction_id) DO NOTHING;

-- SCD Type 2 updates for incremental CDC testing
UPDATE customers SET kyc_status = 'VERIFIED', updated_at = CURRENT_TIMESTAMP WHERE customer_id = 1;
UPDATE customers SET kyc_status = 'VERIFIED', phone = '5550199002', updated_at = CURRENT_TIMESTAMP WHERE customer_id = 2;
UPDATE customers SET email = 'customer3.updated@bank.example', updated_at = CURRENT_TIMESTAMP WHERE customer_id = 3;

UPDATE accounts SET status = 'CLOSED', updated_at = CURRENT_TIMESTAMP WHERE account_id = 1001;
UPDATE accounts SET account_type = 'CREDIT', updated_at = CURRENT_TIMESTAMP WHERE account_id = 1002;
UPDATE accounts SET status = 'FROZEN', updated_at = CURRENT_TIMESTAMP WHERE account_id = 1003;

COMMIT;
