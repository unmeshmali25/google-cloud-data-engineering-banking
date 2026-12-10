-- Batch 3: incremental load (10 new customers/accounts/transactions + multi-version SCD Type 2 updates).

BEGIN;

INSERT INTO customers (customer_id, first_name, last_name, date_of_birth, email, phone, kyc_status)
VALUES
    (61, 'Maya', 'Sharma', '2002-05-08', 'maya.sharma61@bank.example', '5551532422', 'PENDING'),
    (62, 'Vikram', 'Brooks', '1972-02-24', 'vikram.brooks62@bank.example', '5558052503', 'PENDING'),
    (63, 'Sophia', 'Kulkarni', '1993-11-12', 'sophia.kulkarni63@bank.example', '5557302286', 'VERIFIED'),
    (64, 'Kiran', 'Verma', '1991-03-14', 'kiran.verma64@bank.example', '5552990334', 'VERIFIED'),
    (65, 'Kiran', 'Gupta', '1971-06-04', 'kiran.gupta65@bank.example', '5554736121', 'VERIFIED'),
    (66, 'Aarav', 'Foster', '2001-07-15', 'aarav.foster66@bank.example', '5558115687', 'REJECTED'),
    (67, 'Anjali', 'Hayes', '2001-04-28', 'anjali.hayes67@bank.example', '5556807596', 'VERIFIED'),
    (68, 'Lucas', 'Reddy', '1970-02-14', 'lucas.reddy68@bank.example', '5551540516', 'REJECTED'),
    (69, 'Sneha', 'Patel', '1981-08-04', 'sneha.patel69@bank.example', '5554457475', 'VERIFIED'),
    (70, 'Neha', 'Collins', '1963-01-05', 'neha.collins70@bank.example', '5558490038', 'VERIFIED')
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO accounts (account_id, customer_id, account_type, balance, currency, status, opened_date)
VALUES
    (1111, 61, 'SAVINGS', 100626.11, 'USD', 'ACTIVE', '2017-08-17'),
    (1112, 62, 'CREDIT', 188620.99, 'USD', 'ACTIVE', '2023-09-14'),
    (1113, 63, 'SAVINGS', 126023.57, 'USD', 'ACTIVE', '2018-03-30'),
    (1114, 64, 'SAVINGS', 79794.03, 'USD', 'FROZEN', '2021-09-15'),
    (1115, 65, 'CREDIT', 59302.32, 'USD', 'ACTIVE', '2024-10-29'),
    (1116, 66, 'SAVINGS', 55338.58, 'USD', 'FROZEN', '2018-05-15'),
    (1117, 67, 'CURRENT', 139223.86, 'USD', 'ACTIVE', '2021-08-20'),
    (1118, 68, 'CREDIT', 156535.69, 'USD', 'ACTIVE', '2019-10-16'),
    (1119, 69, 'CREDIT', 11816.34, 'USD', 'CLOSED', '2018-11-11'),
    (1120, 70, 'CREDIT', 196472.57, 'USD', 'CLOSED', '2018-07-29')
ON CONFLICT (account_id) DO NOTHING;

INSERT INTO transactions (transaction_id, account_id, transaction_type, amount, transaction_ts, channel, status)
VALUES
    (50261, 1111, 'CREDIT', 10209.44, '2026-10-30 02:47:27', 'BRANCH', 'SUCCESS'),
    (50262, 1112, 'CREDIT', 6028.00, '2026-10-22 21:05:27', 'ONLINE', 'SUCCESS'),
    (50263, 1113, 'CREDIT', 22868.96, '2026-11-24 14:27:15', 'BRANCH', 'FAILED'),
    (50264, 1114, 'DEBIT', 9713.53, '2026-10-25 18:10:58', 'UPI', 'SUCCESS'),
    (50265, 1115, 'DEBIT', 23056.04, '2026-11-06 00:40:23', 'ATM', 'REVERSED'),
    (50266, 1116, 'DEBIT', 1293.16, '2026-11-06 14:51:54', 'ATM', 'SUCCESS'),
    (50267, 1117, 'DEBIT', 20117.24, '2026-11-27 01:10:09', 'UPI', 'FAILED'),
    (50268, 1118, 'DEBIT', 21737.50, '2026-11-02 07:51:47', 'ONLINE', 'SUCCESS'),
    (50269, 1119, 'DEBIT', 23429.31, '2026-10-12 09:21:59', 'BRANCH', 'SUCCESS'),
    (50270, 1120, 'DEBIT', 9918.82, '2026-10-24 05:40:53', 'ONLINE', 'SUCCESS')
ON CONFLICT (transaction_id) DO NOTHING;

-- SCD Type 2 multi-version updates
UPDATE customers SET email = 'customer1.v2@bank.example', updated_at = CURRENT_TIMESTAMP WHERE customer_id = 1;
UPDATE customers SET kyc_status = 'REJECTED', updated_at = CURRENT_TIMESTAMP WHERE customer_id = 51;

UPDATE accounts SET status = 'ACTIVE', updated_at = CURRENT_TIMESTAMP WHERE account_id = 1003;
UPDATE accounts SET status = 'CLOSED', updated_at = CURRENT_TIMESTAMP WHERE account_id = 1101;

COMMIT;
