-- Set current catalog and schema to the deployed target before running.
SELECT customer_id, segment, __START_AT, __END_AT FROM silver_customer_history ORDER BY customer_id, __START_AT;
SELECT * FROM gold_daily_branch ORDER BY date, branch_id;
SELECT * FROM gold_reconciliation WHERE status <> 'PASS';
SELECT * FROM quarantine_transactions;
SELECT * FROM quarantine_customers;
