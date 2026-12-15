-- Current transactions from the CDC-maintained Iceberg table.
-- The table is created and updated by the financial_transactions_cdc_merge Glue job
-- (src/financial_lakehouse/cdc.py). Deletes are soft: rows keep is_deleted = true so that
-- late or replayed change batches cannot bring them back. This view hides them.

CREATE OR REPLACE VIEW financial_lakehouse_db.current_financial_transactions AS
SELECT
    transaction_id,
    investor_id,
    investor_name,
    city,
    state,
    folio_id,
    amc_id,
    scheme_id,
    scheme_name,
    transaction_type,
    amount_inr,
    currency,
    payment_mode,
    transaction_date,
    status,
    created_at,
    last_op,
    change_seq,
    updated_at
FROM financial_lakehouse_db.silver_financial_transactions_cdc
WHERE is_deleted = false;
