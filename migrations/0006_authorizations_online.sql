-- tally:no-transaction
-- Second half of 0005: statements that must not run in a transaction block. Idempotent.

ALTER TABLE payments VALIDATE CONSTRAINT payments_status_check;
ALTER TABLE journal_entries VALIDATE CONSTRAINT journal_entries_kind_check;
ALTER TABLE corrections VALIDATE CONSTRAINT corrections_kind_check;

-- The expiry sweep looks only at open holds; a partial index keeps that cheap as payments grow.
CREATE INDEX CONCURRENTLY IF NOT EXISTS payments_open_holds ON payments (authorized_until) WHERE status = 'authorized';
