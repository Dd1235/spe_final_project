-- tally:no-transaction
-- Statements that must not run in a transaction block. Idempotent, because a crash part way
-- through re-runs the file.

-- Scans journal_entries under SHARE UPDATE EXCLUSIVE: inserts and updates carry on.
ALTER TABLE journal_entries VALIDATE CONSTRAINT journal_entries_kind_check;

-- Blast-radius queries select by release. CONCURRENTLY builds without blocking writes. If a build
-- fails it leaves an INVALID index that IF NOT EXISTS would skip: drop it by hand, then re-run.
CREATE INDEX CONCURRENTLY IF NOT EXISTS payments_app_version ON payments (app_version);
