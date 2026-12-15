-- Two-step payments: authorize (hold the money in a clearing account), then capture, void, or
-- let the hold expire. A plain charge is still one step (status 'succeeded').
--
-- Expand-only, like 0003, so the previous release keeps running while this applies:
--   * new columns are nullable: a catalog change, no rewrite;
--   * the widened CHECKs replace the old ones NOT VALID (no scan under the exclusive lock) and are
--     validated in 0006, under a lock that lets writes continue;
--   * the partial index the expiry sweep needs is built CONCURRENTLY in 0006.
SET LOCAL lock_timeout = '5s';

ALTER TABLE payments ADD COLUMN captured_minor BIGINT;         -- captured amount (<= amount_minor)
ALTER TABLE payments ADD COLUMN authorized_until TIMESTAMPTZ;  -- the hold expires after this
ALTER TABLE payments ADD COLUMN settle_key TEXT;               -- idempotency key of the capture/void
ALTER TABLE payments ADD COLUMN settled_version TEXT;          -- git SHA of the pod that captured/voided/expired it
ALTER TABLE payments ADD COLUMN settled_at TIMESTAMPTZ;

ALTER TABLE payments DROP CONSTRAINT payments_status_check;
ALTER TABLE payments ADD CONSTRAINT payments_status_check
  CHECK (status IN ('succeeded', 'declined', 'authorized', 'captured', 'voided', 'expired')) NOT VALID;

ALTER TABLE journal_entries DROP CONSTRAINT journal_entries_kind_check;
ALTER TABLE journal_entries ADD CONSTRAINT journal_entries_kind_check
  CHECK (kind IN ('charge', 'correction', 'authorization', 'capture', 'release')) NOT VALID;

ALTER TABLE corrections DROP CONSTRAINT corrections_kind_check;
ALTER TABLE corrections ADD CONSTRAINT corrections_kind_check
  CHECK (kind IN ('fee_adjustment', 'duplicate_reversal', 'hold_release')) NOT VALID;

-- payments-api moves an authorization to its final state; only these columns, nothing else.
GRANT UPDATE (status, captured_minor, fee_minor, settle_key, settled_version, settled_at) ON payments TO tally_api;
