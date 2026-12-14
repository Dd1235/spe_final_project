-- Corrections: compensating journal entries posted by cmd/remediate after a bad release.
-- The ledger is append-only, so a wrong charge is never edited; it is offset by a new entry.
--
-- Expand-only, so pods on the previous release keep working while this runs:
--   * ADD COLUMN with a constant default is a catalog change in PostgreSQL 11+, not a rewrite;
--   * the CHECK is added NOT VALID (no scan under the exclusive lock) and validated in 0004,
--     which only takes a lock that lets writes continue;
--   * lock_timeout makes the migration give up instead of queueing every write behind it while it
--     waits for a long transaction; the Job retries.
SET LOCAL lock_timeout = '5s';

ALTER TABLE journal_entries ADD COLUMN kind TEXT NOT NULL DEFAULT 'charge';
ALTER TABLE journal_entries ADD COLUMN event_id UUID;  -- set on corrections: the event that projects them
ALTER TABLE journal_entries ADD CONSTRAINT journal_entries_kind_check
  CHECK (kind IN ('charge', 'correction')) NOT VALID;

CREATE TABLE corrections (
  id              UUID PRIMARY KEY,
  payment_id      UUID NOT NULL REFERENCES payments(id),
  kind            TEXT NOT NULL CHECK (kind IN ('fee_adjustment', 'duplicate_reversal')),
  entry_id        UUID NOT NULL REFERENCES journal_entries(id),
  fee_delta_minor BIGINT NOT NULL DEFAULT 0,   -- added to payments.fee_minor to get the fee charged
  bad_version     TEXT NOT NULL,               -- the release whose damage this repairs
  reason          TEXT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (payment_id, kind)                    -- re-running a remediation corrects nothing twice
);

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'tally_remediator') THEN
    CREATE ROLE tally_remediator NOLOGIN;
  END IF;
END $$;
GRANT USAGE ON SCHEMA public TO tally_remediator;
GRANT SELECT ON payments, journal_entries, postings, corrections TO tally_remediator;
GRANT INSERT ON journal_entries, postings, outbox, corrections TO tally_remediator;
GRANT USAGE ON SEQUENCE postings_id_seq, outbox_id_seq TO tally_remediator;
GRANT SELECT ON corrections TO tally_reconciler;
