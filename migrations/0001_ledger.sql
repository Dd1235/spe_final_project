-- Tally schema. Money is always BIGINT minor units (paise).

CREATE TABLE payments (
  id              UUID PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,      -- merchant-scoped key that enforces exactly-once
  client_key      TEXT NOT NULL,             -- the raw Idempotency-Key header (for audits and I4)
  request_hash    BYTEA NOT NULL,            -- same key + different body => 422
  customer_id     TEXT NOT NULL,
  merchant_id     TEXT NOT NULL,
  currency        TEXT NOT NULL DEFAULT 'INR',
  amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
  fee_minor       BIGINT NOT NULL CHECK (fee_minor >= 0),
  status          TEXT NOT NULL CHECK (status IN ('succeeded', 'declined')),
  decline_reason  TEXT,
  app_version     TEXT NOT NULL,             -- git SHA of the pod that wrote it
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX payments_created_at ON payments (created_at);
CREATE INDEX payments_client_key ON payments (client_key);

-- Deliberately not UNIQUE on payment_id: invariant I2 ("exactly one entry per succeeded payment")
-- is what proves the code never writes two, and the reconciler needs to be able to see it if it does.
CREATE TABLE journal_entries (
  id          UUID PRIMARY KEY,
  payment_id  UUID NOT NULL REFERENCES payments(id),
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX journal_entries_payment ON journal_entries (payment_id);

CREATE TABLE postings (
  id           BIGSERIAL PRIMARY KEY,
  entry_id     UUID NOT NULL REFERENCES journal_entries(id),
  account_id   TEXT NOT NULL,
  amount_minor BIGINT NOT NULL               -- signed: debit negative, credit positive
);
CREATE INDEX postings_entry ON postings (entry_id);
CREATE INDEX postings_account ON postings (account_id);

-- Defense in depth: a journal entry that does not sum to zero cannot commit.
CREATE FUNCTION check_entry_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF (SELECT COALESCE(SUM(amount_minor), 0) FROM postings WHERE entry_id = NEW.entry_id) <> 0 THEN
    RAISE EXCEPTION 'journal entry % is unbalanced', NEW.entry_id USING ERRCODE = 'check_violation';
  END IF;
  RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER postings_balanced
  AFTER INSERT OR UPDATE ON postings
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION check_entry_balanced();

CREATE TABLE outbox (
  id           BIGSERIAL PRIMARY KEY,
  event_id     UUID NOT NULL UNIQUE,
  payment_id   UUID NOT NULL,
  merchant_id  TEXT NOT NULL,                -- Kafka partition key
  payload      JSONB NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE processed_events (
  event_id     UUID PRIMARY KEY,
  payment_id   UUID NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX processed_events_payment ON processed_events (payment_id);

CREATE TABLE merchant_balances (
  merchant_id   TEXT PRIMARY KEY,
  balance_minor BIGINT NOT NULL,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
