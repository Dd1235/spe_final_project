-- Least-privilege group roles. Vault's database secrets engine creates short-lived login roles
-- that are members of exactly one of these ("IN ROLE tally_api"), so a leaked payments-api
-- credential cannot, say, rewrite merchant balances.
DO $$
DECLARE r TEXT;
BEGIN
  FOREACH r IN ARRAY ARRAY['tally_api', 'tally_relay', 'tally_projector', 'tally_reconciler'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
      EXECUTE format('CREATE ROLE %I NOLOGIN', r);
    END IF;
  END LOOP;
END $$;

GRANT USAGE ON SCHEMA public TO tally_api, tally_relay, tally_projector, tally_reconciler;

-- payments-api: writes payments + ledger + outbox in one transaction, reads for the status page.
GRANT SELECT, INSERT ON payments, journal_entries, postings, outbox TO tally_api;
GRANT SELECT ON merchant_balances TO tally_api;
GRANT USAGE ON SEQUENCE postings_id_seq, outbox_id_seq TO tally_api;

-- outbox-relay: claims and marks outbox rows.
GRANT SELECT, UPDATE ON outbox TO tally_relay;

-- balance-projector: dedupe table + projection.
GRANT SELECT, INSERT ON processed_events TO tally_projector;
GRANT SELECT, INSERT, UPDATE ON merchant_balances TO tally_projector;

-- reconciler: read-only.
GRANT SELECT ON ALL TABLES IN SCHEMA public TO tally_reconciler;
