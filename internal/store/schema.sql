-- PayOnce schema. Money is always an integer number of paise; there are no floats.

-- ---------------------------------------------------------------- ledger
CREATE TABLE IF NOT EXISTS accounts (
    id      text PRIMARY KEY,
    kind    text NOT NULL CHECK (kind IN ('asset', 'liability', 'revenue')),
    -- Cached only for merchants, whose balance must be checked under a lock
    -- before a payout. System accounts are touched by every posting, so caching
    -- their balance would make one row a bottleneck for the whole system.
    -- Stored as "amount we owe the merchant", i.e. credits minus debits.
    balance bigint
);

CREATE TABLE IF NOT EXISTS ledger_tx (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- Names the business fact ("capture:pay_1"), not the message that carried
    -- it. This is what makes a second posting impossible.
    business_key text NOT NULL UNIQUE,
    kind         text NOT NULL,
    reference    text NOT NULL,
    amount       bigint NOT NULL CHECK (amount > 0),
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS ledger_tx_reference ON ledger_tx (reference);

CREATE TABLE IF NOT EXISTS entries (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tx_id      bigint NOT NULL REFERENCES ledger_tx (id),
    account_id text   NOT NULL REFERENCES accounts (id),
    amount     bigint NOT NULL CHECK (amount <> 0) -- positive = debit, negative = credit
);
CREATE INDEX IF NOT EXISTS entries_tx ON entries (tx_id);

-- Checked at COMMIT, once all the entries of a transaction exist.
CREATE OR REPLACE FUNCTION assert_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    tx bigint;
    total numeric;
    n int;
BEGIN
    IF TG_TABLE_NAME = 'entries' THEN tx := NEW.tx_id; ELSE tx := NEW.id; END IF;
    SELECT coalesce(sum(amount), 0), count(*) INTO total, n FROM entries WHERE tx_id = tx;
    IF n < 2 OR total <> 0 THEN
        RAISE EXCEPTION 'ledger transaction % is unbalanced: % entries summing to %', tx, n, total
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION forbid_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only; post a correcting transaction instead', TG_TABLE_NAME
        USING ERRCODE = 'integrity_constraint_violation';
END $$;

DROP TRIGGER IF EXISTS tx_balanced ON ledger_tx;
CREATE CONSTRAINT TRIGGER tx_balanced AFTER INSERT ON ledger_tx
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION assert_balanced();
DROP TRIGGER IF EXISTS entries_balanced ON entries;
CREATE CONSTRAINT TRIGGER entries_balanced AFTER INSERT ON entries
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION assert_balanced();
DROP TRIGGER IF EXISTS tx_append_only ON ledger_tx;
CREATE TRIGGER tx_append_only BEFORE UPDATE OR DELETE ON ledger_tx
    FOR EACH ROW EXECUTE FUNCTION forbid_change();
DROP TRIGGER IF EXISTS entries_append_only ON entries;
CREATE TRIGGER entries_append_only BEFORE UPDATE OR DELETE ON entries
    FOR EACH ROW EXECUTE FUNCTION forbid_change();

INSERT INTO accounts (id, kind) VALUES
    ('gateway_clearing',   'asset'),
    ('bank',               'asset'),
    ('payouts_in_transit', 'liability'),
    ('fee_revenue',        'revenue')
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------- work queues
CREATE TABLE IF NOT EXISTS payments (
    id          text PRIMARY KEY,
    merchant_id text   NOT NULL,
    captured    bigint NOT NULL CHECK (captured > 0),
    refunded    bigint NOT NULL DEFAULT 0 CHECK (refunded BETWEEN 0 AND captured)
);

CREATE TABLE IF NOT EXISTS inbox (
    seq             bigint GENERATED ALWAYS AS IDENTITY,
    event_id        text PRIMARY KEY,
    kind            text   NOT NULL,
    business_key    text   NOT NULL,
    payment_id      text   NOT NULL,
    merchant_id     text   NOT NULL,
    amount          bigint NOT NULL,
    body_hash       bytea  NOT NULL,
    status          text   NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'parked', 'done', 'rejected')),
    note            text,
    attempts        int    NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    deliveries      int    NOT NULL DEFAULT 1,
    conflicts       int    NOT NULL DEFAULT 0,
    was_parked      boolean NOT NULL DEFAULT false,
    received_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    processed_at    timestamptz
);
CREATE INDEX IF NOT EXISTS inbox_ready ON inbox (next_attempt_at, seq) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS inbox_payment ON inbox (payment_id);

-- A payout row is also its own outbox message: it is written in the same
-- transaction that reserves the money, and a worker later carries it to the bank.
CREATE TABLE IF NOT EXISTS payouts (
    id              text PRIMARY KEY,
    merchant_id     text   NOT NULL,
    idempotency_key text   NOT NULL,
    amount          bigint NOT NULL CHECK (amount > 0),
    status          text   NOT NULL DEFAULT 'requested'
                    CHECK (status IN ('requested', 'paid', 'declined')),
    attempts        int    NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (merchant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS payouts_ready ON payouts (next_attempt_at) WHERE status = 'requested';

CREATE TABLE IF NOT EXISTS chaos (
    only_row   boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    crash_rate double precision NOT NULL DEFAULT 0 CHECK (crash_rate BETWEEN 0 AND 0.5),
    only_point text -- crash only here when set; otherwise at a random point
);
-- Databases created before this column existed.
ALTER TABLE chaos ADD COLUMN IF NOT EXISTS only_point text;
INSERT INTO chaos DEFAULT VALUES ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------- the outside world
-- Simulated third parties. PayOnce never reads these tables while processing;
-- only the simulators write them and only the auditor compares against them.
CREATE SCHEMA IF NOT EXISTS provider;
CREATE TABLE IF NOT EXISTS provider.events (
    event_id     text PRIMARY KEY,
    business_key text   NOT NULL UNIQUE,
    kind         text   NOT NULL,
    amount       bigint NOT NULL,
    body         bytea  NOT NULL,
    acked        boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS provider_unacked ON provider.events (event_id) WHERE NOT acked;

CREATE SCHEMA IF NOT EXISTS bank;
CREATE TABLE IF NOT EXISTS bank.transfers (
    idempotency_key text PRIMARY KEY,
    amount          bigint NOT NULL,
    outcome         text   NOT NULL CHECK (outcome IN ('paid', 'declined')),
    requests        int    NOT NULL DEFAULT 1
);
