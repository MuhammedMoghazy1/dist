-- CockroachDB v23.1 Distributed Schema: Simple Banking Transfer System
-- Uses UUID primary keys and hash-sharded timestamp indexes to avoid write hotspots.

CREATE TABLE IF NOT EXISTS accounts (
    account_id  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_name  STRING NOT NULL,
    email       STRING NOT NULL UNIQUE,
    balance     DECIMAL(18, 2) NOT NULL DEFAULT 0.00 CHECK (balance >= 0),
    currency    STRING(3) NOT NULL DEFAULT 'EGP',
    status      STRING NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS transfers (
    transfer_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key UUID NOT NULL UNIQUE,
    from_account_id UUID NOT NULL REFERENCES accounts(account_id),
    to_account_id   UUID NOT NULL REFERENCES accounts(account_id),
    amount          DECIMAL(18, 2) NOT NULL CHECK (amount > 0),
    currency        STRING(3) NOT NULL DEFAULT 'EGP',
    status          STRING NOT NULL DEFAULT 'COMPLETED' CHECK (status IN ('COMPLETED', 'FAILED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_account_id != to_account_id)
);

CREATE INDEX IF NOT EXISTS idx_transfers_from_account
    ON transfers (from_account_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_transfers_to_account
    ON transfers (to_account_id, created_at DESC);

-- Hash-sharded index distributes time-ordered writes evenly across all cluster nodes
CREATE INDEX IF NOT EXISTS idx_transfers_created_at
    ON transfers (created_at DESC)
    USING HASH WITH (bucket_count = 8);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transfer_id   UUID NOT NULL REFERENCES transfers(transfer_id),
    account_id    UUID NOT NULL REFERENCES accounts(account_id),
    entry_type    STRING NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    amount        DECIMAL(18, 2) NOT NULL CHECK (amount > 0),
    balance_after DECIMAL(18, 2) NOT NULL CHECK (balance_after >= 0),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ledger_account
    ON ledger_entries (account_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_ledger_transfer
    ON ledger_entries (transfer_id);

CREATE TABLE IF NOT EXISTS deposits (
    deposit_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key UUID NOT NULL UNIQUE,
    account_id      UUID NOT NULL REFERENCES accounts(account_id),
    amount          DECIMAL(18, 2) NOT NULL CHECK (amount > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
