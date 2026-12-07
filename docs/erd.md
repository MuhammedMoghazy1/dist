# Entity-Relationship Diagram (ERD) — Simple Banking Transfer System

```mermaid
erDiagram
    ACCOUNTS {
        UUID account_id PK "DEFAULT gen_random_uuid()"
        STRING owner_name "NOT NULL"
        STRING email UK "NOT NULL UNIQUE"
        DECIMAL balance "DECIMAL(18,2) CHECK (balance >= 0)"
        STRING currency "STRING(3) DEFAULT 'EGP'"
        STRING status "ACTIVE | FROZEN | CLOSED"
        TIMESTAMPTZ created_at "NOT NULL DEFAULT now()"
        TIMESTAMPTZ updated_at "NOT NULL DEFAULT now()"
    }

    TRANSFERS {
        UUID transfer_id PK "DEFAULT gen_random_uuid()"
        UUID idempotency_key UK "NOT NULL UNIQUE"
        UUID from_account_id FK "REFERENCES accounts(account_id)"
        UUID to_account_id FK "REFERENCES accounts(account_id)"
        DECIMAL amount "DECIMAL(18,2) CHECK (amount > 0)"
        STRING currency "STRING(3) DEFAULT 'EGP'"
        STRING status "COMPLETED | FAILED"
        TIMESTAMPTZ created_at "NOT NULL DEFAULT now()"
    }

    LEDGER_ENTRIES {
        UUID entry_id PK "DEFAULT gen_random_uuid()"
        UUID transfer_id FK "REFERENCES transfers(transfer_id)"
        UUID account_id FK "REFERENCES accounts(account_id)"
        STRING entry_type "DEBIT | CREDIT"
        DECIMAL amount "DECIMAL(18,2) CHECK (amount > 0)"
        DECIMAL balance_after "DECIMAL(18,2) CHECK (balance_after >= 0)"
        TIMESTAMPTZ created_at "NOT NULL DEFAULT now()"
    }

    DEPOSITS {
        UUID deposit_id PK "DEFAULT gen_random_uuid()"
        UUID idempotency_key UK "NOT NULL UNIQUE"
        UUID account_id FK "REFERENCES accounts(account_id)"
        DECIMAL amount "DECIMAL(18,2) CHECK (amount > 0)"
        TIMESTAMPTZ created_at "NOT NULL DEFAULT now()"
    }

    ACCOUNTS ||--o{ TRANSFERS : "sends (from_account_id)"
    ACCOUNTS ||--o{ TRANSFERS : "receives (to_account_id)"
    TRANSFERS ||--|{ LEDGER_ENTRIES : "records (DEBIT & CREDIT)"
    ACCOUNTS ||--o{ LEDGER_ENTRIES : "account history"
    ACCOUNTS ||--o{ DEPOSITS : "receives"
```

## Distributed Schema Rationale (CockroachDB v23.1)

1. **`UUID` Primary Keys (`gen_random_uuid()`):** Sequential integer keys (`SERIAL`) concentrate all concurrent `INSERT`s into the last Range on a single leaseholder node. `UUID` keys scatter rows uniformly across Ranges and all 3 cluster nodes.
2. **Hash-Sharded Timestamp Index (`USING HASH WITH (bucket_count = 8)`):** `idx_transfers_created_at` hashes `created_at` across 8 buckets so time-ordered transfer inserts do not create a hot Range.
3. **Idempotency Keys (`idempotency_key UUID UNIQUE`):** Both `transfers` and `deposits` enforce unique `idempotency_key`s. If a client or retry loop re-submits after a timeout or node crash, the existing record is returned without double-debiting.
4. **Data Integrity & Deadlock Avoidance:** `CHECK (balance >= 0)` prevents overdrafts at the database layer; `CHECK (from_account_id != to_account_id)` prevents self-transfers; accounts are queried in deterministic `ORDER BY account_id` order inside `SERIALIZABLE` transactions.
