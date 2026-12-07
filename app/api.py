"""
FastAPI REST API for the Simple Banking Transfer System on CockroachDB.
"""
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Optional
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Response, status
from psycopg import errors
from pydantic import BaseModel, Field

from app.db import (
    close_pool,
    get_cluster_stats,
    get_retry_metrics,
    open_pool,
    run_transaction,
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    open_pool()
    try:
        yield
    finally:
        close_pool()


app = FastAPI(
    title="Simple Banking Transfer System (CockroachDB)",
    version="1.0.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Pydantic Models
# ---------------------------------------------------------------------------

class CreateAccountRequest(BaseModel):
    account_id: Optional[UUID] = None
    owner_name: str = Field(min_length=1, max_length=120)
    email: str = Field(min_length=3, max_length=200)
    initial_balance: Decimal = Field(default=Decimal("0.00"), ge=Decimal("0.00"))
    currency: str = Field(default="EGP", min_length=3, max_length=3)


class DepositRequest(BaseModel):
    idempotency_key: UUID = Field(default_factory=uuid4)
    amount: Decimal = Field(gt=Decimal("0.00"))


class TransferRequest(BaseModel):
    idempotency_key: UUID = Field(default_factory=uuid4)
    from_account_id: UUID
    to_account_id: UUID
    amount: Decimal = Field(gt=Decimal("0.00"))


# ---------------------------------------------------------------------------
# Health & Cluster Metrics
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    node_id = run_transaction(
        lambda conn: conn.execute("SELECT crdb_internal.node_id()").fetchone()[0]
    )
    return {"status": "ok", "node_id": node_id}


@app.get("/metrics")
def metrics():
    return {
        "app_metrics": get_retry_metrics(),
        "cluster": get_cluster_stats(),
    }


# ---------------------------------------------------------------------------
# Accounts
# ---------------------------------------------------------------------------

@app.post("/accounts", status_code=status.HTTP_201_CREATED)
def create_account(req: CreateAccountRequest, response: Response):
    account_id = req.account_id or uuid4()

    def _op(conn):
        existing = conn.execute(
            """
            SELECT account_id, owner_name, email, balance, currency, status, created_at
            FROM accounts
            WHERE account_id = %s
            """,
            (account_id,),
        ).fetchone()
        if existing:
            return existing, True

        try:
            row = conn.execute(
                """
                INSERT INTO accounts (account_id, owner_name, email, balance, currency)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (account_id) DO NOTHING
                RETURNING account_id, owner_name, email, balance, currency, status, created_at
                """,
                (account_id, req.owner_name, req.email, req.initial_balance, req.currency.upper()),
            ).fetchone()
        except errors.UniqueViolation:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="An account with this email already exists.",
            )

        if row is None:
            row = conn.execute(
                """
                SELECT account_id, owner_name, email, balance, currency, status, created_at
                FROM accounts
                WHERE account_id = %s
                """,
                (account_id,),
            ).fetchone()
            return row, True
        return row, False

    row, replay = run_transaction(_op)
    if replay:
        response.status_code = status.HTTP_200_OK
    return {
        "account_id": str(row[0]),
        "owner_name": row[1],
        "email": row[2],
        "balance": float(row[3]),
        "currency": row[4],
        "status": row[5],
        "created_at": row[6].isoformat(),
        "idempotent_replay": replay,
    }


@app.get("/accounts")
def list_accounts():
    def _op(conn):
        return conn.execute(
            """
            SELECT account_id, owner_name, email, balance, currency, status, created_at
            FROM accounts
            ORDER BY created_at DESC
            LIMIT 100
            """
        ).fetchall()

    rows = run_transaction(_op)
    return [
        {
            "account_id": str(r[0]),
            "owner_name": r[1],
            "email": r[2],
            "balance": float(r[3]),
            "currency": r[4],
            "status": r[5],
            "created_at": r[6].isoformat(),
        }
        for r in rows
    ]


@app.get("/accounts/{account_id}")
def get_account(account_id: UUID):
    def _op(conn):
        acc = conn.execute(
            """
            SELECT account_id, owner_name, email, balance, currency, status, created_at, updated_at
            FROM accounts
            WHERE account_id = %s
            """,
            (account_id,),
        ).fetchone()
        if not acc:
            return None, []
        entries = conn.execute(
            """
            SELECT entry_id, transfer_id, entry_type, amount, balance_after, created_at
            FROM ledger_entries
            WHERE account_id = %s
            ORDER BY created_at DESC
            LIMIT 25
            """,
            (account_id,),
        ).fetchall()
        return acc, entries

    acc, entries = run_transaction(_op)
    if not acc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found.")
    return {
        "account_id": str(acc[0]),
        "owner_name": acc[1],
        "email": acc[2],
        "balance": float(acc[3]),
        "currency": acc[4],
        "status": acc[5],
        "created_at": acc[6].isoformat(),
        "updated_at": acc[7].isoformat(),
        "recent_ledger": [
            {
                "entry_id": str(e[0]),
                "transfer_id": str(e[1]),
                "entry_type": e[2],
                "amount": float(e[3]),
                "balance_after": float(e[4]),
                "created_at": e[5].isoformat(),
            }
            for e in entries
        ],
    }


@app.post("/accounts/{account_id}/deposit", status_code=status.HTTP_201_CREATED)
def deposit(account_id: UUID, req: DepositRequest, response: Response):
    def _op(conn):
        existing = conn.execute(
            """
            SELECT deposit_id, account_id, amount, created_at
            FROM deposits
            WHERE idempotency_key = %s
            """,
            (req.idempotency_key,),
        ).fetchone()
        if existing:
            acc = conn.execute(
                "SELECT balance FROM accounts WHERE account_id = %s",
                (existing[1],),
            ).fetchone()
            return existing, acc[0], True

        acc = conn.execute(
            "SELECT balance, status FROM accounts WHERE account_id = %s",
            (account_id,),
        ).fetchone()
        if not acc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found.")
        if acc[1] != "ACTIVE":
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Account is not ACTIVE.")

        new_balance = conn.execute(
            """
            UPDATE accounts
            SET balance = balance + %s, updated_at = now()
            WHERE account_id = %s
            RETURNING balance
            """,
            (req.amount, account_id),
        ).fetchone()[0]

        dep = conn.execute(
            """
            INSERT INTO deposits (idempotency_key, account_id, amount)
            VALUES (%s, %s, %s)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING deposit_id, account_id, amount, created_at
            """,
            (req.idempotency_key, account_id, req.amount),
        ).fetchone()

        return dep, new_balance, False

    dep, new_balance, replay = run_transaction(_op)
    if replay:
        response.status_code = status.HTTP_200_OK
    return {
        "deposit_id": str(dep[0]),
        "account_id": str(dep[1]),
        "amount": float(dep[2]),
        "new_balance": float(new_balance),
        "created_at": dep[3].isoformat(),
        "idempotent_replay": replay,
    }


# ---------------------------------------------------------------------------
# Transfers (Serializable + Idempotent + Double-Entry Ledger)
# ---------------------------------------------------------------------------

@app.post("/transfers", status_code=status.HTTP_201_CREATED)
def create_transfer(req: TransferRequest, response: Response):
    if req.from_account_id == req.to_account_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Source and destination accounts must be different.",
        )

    def _op(conn):
        # 1. Idempotency check inside the same SERIALIZABLE transaction
        existing = conn.execute(
            """
            SELECT transfer_id, idempotency_key, from_account_id, to_account_id,
                   amount, currency, status, created_at
            FROM transfers
            WHERE idempotency_key = %s
            """,
            (req.idempotency_key,),
        ).fetchone()
        if existing:
            return existing, True

        # 2. Fetch both accounts in deterministic UUID order to avoid lock inversion
        rows = conn.execute(
            """
            SELECT account_id, balance, currency, status
            FROM accounts
            WHERE account_id IN (%s, %s)
            ORDER BY account_id
            """,
            (req.from_account_id, req.to_account_id),
        ).fetchall()

        accounts_map = {r[0]: r for r in rows}
        src = accounts_map.get(req.from_account_id)
        dst = accounts_map.get(req.to_account_id)

        if not src or not dst:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="One or both accounts were not found.",
            )
        if src[3] != "ACTIVE" or dst[3] != "ACTIVE":
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Both accounts must be ACTIVE.",
            )
        if src[2] != dst[2]:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Currency mismatch between accounts.",
            )
        if Decimal(src[1]) < req.amount:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Insufficient funds.",
            )

        # 3. Atomic debit and credit
        src_after = conn.execute(
            """
            UPDATE accounts
            SET balance = balance - %s, updated_at = now()
            WHERE account_id = %s AND balance >= %s
            RETURNING balance
            """,
            (req.amount, req.from_account_id, req.amount),
        ).fetchone()
        if not src_after:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Insufficient funds.",
            )

        dst_after = conn.execute(
            """
            UPDATE accounts
            SET balance = balance + %s, updated_at = now()
            WHERE account_id = %s
            RETURNING balance
            """,
            (req.amount, req.to_account_id),
        ).fetchone()

        # 4. Record transfer (with ON CONFLICT DO NOTHING safeguard)
        transfer = conn.execute(
            """
            INSERT INTO transfers (
                idempotency_key, from_account_id, to_account_id, amount, currency, status
            )
            VALUES (%s, %s, %s, %s, %s, 'COMPLETED')
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING transfer_id, idempotency_key, from_account_id, to_account_id,
                      amount, currency, status, created_at
            """,
            (req.idempotency_key, req.from_account_id, req.to_account_id, req.amount, src[2]),
        ).fetchone()

        if transfer is None:
            existing = conn.execute(
                """
                SELECT transfer_id, idempotency_key, from_account_id, to_account_id,
                       amount, currency, status, created_at
                FROM transfers
                WHERE idempotency_key = %s
                """,
                (req.idempotency_key,),
            ).fetchone()
            return existing, True

        # 5. Double-entry ledger records
        conn.execute(
            """
            INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount, balance_after)
            VALUES (%s, %s, 'DEBIT', %s, %s), (%s, %s, 'CREDIT', %s, %s)
            """,
            (
                transfer[0], req.from_account_id, req.amount, src_after[0],
                transfer[0], req.to_account_id, req.amount, dst_after[0],
            ),
        )

        return transfer, False

    row, replay = run_transaction(_op)
    if replay:
        response.status_code = status.HTTP_200_OK
    return {
        "transfer_id": str(row[0]),
        "idempotency_key": str(row[1]),
        "from_account_id": str(row[2]),
        "to_account_id": str(row[3]),
        "amount": float(row[4]),
        "currency": row[5],
        "status": row[6],
        "created_at": row[7].isoformat(),
        "idempotent_replay": replay,
    }


@app.get("/transfers/{transfer_id}")
def get_transfer(transfer_id: UUID):
    def _op(conn):
        return conn.execute(
            """
            SELECT transfer_id, idempotency_key, from_account_id, to_account_id,
                   amount, currency, status, created_at
            FROM transfers
            WHERE transfer_id = %s
            """,
            (transfer_id,),
        ).fetchone()

    row = run_transaction(_op)
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Transfer not found.")
    return {
        "transfer_id": str(row[0]),
        "idempotency_key": str(row[1]),
        "from_account_id": str(row[2]),
        "to_account_id": str(row[3]),
        "amount": float(row[4]),
        "currency": row[5],
        "status": row[6],
        "created_at": row[7].isoformat(),
    }
