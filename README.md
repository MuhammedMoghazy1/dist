# Simple Banking Transfer System (CockroachDB v23.1)

A fault-tolerant, distributed banking transfer REST API built on a **3-node CockroachDB `v23.1.28` Raft cluster** behind **HAProxy `3.4`**, using **FastAPI** and **`psycopg3`** (`psycopg_pool`).

> **Full Evaluation Report (PDF):** [`docs/Banking_Transfer_System_Report.pdf`](./docs/Banking_Transfer_System_Report.pdf)

---

## 1. Architecture Overview

Unlike single-primary PostgreSQL setups that rely on an external coordinator (`etcd` / Patroni), CockroachDB is a symmetric, shared-nothing distributed SQL database:

- **Symmetric Nodes (`roach1`, `roach2`, `roach3`):** Every node runs the same binary and can act as a SQL gateway for any client request.
- **Range-Based Storage & Per-Range Raft:** SQL tables and indexes are mapped into contiguous **Ranges**, each replicated across all 3 nodes via its own **Raft** consensus group. With 3 nodes, the cluster tolerates 1 node failure while maintaining Raft quorum ($\lfloor 3/2 \rfloor + 1 = 2$).
- **Connection Failover (`HAProxy`):** Listens on `:26257`, balances connections `roundrobin` across all 3 nodes, and polls `/health?ready=1` on `:8080` every 2 seconds (`fall 2 rise 2`) to automatically evict failed nodes.

```text
Client / Load Test  --->  FastAPI (uvicorn)  --->  HAProxy (:26257, roundrobin)
                                                      |---> roach1 (:26257)
                                                      |---> roach2 (:26257)
                                                      |---> roach3 (:26257)
```

---

## 2. Distributed Schema & ERD

Defined in [`db/schema.sql`](./db/schema.sql) (see also [`docs/erd.md`](./docs/erd.md)):

- **`UUID` Primary Keys (`gen_random_uuid()`):** Eliminates sequential tail hotspots so concurrent `INSERT`s scatter evenly across Ranges and nodes.
- **Hash-Sharded Timestamp Index (`USING HASH WITH (bucket_count = 8)`):** Distributes `transfers(created_at DESC)` index writes across 8 hash buckets.
- **Double-Entry Ledger (`ledger_entries`):** Every transfer atomically debits the source account, credits the destination account, inserts 1 `transfers` row, and writes 2 `ledger_entries` (`DEBIT` and `CREDIT`) inside a single `SERIALIZABLE` transaction.
- **Database-Enforced Invariants:** `CHECK (balance >= 0)` prevents overdrafts and `CHECK (from_account_id != to_account_id)` prevents self-transfers.

![Banking Transfer System ERD](./docs/erd.png)

---

## 3. REST API Reference

| Method & Path | Description |
| :--- | :--- |
| `GET /health` | Returns `{status, node_id}` from `crdb_internal.node_id()` |
| `GET /metrics` | Returns app retry counters + live nodes, leaseholders, and replicas per node |
| `POST /accounts` | Idempotent account creation (optional `account_id` UUID) |
| `GET /accounts` | Lists accounts |
| `GET /accounts/{account_id}` | Account details + recent `ledger_entries` |
| `POST /accounts/{account_id}/deposit` | Idempotent deposit using `idempotency_key` |
| `POST /transfers` | Atomic, `SERIALIZABLE`, idempotent transfer with double-entry ledger |
| `GET /transfers/{transfer_id}` | Fetch transfer details |

**Example `POST /transfers` payload:**
```json
{
  "idempotency_key": "550e8400-e29b-41d4-a716-446655440000",
  "from_account_id": "11111111-1111-1111-1111-111111111111",
  "to_account_id": "22222222-2222-2222-2222-222222222222",
  "amount": 250.00
}
```

---

## 4. Resilience & Failure Handling

Implemented in [`app/db.py`](./app/db.py) and [`app/api.py`](./app/api.py):

1. **Retry on Serialization Failures (`40001`):** `run_transaction()` catches `psycopg.errors.SerializationFailure` and retries with exponential backoff + full jitter (`base_delay=0.05s`, `max_delay=2.0s`, `max_retries=8`).
2. **Idempotent Sends:** `POST /transfers` and `POST /accounts/{id}/deposit` require a client-generated `idempotency_key` (`UUID`), checked inside the transaction and enforced by a `UNIQUE` constraint + `ON CONFLICT (idempotency_key) DO NOTHING`.
3. **Connection Failover:** `psycopg_pool.ConnectionPool` uses `max_lifetime=60`, `connect_timeout=5`, and `check=ConnectionPool.check_connection`; `run_transaction()` retries on `OperationalError`, `InterfaceError`, `AdminShutdown`, `CrashShutdown`, and `CannotConnectNow`.

---

## 5. Verified Live Test Results

### Load, Contention & Node Utilization (`tests/load_test.py`)
- **Concurrent Insertions:** 50 parallel `POST /accounts` calls succeeded with `0` errors.
- **Idempotent Replay:** 10 concurrent identical `POST /transfers` requests resolved to a single transfer with exactly one debit/credit.
- **High-Contention Transfers:** 60 concurrent transfers across 4 hot accounts completed in **`5.15s` (`11.7 txn/s`)**, triggering **`134` automatic `40001` serialization retries** with **`0` failed transactions** and 100% conserved total balance (`4000.00`).
- **All-Node Utilization:** 30 SQL gateway probes hit all 3 nodes (`{1: 10, 2: 8, 3: 12}`); storage was evenly replicated (`67` replicas per node; leaseholders `{'1': 28, '2': 19, '3': 20}`).

### Node-Kill Chaos Failover (`tests/failover_test.py`)
- Stopping `roach2` mid-traffic triggered **`connection_retries: 1`** while HAProxy evicted `roach2` (`DOWN`) and CockroachDB kept serving on `roach1` + `roach3` (`2/3` Raft quorum).
- **`160` transfers** succeeded during the outage (`199` total) with **`0` unhandled errors**, and all 3 nodes recovered (`is_live: True`) after restart.

![Failover Terminal Output](./docs/images/failover_terminal.png)
![HAProxy Stats Showing roach2 DOWN](./docs/images/haproxy_roach2_down.png)
![CockroachDB Console Showing roach2 SUSPECT](./docs/images/crdb_console_roach2_suspect.png)

---

## 6. Project Structure

```text
banking-transfer-system/
├── app/
│   ├── __init__.py
│   ├── api.py                               # FastAPI endpoints & double-entry transfer logic
│   ├── db.py                                # psycopg3 ConnectionPool, retry loop, cluster stats
│   ├── init_db.py                           # Applies schema.sql and optional seed.sql
│   └── requirements.txt
├── db/
│   ├── schema.sql                           # Distributed CockroachDB DDL
│   └── seed.sql                             # 5 sample accounts
├── haproxy/
│   └── haproxy.cfg                          # Round-robin TCP load balancer + /health?ready=1
├── tests/
│   ├── load_test.py                         # Concurrent inserts, idempotency, contention, utilization
│   └── failover_test.py                     # Live node-kill chaos test (stops/restarts roach2)
├── docs/
│   ├── erd.md                               # Mermaid ERD & schema rationale
│   ├── erd.png                              # Standalone high-resolution ERD image
│   ├── images/                              # Live test & failover screenshots
│   └── Banking_Transfer_System_Report.pdf   # Final project report (PDF)
└── docker-compose.yml
```

---

## 7. Quick Start

1. **Start the 3-node CockroachDB cluster + HAProxy:**
   ```bash
   docker compose up -d
   ```
   *(If `init` exited before `roach1` was ready, run `docker compose run --rm init`.)*

2. **Install Python dependencies and initialize the database:**
   ```bash
   python -m venv .venv
   # Windows: .venv\Scripts\activate
   # Linux/macOS: source .venv/bin/activate
   pip install -r app/requirements.txt
   python app/init_db.py --seed
   ```

3. **Run the FastAPI server:**
   ```bash
   uvicorn app.api:app --host 127.0.0.1 --port 8000
   ```

4. **Run load & failover tests (in another terminal):**
   ```bash
   python tests/load_test.py
   python tests/failover_test.py
   ```

## Useful URLs
- **API Docs (Swagger):** `http://127.0.0.1:8000/docs`
- **CockroachDB DB Console:** `http://localhost:18080` (`18081`, `18082`)
- **HAProxy Stats:** `http://localhost:8404`
- **SQL via HAProxy:** `postgresql://root@localhost:26257/defaultdb?sslmode=disable`
"# dist" 
