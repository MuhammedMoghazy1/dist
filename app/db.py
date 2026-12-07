"""
Database access helpers for the Simple Banking Transfer System.

Features:
  - ConnectionPool pointing at HAProxy (round-robin + health-checked failover)
  - run_transaction(): retries on CockroachDB serialization conflicts (40001)
    and transient connection/node-failure errors with exponential backoff + jitter
  - Thread-safe retry/transaction metrics and cluster range/node distribution stats
"""
import os
import random
import threading
import time

import psycopg
from psycopg import errors
from psycopg_pool import ConnectionPool

DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://root@localhost:26257/defaultdb?sslmode=disable",
)

# Short max_lifetime and a health check make the pool drop connections to a
# node that has died instead of handing them to your code.
pool = ConnectionPool(
    DSN,
    min_size=2,
    max_size=20,
    max_lifetime=60,
    check=ConnectionPool.check_connection,
    kwargs={"connect_timeout": 5},
    open=False,
)

# SQLSTATE 40001: serialization failure (CockroachDB asks you to retry).
# Connection-level errors happen when a node dies mid-request.
RETRYABLE = (
    errors.SerializationFailure,
    psycopg.OperationalError,
    psycopg.InterfaceError,
    errors.AdminShutdown,
    errors.CrashShutdown,
    errors.CannotConnectNow,
)

_metrics_lock = threading.Lock()
_metrics = {
    "total_txns": 0,
    "serialization_retries": 0,
    "connection_retries": 0,
    "failed_txns": 0,
}


def open_pool():
    pool.open(wait=True, timeout=30)


def close_pool():
    pool.close()


def get_retry_metrics() -> dict:
    with _metrics_lock:
        return dict(_metrics)


def reset_retry_metrics() -> None:
    with _metrics_lock:
        for k in _metrics:
            _metrics[k] = 0


def run_transaction(fn, max_retries: int = 8, base_delay: float = 0.05, max_delay: float = 2.0):
    """
    Run fn(conn) inside a SERIALIZABLE transaction, retrying on retryable errors.
    fn must be idempotent / safe to re-execute on a fresh connection and transaction.
    """
    with _metrics_lock:
        _metrics["total_txns"] += 1

    attempt = 0
    while True:
        try:
            with pool.connection() as conn:
                with conn.transaction():
                    return fn(conn)
        except RETRYABLE as e:
            attempt += 1
            with _metrics_lock:
                if isinstance(e, errors.SerializationFailure):
                    _metrics["serialization_retries"] += 1
                else:
                    _metrics["connection_retries"] += 1
            if attempt > max_retries:
                with _metrics_lock:
                    _metrics["failed_txns"] += 1
                raise
            delay = min(max_delay, base_delay * (2 ** attempt))
            time.sleep(random.uniform(0, delay))
            print(f"[retry {attempt}/{max_retries}] {type(e).__name__}: {e}")


def get_cluster_stats() -> dict:
    """Query CockroachDB internal tables for live nodes and range/leaseholder distribution."""
    def _query(conn):
        nodes = conn.execute(
            """
            SELECT node_id, address, is_live
            FROM crdb_internal.gossip_nodes
            ORDER BY node_id
            """
        ).fetchall()

        ranges = conn.execute(
            """
            SELECT
                lease_holder,
                COUNT(*) AS leaseholder_ranges
            FROM crdb_internal.ranges
            GROUP BY lease_holder
            ORDER BY lease_holder
            """
        ).fetchall()

        replicas = conn.execute(
            """
            SELECT
                unnest(replicas) AS node_id,
                COUNT(*) AS replica_count
            FROM crdb_internal.ranges
            GROUP BY node_id
            ORDER BY node_id
            """
        ).fetchall()

        return {
            "nodes": [
                {"node_id": r[0], "address": r[1], "is_live": r[2]}
                for r in nodes
            ],
            "leaseholders_by_node": {str(r[0]): r[1] for r in ranges},
            "replicas_by_node": {str(r[0]): r[1] for r in replicas},
        }

    return run_transaction(_query)
