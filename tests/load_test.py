"""
Load, concurrency, idempotency, and node-utilization test suite for the
Simple Banking Transfer System.

Run while the CockroachDB cluster + FastAPI server are up:
    python tests/load_test.py
"""
import concurrent.futures
import os
import random
import time
from collections import Counter
from uuid import uuid4

import httpx

BASE_URL = os.getenv("API_URL", "http://127.0.0.1:8000")


def test_concurrent_insertions(client: httpx.Client, count: int = 50):
    print(f"\n=== Test 1: Concurrent Insertions ({count} parallel account creations) ===")
    t0 = time.perf_counter()

    def _create(i: int):
        payload = {
            "owner_name": f"Load User {i}",
            "email": f"load_user_{uuid4().hex[:12]}@example.com",
            "initial_balance": 1000.00,
        }
        r = client.post("/accounts", json=payload, timeout=15.0)
        return r.status_code, r.json()

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(_create, range(count)))

    elapsed = time.perf_counter() - t0
    statuses = Counter(code for code, _ in results)
    assert statuses[201] == count, f"Expected {count} creations, got {statuses}"
    print(f"Created {count} accounts in {elapsed:.2f}s ({count / elapsed:.1f} req/s) | statuses={dict(statuses)}")
    return [body["account_id"] for _, body in results]


def test_idempotency(client: httpx.Client, src_id: str, dst_id: str):
    print("\n=== Test 2: Idempotent Transfer Replay (10 concurrent identical keys) ===")
    key = str(uuid4())
    before_src = client.get(f"/accounts/{src_id}").json()["balance"]
    before_dst = client.get(f"/accounts/{dst_id}").json()["balance"]

    def _send(_):
        r = client.post(
            "/transfers",
            json={
                "idempotency_key": key,
                "from_account_id": src_id,
                "to_account_id": dst_id,
                "amount": 50.00,
            },
            timeout=15.0,
        )
        return r.status_code, r.json()

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(_send, range(10)))

    transfer_ids = {body["transfer_id"] for _, body in results}
    assert len(transfer_ids) == 1, f"Expected 1 unique transfer_id, got {transfer_ids}"

    after_src = client.get(f"/accounts/{src_id}").json()["balance"]
    after_dst = client.get(f"/accounts/{dst_id}").json()["balance"]
    assert round(before_src - after_src, 2) == 50.00, "Source debited more than once!"
    assert round(after_dst - before_dst, 2) == 50.00, "Destination credited more than once!"
    print(f"All 10 requests resolved to transfer_id={next(iter(transfer_ids))} | exact single debit/credit verified.")


def test_high_contention_transfers(client: httpx.Client, hot_accounts: list[str], total_transfers: int = 60):
    print(f"\n=== Test 3: High-Contention Transfers ({total_transfers} concurrent txns across {len(hot_accounts)} accounts) ===")
    initial_total = sum(client.get(f"/accounts/{aid}").json()["balance"] for aid in hot_accounts)
    t0 = time.perf_counter()

    def _transfer(_):
        a, b = random.sample(hot_accounts, 2)
        r = client.post(
            "/transfers",
            json={
                "idempotency_key": str(uuid4()),
                "from_account_id": a,
                "to_account_id": b,
                "amount": 10.00,
            },
            timeout=20.0,
        )
        return r.status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        codes = list(pool.map(_transfer, range(total_transfers)))

    elapsed = time.perf_counter() - t0
    counts = Counter(codes)
    final_total = sum(client.get(f"/accounts/{aid}").json()["balance"] for aid in hot_accounts)
    assert all(c in (201, 400) for c in codes), f"Unexpected error status codes: {counts}"
    assert round(initial_total, 2) == round(final_total, 2), (
        f"Conservation violated! before={initial_total}, after={final_total}"
    )
    print(
        f"Completed {total_transfers} transfers in {elapsed:.2f}s ({total_transfers / elapsed:.1f} txn/s) | "
        f"statuses={dict(counts)} | sum conserved={final_total:.2f}"
    )


def test_node_utilization(client: httpx.Client, samples: int = 30):
    print(f"\n=== Test 4: All-Node Utilization & Cluster Distribution ({samples} health probes) ===")
    node_hits = Counter()
    for _ in range(samples):
        r = client.get("/health", timeout=10.0)
        assert r.status_code == 200
        node_hits[r.json()["node_id"]] += 1

    metrics = client.get("/metrics", timeout=10.0).json()
    print(f"SQL Gateway hits by node_id: {dict(sorted(node_hits.items()))}")
    print(f"App retry metrics: {metrics['app_metrics']}")
    print(f"Live cluster nodes: {metrics['cluster']['nodes']}")
    print(f"Leaseholders by node: {metrics['cluster']['leaseholders_by_node']}")
    print(f"Replicas by node: {metrics['cluster']['replicas_by_node']}")


def main():
    with httpx.Client(base_url=BASE_URL) as client:
        created_ids = test_concurrent_insertions(client, count=50)
        test_idempotency(client, created_ids[0], created_ids[1])
        test_high_contention_transfers(client, created_ids[:4], total_transfers=60)
        test_node_utilization(client, samples=30)


if __name__ == "__main__":
    main()
