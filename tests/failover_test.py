"""
Node-failure chaos & connection failover test for the Simple Banking Transfer System.

Continuously sends transfers while stopping CockroachDB node `roach2`, verifies the
API keeps operating via HAProxy failover + psycopg3 retries, then restarts `roach2`
and verifies full 3-node recovery.

Run from the project root while the cluster + FastAPI server are running:
    python tests/failover_test.py
"""
import os
import subprocess
import threading
import time
from pathlib import Path
from uuid import uuid4

import httpx

BASE_URL = os.getenv("API_URL", "http://127.0.0.1:8000")
COMPOSE_FILE = str(Path(__file__).resolve().parent.parent / "docker-compose.yml")

SEED_ACCOUNTS = [
    "11111111-1111-1111-1111-111111111111",
    "22222222-2222-2222-2222-222222222222",
    "33333333-3333-3333-3333-333333333333",
    "44444444-4444-4444-4444-444444444444",
]


def run_docker_compose(*args: str):
    subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, *args], check=True)


def main():
    stop_event = threading.Event()
    stats = {"ok": 0, "errors": 0, "error_details": []}
    lock = threading.Lock()

    def _worker():
        with httpx.Client(base_url=BASE_URL, timeout=20.0) as client:
            i = 0
            while not stop_event.is_set():
                src = SEED_ACCOUNTS[i % 2]
                dst = SEED_ACCOUNTS[(i + 1) % 2]
                i += 1
                try:
                    r = client.post(
                        "/transfers",
                        json={
                            "idempotency_key": str(uuid4()),
                            "from_account_id": src,
                            "to_account_id": dst,
                            "amount": 1.00,
                        },
                    )
                    with lock:
                        if r.status_code in (200, 201):
                            stats["ok"] += 1
                        else:
                            stats["errors"] += 1
                            stats["error_details"].append((r.status_code, r.text))
                except Exception as exc:
                    with lock:
                        stats["errors"] += 1
                        stats["error_details"].append(("EXC", str(exc)))
                time.sleep(0.15)

    print("=== Starting continuous transfer workload ===")
    t = threading.Thread(target=_worker, daemon=True)
    t.start()

    try:
        time.sleep(3)
        print("\n=== Stopping node roach2 mid-traffic ===")
        run_docker_compose("stop", "roach2")

        time.sleep(12)
        with httpx.Client(base_url=BASE_URL, timeout=30.0) as client:
            mid_metrics = client.get("/metrics").json()
        print(f"During outage -> ok={stats['ok']}, errors={stats['errors']}")
        print(f"App metrics during outage: {mid_metrics['app_metrics']}")
        print(f"Cluster nodes during outage: {mid_metrics['cluster']['nodes']}")
    finally:
        print("\n=== Restarting node roach2 ===")
        run_docker_compose("start", "roach2")

    time.sleep(8)

    stop_event.set()
    t.join(timeout=5)

    with httpx.Client(base_url=BASE_URL, timeout=30.0) as client:
        end_metrics = client.get("/metrics").json()

    print(f"\nFinal workload result -> ok={stats['ok']}, errors={stats['errors']}")
    if stats["error_details"]:
        print(f"Error details: {stats['error_details'][:5]}")
    print(f"Final app metrics: {end_metrics['app_metrics']}")
    print(f"Recovered cluster nodes: {end_metrics['cluster']['nodes']}")

    assert stats["errors"] == 0, f"Expected 0 unhandled errors during node failover, got {stats['errors']}"
    live_nodes = sum(1 for n in end_metrics["cluster"]["nodes"] if n["is_live"])
    assert live_nodes == 3, f"Expected 3 live nodes after recovery, got {live_nodes}"
    print("\nPASS: Cluster survived node failure with 0 unhandled application errors and recovered all 3 nodes.")


if __name__ == "__main__":
    main()
