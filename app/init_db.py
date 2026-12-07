"""
Initialize CockroachDB schema (and optional seed data) for the Banking Transfer System.
Usage:
    python app/init_db.py [--seed]
"""
import argparse
import os
import time
from pathlib import Path

import psycopg

DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://root@localhost:26257/defaultdb?sslmode=disable",
)
ROOT = Path(__file__).resolve().parent.parent


def wait_for_db(timeout: int = 60) -> psycopg.Connection:
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            conn = psycopg.connect(DSN, autocommit=True)
            conn.execute("SELECT 1")
            return conn
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise RuntimeError(f"CockroachDB not ready after {timeout}s: {last_err}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", action="store_true", help="Also apply db/seed.sql")
    args = parser.parse_args()

    conn = wait_for_db()
    try:
        schema_sql = (ROOT / "db" / "schema.sql").read_text(encoding="utf-8")
        conn.execute(schema_sql)
        print("Applied db/schema.sql successfully.")

        if args.seed:
            seed_sql = (ROOT / "db" / "seed.sql").read_text(encoding="utf-8")
            conn.execute(seed_sql)
            print("Applied db/seed.sql successfully.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
