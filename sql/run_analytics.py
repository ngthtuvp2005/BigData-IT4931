"""
Execute all analytical SQL scripts in sql/*.sql against Trino HTTP API
and export query results + execution timings.
"""

from __future__ import annotations

import argparse
import csv
import glob
import os
import time
from typing import List, Tuple

import requests


def split_statements(sql_text: str) -> List[str]:
    lines = [l for l in sql_text.splitlines() if not l.strip().startswith("--")]
    cleaned = "\n".join(lines)
    return [s.strip() for s in cleaned.split(";") if s.strip()]


def run_trino_query(base_url: str, sql: str, user: str = "bigdata") -> Tuple[List[str], List[list], float]:
    t0 = time.perf_counter()
    headers = {"X-Trino-User": user, "X-Trino-Catalog": "iceberg", "X-Trino-Schema": "gharchive"}
    resp = requests.post(f"{base_url}/v1/statement", data=sql.encode("utf-8"), headers=headers, timeout=60)
    resp.raise_for_status()
    payload = resp.json()

    columns: List[str] = []
    rows: List[list] = []

    while True:
        if "error" in payload:
            raise RuntimeError(f"Trino error: {payload['error'].get('message')}")
        if not columns and "columns" in payload:
            columns = [c["name"] for c in payload["columns"]]
        if "data" in payload:
            rows.extend(payload["data"])
        next_uri = payload.get("nextUri")
        if not next_uri:
            break
        r = requests.get(next_uri, headers=headers, timeout=60)
        r.raise_for_status()
        payload = r.json()

    return columns, rows, round(time.perf_counter() - t0, 3)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--trino-url", default="http://localhost:8082")
    p.add_argument("--sql-dir", default="sql")
    p.add_argument("--out-dir", default="sql/results")
    p.add_argument("--force", action="store_true", help="Re-run queries even if output CSV already exists")
    args = p.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    sql_files = sorted(glob.glob(os.path.join(args.sql_dir, "*.sql")))

    for path in sql_files:
        base = os.path.splitext(os.path.basename(path))[0]
        stmts = split_statements(open(path, encoding="utf-8").read())
        for idx, stmt in enumerate(stmts, 1):
            out_csv = os.path.join(args.out_dir, f"{base}_q{idx}.csv")
            if not args.force and os.path.exists(out_csv) and os.path.getsize(out_csv) > 0:
                print(f"[trino] Skipping {base} (query {idx}/{len(stmts)}) - already exists (use --force to re-run)", flush=True)
                continue
            print(f"[trino] Running {base} (query {idx}/{len(stmts)})...", flush=True)
            try:
                cols, rows, sec = run_trino_query(args.trino_url, stmt)
            except Exception as exc:
                print(f"        -> FAILED: {exc}", flush=True)
                continue
            with open(out_csv, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(cols)
                w.writerows(rows)
            print(f"        -> {len(rows)} rows in {sec}s (saved {out_csv})", flush=True)


if __name__ == "__main__":
    main()
