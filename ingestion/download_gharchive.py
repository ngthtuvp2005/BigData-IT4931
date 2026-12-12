"""Download hourly GH Archive .json.gz files to MinIO raw bucket."""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import os
import sys
import time
from dataclasses import asdict, dataclass
from typing import List, Tuple

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import requests


GHARCHIVE_URL = "https://data.gharchive.org/{date}-{hour}.json.gz"


@dataclass
class FileResult:
    key: str
    status: str  # downloaded | skipped | failed
    size_bytes: int = 0
    elapsed_sec: float = 0.0
    error: str = ""


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Download GH Archive hourly files to MinIO raw bucket.")
    p.add_argument("--start-date", required=True, help="Start date inclusive (YYYY-MM-DD)")
    p.add_argument("--end-date", required=True, help="End date inclusive (YYYY-MM-DD)")
    p.add_argument("--hours", default="0-23", help="Hour range, e.g. 0-23 or 0-0 (default: 0-23)")
    p.add_argument("--workers", type=int, default=4, help="Concurrent download threads (default: 4)")
    p.add_argument("--max-retries", type=int, default=4, help="Max retries per file (default: 4)")
    p.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT", "http://localhost:9000"))
    p.add_argument("--access-key", default=os.getenv("S3_ACCESS_KEY", "minioadmin"))
    p.add_argument("--secret-key", default=os.getenv("S3_SECRET_KEY", "minioadmin123"))
    p.add_argument("--bucket", default=os.getenv("RAW_BUCKET", "gharchive-raw"))
    p.add_argument("--summary-out", default="", help="Optional path to write JSON summary report")
    return p.parse_args()


def build_tasks(start_date: str, end_date: str, hours_spec: str) -> List[Tuple[dt.date, int]]:
    d0 = dt.date.fromisoformat(start_date)
    d1 = dt.date.fromisoformat(end_date)
    if d1 < d0:
        raise ValueError("end-date must be >= start-date")
    h_start, h_end = (int(x) for x in hours_spec.split("-"))
    if not (0 <= h_start <= h_end <= 23):
        raise ValueError("hours must be within 0-23")

    tasks: List[Tuple[dt.date, int]] = []
    cur = d0
    while cur <= d1:
        for h in range(h_start, h_end + 1):
            tasks.append((cur, h))
        cur += dt.timedelta(days=1)
    return tasks


def make_s3_client(endpoint: str, access_key: str, secret_key: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", retries={"max_attempts": 3}),
    )


def object_exists(s3, bucket: str, key: str) -> int:
    try:
        resp = s3.head_object(Bucket=bucket, Key=key)
        return int(resp.get("ContentLength", 0))
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return 0
        raise


def process_one(
    day: dt.date,
    hour: int,
    endpoint: str,
    access_key: str,
    secret_key: str,
    bucket: str,
    max_retries: int,
) -> FileResult:
    date_str = day.isoformat()
    key = f"raw/year={day.year:04d}/month={day.month:02d}/day={day.day:02d}/{date_str}-{hour}.json.gz"
    url = GHARCHIVE_URL.format(date=date_str, hour=hour)
    t0 = time.perf_counter()

    s3 = make_s3_client(endpoint, access_key, secret_key)
    existing_size = object_exists(s3, bucket, key)
    if existing_size > 0:
        return FileResult(key=key, status="skipped", size_bytes=existing_size, elapsed_sec=time.perf_counter() - t0)

    last_err = ""
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(url, timeout=(15, 120))
            if resp.status_code == 404:
                return FileResult(key=key, status="failed", error="HTTP 404 Not Found")
            resp.raise_for_status()
            payload = resp.content
            if len(payload) < 2 or payload[:2] != b"\x1f\x8b":
                raise ValueError(f"Invalid gzip header (len={len(payload)})")

            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=payload,
                ContentType="application/gzip",
                Metadata={"source_url": url},
            )
            return FileResult(
                key=key,
                status="downloaded",
                size_bytes=len(payload),
                elapsed_sec=time.perf_counter() - t0,
            )
        except Exception as exc:
            last_err = str(exc)
            if attempt < max_retries:
                time.sleep(min(2 ** attempt, 16))

    return FileResult(key=key, status="failed", elapsed_sec=time.perf_counter() - t0, error=last_err)


def main() -> int:
    args = parse_args()
    tasks = build_tasks(args.start_date, args.end_date, args.hours)
    print(f"[ingestion] Target: {len(tasks)} hourly files ({args.start_date}..{args.end_date}, hours={args.hours})")
    print(f"[ingestion] Destination: {args.endpoint}/{args.bucket}/raw/ | workers={args.workers}")

    t_all = time.perf_counter()
    results: List[FileResult] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        futs = [
            pool.submit(
                process_one,
                day,
                hour,
                args.endpoint,
                args.access_key,
                args.secret_key,
                args.bucket,
                args.max_retries,
            )
            for day, hour in tasks
        ]
        done_count = 0
        for fut in concurrent.futures.as_completed(futs):
            res = fut.result()
            results.append(res)
            done_count += 1
            mb = res.size_bytes / (1024 * 1024)
            if res.status == "failed":
                print(f"  [{done_count}/{len(tasks)}] FAILED  {res.key} -> {res.error}", flush=True)
            elif done_count % 12 == 0 or done_count == len(tasks) or len(tasks) <= 24:
                print(f"  [{done_count}/{len(tasks)}] {res.status.upper():10s} {res.key} ({mb:.1f} MB, {res.elapsed_sec:.1f}s)", flush=True)

    total_sec = time.perf_counter() - t_all
    downloaded = [r for r in results if r.status == "downloaded"]
    skipped = [r for r in results if r.status == "skipped"]
    failed = [r for r in results if r.status == "failed"]
    total_bytes = sum(r.size_bytes for r in results)

    summary = {
        "start_date": args.start_date,
        "end_date": args.end_date,
        "hours": args.hours,
        "total_files": len(tasks),
        "downloaded": len(downloaded),
        "skipped": len(skipped),
        "failed": len(failed),
        "total_bytes": total_bytes,
        "total_gb": round(total_bytes / (1024 ** 3), 3),
        "elapsed_sec": round(total_sec, 2),
        "failed_files": [asdict(r) for r in failed],
    }

    print(
        f"[ingestion] Done in {summary['elapsed_sec']}s | "
        f"downloaded={summary['downloaded']}, skipped={summary['skipped']}, failed={summary['failed']} | "
        f"total={summary['total_gb']} GB"
    )

    if args.summary_out:
        os.makedirs(os.path.dirname(os.path.abspath(args.summary_out)), exist_ok=True)
        with open(args.summary_out, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)
        print(f"[ingestion] Summary saved to {args.summary_out}")

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
