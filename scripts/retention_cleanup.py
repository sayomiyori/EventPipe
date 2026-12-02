"""Bounded retention cleanup for EventPipe storage.

Dry run by default; nothing is deleted without --apply. Deletion is measured from
ingestion time (`processed_at` / `failed_at`), never from `occurred_at`, and runs
in bounded batches so a long retention gap cannot lock the tables.

    python scripts/retention_cleanup.py                    # dry run, 30 days
    python scripts/retention_cleanup.py --apply            # bounded delete
    python scripts/retention_cleanup.py --apply --s3       # also prune raw objects
"""

import argparse
import asyncio
import json
import os
from datetime import UTC, datetime, timedelta

import asyncpg

# Table and column names are fixed here, never taken from the command line.
TABLES = {"processed_events": "processed_at", "failed_events": "failed_at"}


def _iso_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError("cutoff must be an ISO 8601 timestamp") from None
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("cutoff requires a timezone")
    return parsed.astimezone(UTC)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--cutoff", type=_iso_timestamp,
                        help="explicit UTC cutoff; overrides --days")
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--s3", action="store_true", help="prune raw S3 objects by age")
    args = parser.parse_args(argv)
    if args.cutoff is None and not 1 <= args.days <= 3650:
        parser.error("days must be between 1 and 3650")
    if not 1 <= args.batch_size <= 100000:
        parser.error("batch_size must be between 1 and 100000")
    return args


def _dsn() -> str:
    url = os.environ.get("TRANSFORM_DATABASE_URL") or os.environ.get("EVENTPIPE_DATABASE_URL", "")
    if not url:
        raise SystemExit("TRANSFORM_DATABASE_URL is required")
    return url.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _table_stats(conn, table: str, column: str, cutoff: datetime) -> dict:
    row = await conn.fetchrow(
        f"SELECT count(*) AS expired, min({column}) AS oldest, "
        f"(SELECT count(*) FROM {table}) AS total FROM {table} WHERE {column} < $1",
        cutoff,
    )
    return {"expired": int(row["expired"]), "total": int(row["total"]),
            "oldest": row["oldest"].isoformat() if row["oldest"] else None}


async def _delete_batch(conn, table: str, column: str, cutoff: datetime, batch: int) -> int:
    # ctid keeps the delete bounded without assuming a single primary key.
    rows = await conn.fetch(
        f"DELETE FROM {table} WHERE ctid IN "
        f"(SELECT ctid FROM {table} WHERE {column} < $1 ORDER BY {column} LIMIT $2) RETURNING 1",
        cutoff, batch,
    )
    return len(rows)


async def cleanup_database(cutoff: datetime, batch: int, apply: bool) -> dict:
    conn = await asyncpg.connect(_dsn())
    try:
        report = {}
        for table, column in TABLES.items():
            stats = await _table_stats(conn, table, column, cutoff)
            deleted = 0
            if apply:
                while True:
                    removed = await _delete_batch(conn, table, column, cutoff, batch)
                    deleted += removed
                    if removed < batch:
                        break
            report[table] = {**stats, "deleted": deleted}
        return report
    finally:
        await conn.close()


async def cleanup_s3(cutoff: datetime, batch: int, apply: bool) -> dict:
    import aioboto3
    from botocore.config import Config

    bucket = os.environ.get("TRANSFORM_S3_BUCKET_RAW", "raw-events")
    session = aioboto3.Session()
    kwargs = {
        "endpoint_url": os.environ.get("TRANSFORM_S3_ENDPOINT_URL", ""),
        "aws_access_key_id": os.environ.get("TRANSFORM_S3_ACCESS_KEY", ""),
        "aws_secret_access_key": os.environ.get("TRANSFORM_S3_SECRET_KEY", ""),
        "region_name": os.environ.get("TRANSFORM_S3_REGION", "us-east-1"),
        "config": Config(signature_version="s3v4", s3={"addressing_style": "path"},
                         connect_timeout=2, read_timeout=5, retries={"max_attempts": 1}),
    }
    expired, deleted = 0, 0
    async with session.client("s3", **kwargs) as client:
        paginator = client.get_paginator("list_objects_v2")
        async for page in paginator.paginate(Bucket=bucket):
            keys = [item["Key"] for item in page.get("Contents", [])
                    if item["LastModified"] < cutoff]
            expired += len(keys)
            if apply:
                for start in range(0, len(keys), batch):
                    chunk = keys[start:start + batch]
                    await client.delete_objects(
                        Bucket=bucket, Delete={"Objects": [{"Key": key} for key in chunk]},
                    )
                    deleted += len(chunk)
    return {"bucket": bucket, "expired": expired, "deleted": deleted}


async def main(argv=None) -> int:
    args = parse_args(argv)
    cutoff = args.cutoff or datetime.now(UTC) - timedelta(days=args.days)
    report = {"cutoff": cutoff.isoformat(), "days": None if args.cutoff else args.days,
              "apply": args.apply,
              "database": await cleanup_database(cutoff, args.batch_size, args.apply)}
    if args.s3:
        report["s3"] = await cleanup_s3(cutoff, args.batch_size, args.apply)
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
