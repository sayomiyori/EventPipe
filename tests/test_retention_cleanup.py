"""Retention cleanup: dry run counts, bounded apply, fresh rows untouched."""

import json
import uuid
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest
import pytest_asyncio

from scripts import retention_cleanup as retention
from transform_service.tests.test_platform_storage import isolated_database, migrate


def sync_dsn(url: str) -> str:
    return url.replace("postgresql+asyncpg://", "postgresql://", 1)


@pytest_asyncio.fixture
async def database(monkeypatch):
    engine = await isolated_database()
    async with engine.begin() as connection:
        await connection.run_sync(migrate)
    url = engine.url.render_as_string(hide_password=False)
    monkeypatch.setenv("TRANSFORM_DATABASE_URL", url)
    try:
        yield url
    finally:
        await engine.dispose()


async def insert_rows(dsn: str, old: datetime, fresh: datetime) -> None:
    conn = await asyncpg.connect(dsn)
    try:
        for marker, processed in (("old", old), ("new", fresh)):
            await conn.execute(
                "INSERT INTO processed_events (id, event_id, source, event_type, payload, "
                "metadata, s3_key, processed_at, enrichments) VALUES "
                "($1,$2,'src','t','{}','{}','k',$3,'{}')",
                uuid.uuid4(), marker, processed,
            )
        for offset, failed in ((1, old), (2, fresh)):
            await conn.execute(
                'INSERT INTO failed_events (topic, partition, "offset", error, record_sha256, failed_at) '
                "VALUES ('events.raw',0,$1,'InvalidPayload',$2,$3)",
                offset, "hash" + str(offset), failed,
            )
    finally:
        await conn.close()


async def remaining(dsn: str) -> tuple[list[str], list[str]]:
    conn = await asyncpg.connect(dsn)
    try:
        processed = await conn.fetch("SELECT event_id FROM processed_events ORDER BY event_id")
        failed = await conn.fetch('SELECT record_sha256 FROM failed_events ORDER BY "offset"')
        return [row["event_id"] for row in processed], [row["record_sha256"] for row in failed]
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_dry_run_counts_then_apply_deletes_only_expired(database):
    dsn = sync_dsn(database)
    now = datetime.now(UTC)
    await insert_rows(dsn, now - timedelta(days=40), now - timedelta(days=1))
    cutoff = now - timedelta(days=30)

    dry = await retention.cleanup_database(cutoff, 1000, apply=False)
    assert dry["processed_events"]["expired"] == 1
    assert dry["processed_events"]["total"] == 2
    assert dry["processed_events"]["deleted"] == 0
    assert dry["processed_events"]["oldest"].startswith((now - timedelta(days=40)).date().isoformat())
    assert dry["failed_events"]["expired"] == 1
    assert dry["failed_events"]["deleted"] == 0
    assert (await remaining(dsn)) == (["new", "old"], ["hash1", "hash2"])

    applied = await retention.cleanup_database(cutoff, 1000, apply=True)
    assert applied["processed_events"]["deleted"] == 1
    assert applied["failed_events"]["deleted"] == 1
    assert (await remaining(dsn)) == (["new"], ["hash2"])


@pytest.mark.asyncio
async def test_batches_are_bounded(database):
    dsn = sync_dsn(database)
    now = datetime.now(UTC)
    await insert_rows(dsn, now - timedelta(days=45), now)

    report = await retention.cleanup_database(now - timedelta(days=30), 1, apply=True)
    assert report["processed_events"]["deleted"] == 1
    assert report["failed_events"]["deleted"] == 1
    assert (await remaining(dsn)) == (["new"], ["hash2"])


@pytest.mark.asyncio
async def test_cli_defaults_to_dry_run(database, capsys):
    await insert_rows(sync_dsn(database), datetime.now(UTC) - timedelta(days=40), datetime.now(UTC))
    assert await retention.main([]) == 0
    payload = capsys.readouterr().out
    assert '"apply": false' in payload
    assert '"expired": 1' in payload


@pytest.mark.asyncio
async def test_explicit_cutoff_overrides_days(database, capsys):
    now = datetime.now(UTC)
    await insert_rows(sync_dsn(database), now - timedelta(days=40), now)
    cutoff = (now + timedelta(hours=1)).isoformat()

    args = retention.parse_args(["--cutoff", cutoff])
    assert args.cutoff is not None
    assert args.days == 30

    assert await retention.main(["--cutoff", cutoff]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["days"] is None
    assert payload["database"]["processed_events"]["expired"] >= 1


def test_cutoff_requires_a_timezone():
    with pytest.raises(SystemExit):
        retention.parse_args(["--cutoff", "2030-01-01T00:00:00"])
