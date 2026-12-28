import asyncio
import sqlite3
from collections import OrderedDict
from datetime import UTC, datetime, timedelta

import pytest

from fastapi import HTTPException
from starlette.requests import Request
from starlette.responses import StreamingResponse

from app import database as db
from app import main
from app import public


@pytest.fixture(autouse=True)
def temporary_database(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "public.db"))
    db.initialise()
    monkeypatch.setattr(public, "_stamp", lambda value: value)


def add_device():
    with db.connection() as con:
        cursor = con.execute(
            """INSERT INTO devices(name,ip_address,tuya_device_id,local_key,protocol_version)
               VALUES(?,?,?,?,?)""",
            ("Voltage meter", "127.0.0.1", "meter-1", "key", 3.3),
        )
    return cursor.lastrowid


def sample(at, voltage):
    return {"captured_at": at.isoformat(), "voltage": voltage}


def test_episode_aggregation_preserves_recovery_and_gap_semantics():
    start = datetime(2026, 12, 1, tzinfo=UTC)
    rows = [
        sample(start, 208.0),
        sample(start + timedelta(seconds=10), 207.0),
        sample(start + timedelta(seconds=20), 210.0),
        sample(start + timedelta(seconds=60), 208.0),
        sample(start + timedelta(seconds=70), 208.0),
        sample(start + timedelta(seconds=101), 208.0),
    ]

    total, episodes = public._episodes(rows, lambda value: value < 209, "below209")

    assert total == 3
    assert len(episodes) == 3
    assert episodes[0]["samples"] == 2
    assert episodes[0]["recovered"] is True
    assert episodes[1]["samples"] == 2
    assert episodes[1]["interrupted"] is True
    assert episodes[2]["samples"] == 1
    assert episodes[2]["minimum_v"] == 208.0


def test_episode_aggregation_retains_only_latest_500():
    start = datetime(2026, 12, 1, tzinfo=UTC)

    def rows():
        for index in range(501):
            at = start + timedelta(seconds=index * 30)
            yield sample(at, 208.0)
            yield sample(at + timedelta(seconds=10), 210.0)

    total, episodes = public._episodes(rows(), lambda value: value < 209, "below209")

    assert total == 501
    assert len(episodes) == 500
    assert episodes[0]["start"] == (start + timedelta(seconds=30)).isoformat()


def test_history_rows_streams_existing_samples():
    device_id = add_device()
    start = datetime(2026, 12, 1, tzinfo=UTC)
    with db.connection() as con:
        con.executemany(
            "INSERT INTO readings(device_id,captured_at,voltage) VALUES(?,?,?)",
            [
                (device_id, start.isoformat(), 208.0),
                (device_id, (start + timedelta(seconds=10)).isoformat(), 210.0),
            ],
        )

    result = list(
        public._history_rows(
            device_id, start.isoformat(), (start + timedelta(minutes=1)).isoformat()
        )
    )

    assert [row["voltage"] for row in result] == [208.0, 210.0]


def test_public_custom_range_is_limited_to_30_days():
    end = datetime.now(UTC)
    start = end - timedelta(days=31)

    with pytest.raises(HTTPException) as error:
        public._range_bounds(24, start.isoformat(), end.isoformat())

    assert error.value.status_code == 422


def test_public_query_slots_fail_fast_when_capacity_is_exhausted():
    assert public._PUBLIC_QUERY_SLOTS.acquire(blocking=False)
    assert public._PUBLIC_QUERY_SLOTS.acquire(blocking=False)
    try:
        with pytest.raises(HTTPException) as error:
            next(public._public_query_slot())
        assert error.value.status_code == 503
        assert error.value.headers["Retry-After"] == "5"
    finally:
        public._PUBLIC_QUERY_SLOTS.release()
        public._PUBLIC_QUERY_SLOTS.release()


def test_public_sql_helpers_reject_mutations():
    device_id = add_device()
    start = datetime(2026, 12, 1, tzinfo=UTC)
    with db.connection() as con:
        con.execute(
            "INSERT INTO readings(device_id,captured_at,voltage) VALUES(?,?,?)",
            (device_id, start.isoformat(), 208.0),
        )

    with pytest.raises(sqlite3.OperationalError):
        public._rows("DELETE FROM readings WHERE device_id=?", (device_id,))

    assert db.row("SELECT COUNT(*) AS count FROM readings")["count"] == 1


def test_public_response_cache_coalesces_streaming_gets(monkeypatch):
    monkeypatch.setattr(main, "_PUBLIC_RESPONSE_CACHE", OrderedDict())
    monkeypatch.setattr(main, "_PUBLIC_RESPONSE_CACHE_BYTES", 0)
    monkeypatch.setattr(
        main,
        "_PUBLIC_RESPONSE_CACHE_LOCKS",
        {
            name: asyncio.Lock()
            for name in ("status", "history", "episodes", "intervals")
        },
    )
    monkeypatch.setattr(main, "_PUBLIC_RESPONSE_CACHE_STATE_LOCK", asyncio.Lock())
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/api/public/status",
        "raw_path": b"/api/public/status",
        "query_string": b"",
        "headers": [],
        "server": ("localhost", 80),
        "client": ("127.0.0.1", 12345),
    }
    request = Request(scope)
    calls = 0

    async def scenario():
        async def call_next(_request):
            nonlocal calls
            calls += 1

            async def body():
                yield b'{"voltage_v":220}'

            return StreamingResponse(body(), media_type="application/json")

        first = await main._cached_public_response(request, call_next)
        second = await main._cached_public_response(request, call_next)
        assert first.body == b'{"voltage_v":220}'
        assert second.body == first.body

    asyncio.run(scenario())
    assert calls == 1
    assert len(b'{"voltage_v":220}') == main._PUBLIC_RESPONSE_CACHE_BYTES


def test_public_response_cache_bookkeeping_is_safe_across_endpoints(monkeypatch):
    monkeypatch.setattr(main, "_PUBLIC_RESPONSE_CACHE", OrderedDict())
    monkeypatch.setattr(main, "_PUBLIC_RESPONSE_CACHE_BYTES", 0)
    monkeypatch.setattr(
        main,
        "_PUBLIC_RESPONSE_CACHE_LOCKS",
        {
            name: asyncio.Lock()
            for name in ("status", "history", "episodes", "intervals")
        },
    )
    monkeypatch.setattr(main, "_PUBLIC_RESPONSE_CACHE_STATE_LOCK", asyncio.Lock())

    def request_for(path):
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": [],
            "server": ("localhost", 80),
            "client": ("127.0.0.1", 12345),
        }
        return Request(scope)

    async def scenario():
        async def call_next(request):
            await asyncio.sleep(0.01)
            return StreamingResponse(
                iter([request.url.path.encode()]),
                media_type="application/json",
            )

        await asyncio.gather(
            main._cached_public_response(request_for("/api/public/status"), call_next),
            main._cached_public_response(request_for("/api/public/history"), call_next),
            main._cached_public_response(request_for("/api/public/episodes"), call_next),
            main._cached_public_response(request_for("/api/public/intervals"), call_next),
        )

    asyncio.run(scenario())
    assert sum(
        entry[3] for entry in main._PUBLIC_RESPONSE_CACHE.values()
    ) == main._PUBLIC_RESPONSE_CACHE_BYTES
    assert len(main._PUBLIC_RESPONSE_CACHE) == 4
