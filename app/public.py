"""Read-only public voltage evidence endpoints and page.

This router intentionally exposes voltage telemetry only. The public hostname is
restricted by the host gate in main.py; never mount this app as a separate admin UI.
"""

import math
import statistics
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from threading import BoundedSemaphore

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import FileResponse

from . import database as db

router = APIRouter()
STATIC = Path(__file__).parent / "static"


# Limit simultaneous historical scans so public traffic cannot exhaust memory
# or starve the collector's SQLite writer.
_PUBLIC_QUERY_SLOTS = BoundedSemaphore(2)
MAX_PUBLIC_RANGE = timedelta(days=30)


def _public_query_slot():
    if not _PUBLIC_QUERY_SLOTS.acquire(blocking=False):
        raise HTTPException(
            503,
            "Servicio ocupado; reintenta en unos segundos.",
            headers={"Retry-After": "5"},
        )
    try:
        yield
    finally:
        _PUBLIC_QUERY_SLOTS.release()


def _rows(query: str, parameters=()):
    # All public SQL is explicitly read-only; never let a public endpoint mutate
    # the telemetry database, even if a future query is accidentally changed.
    with db.connection() as con:
        con.execute("PRAGMA query_only=ON")
        return [dict(item) for item in con.execute(query, parameters).fetchall()]


def _row(query: str, parameters=()):
    result = _rows(query, parameters)
    return result[0] if result else None


@lru_cache(maxsize=2)
def _available_day_rows(device_id: int, hour_bucket: int):
    # Calendar availability changes slowly; avoid scanning the full history on
    # every 10-second live-status refresh.
    return _rows(
        """SELECT MIN(captured_at) AS first, MAX(captured_at) AS last
           FROM readings WHERE device_id=? AND voltage IS NOT NULL
           GROUP BY substr(captured_at,1,10)""",
        (device_id,),
    )


@lru_cache(maxsize=1)
def _sample_count(device_id: int, ten_second_bucket: int):
    return _row(
        "SELECT COUNT(*) AS count FROM readings WHERE device_id=? AND voltage IS NOT NULL",
        (device_id,),
    )


def _device():
    devices = _rows(
        """SELECT id FROM devices
           WHERE enabled=1 AND archived_at IS NULL
           ORDER BY id"""
    )
    if not devices:
        raise HTTPException(503, "No hay un medidor de tensión activo")
    # This installation uses one dedicated supply-voltage meter. If more are
    # configured, use the one with the most recent voltage sample.
    candidates = []
    for item in devices:
        row = _row(
            """SELECT MAX(captured_at) AS latest FROM readings
               WHERE device_id=? AND voltage IS NOT NULL""",
            (item["id"],),
        )
        if row and row["latest"]:
            candidates.append((row["latest"], item["id"]))
    if not candidates:
        raise HTTPException(503, "Todavía no hay lecturas de tensión")
    return max(candidates)[1]


@lru_cache(maxsize=1)
def _zone():
    from zoneinfo import ZoneInfo

    return ZoneInfo(db.settings()["timezone"])


def _stamp(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(_zone()).isoformat()


def _range_bounds(hours: int, start: str | None, end: str | None):
    """Return a validated UTC half-open range for public dashboard queries."""
    if bool(start) != bool(end):
        raise HTTPException(422, "Indica ambas fechas: inicio y fin")
    if start and end:
        try:
            start_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
            end_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
        except ValueError as exc:
            raise HTTPException(422, "Formato de fecha inválido") from exc
        if start_dt.tzinfo is None or end_dt.tzinfo is None:
            raise HTTPException(422, "Las fechas deben incluir zona horaria")
        start_dt, end_dt = start_dt.astimezone(UTC), end_dt.astimezone(UTC)
        if end_dt <= start_dt:
            raise HTTPException(422, "La fecha final debe ser posterior a la inicial")
        if end_dt - start_dt > MAX_PUBLIC_RANGE:
            raise HTTPException(422, "El período público no puede superar 30 días")
        return start_dt.isoformat(timespec="seconds"), end_dt.isoformat(timespec="seconds")
    end_dt = datetime.fromtimestamp(int(datetime.now(UTC).timestamp() // 10) * 10, UTC)
    return (end_dt - timedelta(hours=hours)).isoformat(), end_dt.isoformat()


def _history_rows(device_id: int, since: str, until: str):
    """Stream raw samples; never materialize a month of readings in RAM."""
    with db.connection() as con:
        con.execute("PRAGMA query_only=ON")
        cursor = con.execute(
            """SELECT captured_at, voltage FROM readings
               WHERE device_id=? AND captured_at>=? AND captured_at<?
                 AND voltage IS NOT NULL
               ORDER BY captured_at""",
            (device_id, since, until),
        )
        for item in cursor:
            yield dict(item)


def _episodes(rows, predicate, label):
    """Aggregate a stream and retain at most the newest 500 episodes."""
    episodes = []
    total = 0
    previous_time = None
    first_text = last_text = None
    first_time = last_time = None
    minimum = voltage_sum = 0.0
    sample_count = 0

    def finish(recovery=None, interrupted=False):
        nonlocal total, first_text, last_text, first_time, last_time
        nonlocal minimum, voltage_sum, sample_count
        if not sample_count:
            return
        recovery_time = (
            datetime.fromisoformat(recovery["captured_at"].replace("Z", "+00:00"))
            if recovery
            else None
        )
        end_time = recovery_time or last_time
        end_text = recovery["captured_at"] if recovery else last_text
        duration = max(0, (end_time - first_time).total_seconds())
        episodes.append(
            {
                "kind": label,
                "start": _stamp(first_text),
                "end": _stamp(end_text),
                "recovered": bool(recovery),
                "interrupted": interrupted,
                "duration_seconds": round(duration),
                "duration_label": _duration(duration),
                "minimum_v": round(minimum, 2),
                "average_v": round(voltage_sum / sample_count, 2),
                "samples": sample_count,
            }
        )
        total += 1
        if len(episodes) > 500:
            episodes.pop(0)
        first_text = last_text = first_time = last_time = None
        minimum = voltage_sum = 0.0
        sample_count = 0

    for row in rows:
        stamp_text = row["captured_at"]
        stamp = datetime.fromisoformat(stamp_text.replace("Z", "+00:00"))
        voltage = float(row["voltage"])
        gap = (stamp - previous_time).total_seconds() if previous_time else None
        if sample_count and (gap is None or gap <= 0 or gap > 20):
            finish(interrupted=True)
        if predicate(voltage):
            if not sample_count:
                first_text, first_time, minimum = stamp_text, stamp, voltage
            last_text, last_time = stamp_text, stamp
            minimum = min(minimum, voltage)
            voltage_sum += voltage
            sample_count += 1
        elif sample_count:
            finish(recovery=row)
        previous_time = stamp
    if sample_count:
        finish()
    episodes.reverse()
    return total, episodes


def _duration(seconds):
    seconds = max(0, int(seconds))
    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    if days:
        return f"{days} d {hours} h {minutes} min"
    if hours:
        return f"{hours} h {minutes} min"
    if minutes:
        return f"{minutes} min {seconds} s"
    return f"{seconds} s"


@router.get("/public/", include_in_schema=False)
@router.get("/public", include_in_schema=False)
def public_page():
    return FileResponse(
        STATIC / "public.html",
        media_type="text/html",
        headers={"Cache-Control": "no-store"},
    )


@router.get("/api/public/status")
def public_status():
    device_id = _device()
    latest = _row(
        """SELECT captured_at,voltage FROM readings
           WHERE device_id=? AND voltage IS NOT NULL
           ORDER BY captured_at DESC LIMIT 1""",
        (device_id,),
    )
    first = _row(
        "SELECT MIN(captured_at) AS first FROM readings WHERE device_id=? AND voltage IS NOT NULL",
        (device_id,),
    )
    count = _sample_count(device_id, int(datetime.now(UTC).timestamp() // 10))
    available_dates = set()
    hour_bucket = int(datetime.now(UTC).timestamp() // 3600)
    for item in _available_day_rows(device_id, hour_bucket):
        available_dates.add(_stamp(item["first"])[:10])
        available_dates.add(_stamp(item["last"])[:10])
    available_dates = sorted(available_dates)
    now = datetime.now(UTC)
    captured = datetime.fromisoformat(latest["captured_at"].replace("Z", "+00:00"))
    age = max(0, (now - captured).total_seconds())
    voltage = float(latest["voltage"])
    state = (
        "stale"
        if age > 35
        else ("critical" if voltage < 209 else "warning" if voltage < 215 else "ok")
    )
    return {
        "voltage_v": round(voltage, 2),
        "state": state,
        "captured_at": _stamp(latest["captured_at"]),
        "age_seconds": round(age),
        "first_reading_at": _stamp(first["first"]),
        "available_dates": available_dates,
        "samples_total": count["count"],
        "nominal_v": 220,
        "warning_v": 212,
        "limit_v": 209,
        "timezone": db.settings()["timezone"],
        "server_time": now.isoformat(),
    }


@router.get("/api/public/history", dependencies=[Depends(_public_query_slot)])
def public_history(
    hours: int = Query(default=24, ge=1, le=720),
    start: str | None = None,
    end: str | None = None,
):
    device_id = _device()
    since, until = _range_bounds(hours, start, end)
    rows = _rows(
        """SELECT substr(captured_at,1,16) AS bucket,
                  AVG(voltage) AS average_v, MIN(voltage) AS minimum_v,
                  MAX(voltage) AS maximum_v, COUNT(*) AS samples
           FROM readings
           WHERE device_id=? AND captured_at>=? AND captured_at<? AND voltage IS NOT NULL
           GROUP BY bucket ORDER BY bucket""",
        (device_id, since, until),
    )
    return {
        "hours": hours,
        "points": [
            {
                "timestamp": _stamp(row["bucket"] + ":00+00:00"),
                "average_v": round(float(row["average_v"]), 2),
                "minimum_v": round(float(row["minimum_v"]), 2),
                "maximum_v": round(float(row["maximum_v"]), 2),
                "samples": row["samples"],
            }
            for row in rows
        ],
    }


@router.get("/api/public/episodes", dependencies=[Depends(_public_query_slot)])
def public_episodes(
    kind: str = Query(pattern=r"^(below209|near|abrupt|custom)$"),
    threshold: float | None = Query(default=None, ge=1, le=600),
    hours: int = Query(default=24, ge=1, le=720),
    start: str | None = None,
    end: str | None = None,
):
    if threshold is not None and not math.isfinite(threshold):
        raise HTTPException(422, "El umbral debe ser un número finito")
    if kind == "custom" and threshold is None:
        raise HTTPException(422, "Indica un umbral personalizado")
    device_id = _device()
    since, until = _range_bounds(hours, start, end)
    if kind == "below209":
        total_count, episodes = _episodes(
            _history_rows(device_id, since, until),
            lambda value: value < 209.0,
            "below209",
        )
    elif kind == "near":
        total_count, episodes = _episodes(
            _history_rows(device_id, since, until),
            lambda value: 209.0 <= value < 212.0,
            "near",
        )
    elif kind == "custom":
        total_count, episodes = _episodes(
            _history_rows(device_id, since, until),
            lambda value: value < threshold,
            "custom",
        )
    else:
        total_count = 0
        # Use the alert episode ledger, not a fresh heuristic scan. This lists
        # the actual voltage episodes that generated notifications.
        alerts = _rows(
            """SELECT created_at, resolved_at FROM alerts
               WHERE kind='supply_voltage' AND device_id IS NULL AND created_at>=? AND created_at<?
               ORDER BY created_at DESC LIMIT 100""",
            (since, until),
        )
        episodes = []
        for alert in alerts:
            started = alert["created_at"]
            resolved = alert["resolved_at"]
            recovered_in_range = bool(resolved and resolved < until)
            sample_end = resolved if recovered_in_range else until
            stats = _row(
                """SELECT MIN(voltage) AS minimum_v, AVG(voltage) AS average_v,
                          COUNT(*) AS samples, MAX(captured_at) AS last_at,
                          (SELECT voltage FROM readings AS first_sample
                           WHERE first_sample.device_id=? AND first_sample.captured_at>=?
                             AND first_sample.captured_at<? AND first_sample.voltage IS NOT NULL
                           ORDER BY first_sample.captured_at LIMIT 1) AS initial_voltage
                   FROM readings
                   WHERE device_id=? AND captured_at>=? AND captured_at<?
                     AND voltage IS NOT NULL""",
                (device_id, started, sample_end, device_id, started, sample_end),
            )
            if not stats or not stats["samples"] or not stats["last_at"]:
                continue
            finish_at = resolved if recovered_in_range else stats["last_at"]
            baseline_rows = _rows(
                """SELECT captured_at, voltage FROM readings
                   WHERE device_id=? AND captured_at>=? AND captured_at<?
                     AND voltage IS NOT NULL ORDER BY captured_at DESC LIMIT 18""",
                (
                    device_id,
                    (
                        datetime.fromisoformat(started.replace("Z", "+00:00"))
                        - timedelta(minutes=3)
                    ).isoformat(),
                    started,
                ),
            )
            baseline = None
            if len(baseline_rows) >= 6:
                oldest = datetime.fromisoformat(
                    baseline_rows[-1]["captured_at"].replace("Z", "+00:00")
                )
                began = datetime.fromisoformat(started.replace("Z", "+00:00"))
                if began - oldest >= timedelta(seconds=60):
                    baseline = statistics.median(float(row["voltage"]) for row in baseline_rows)
            initial_voltage = float(stats["initial_voltage"])
            drop = max(0.0, baseline - initial_voltage) if baseline is not None else None
            start_dt = datetime.fromisoformat(started.replace("Z", "+00:00"))
            end_dt = datetime.fromisoformat(finish_at.replace("Z", "+00:00"))
            duration = max(0, (end_dt - start_dt).total_seconds())
            episodes.append(
                {
                    "kind": "abrupt",
                    "start": _stamp(started),
                    "end": _stamp(resolved if recovered_in_range else finish_at),
                    "recovered": recovered_in_range,
                    "interrupted": False,
                    "duration_seconds": round(duration),
                    "duration_label": _duration(duration),
                    "minimum_v": round(float(stats["minimum_v"]), 2),
                    "average_v": round(float(stats["average_v"]), 2),
                    "samples": stats["samples"],
                    "maximum_drop_v": round(drop, 2) if drop is not None else None,
                    "reference_v": round(baseline, 2) if baseline is not None else None,
                    "initial_v": round(initial_voltage, 2),
                    "classification": (
                        "Caída crítica"
                        if drop is not None and (drop >= 8 or drop >= baseline * 0.04)
                        else "Caída significativa"
                    ),
                }
            )

    if kind == "abrupt":
        episodes.sort(key=lambda event: event["start"], reverse=True)
        total_count = len(episodes)
    return {
        "kind": kind,
        "threshold_v": threshold
        if kind == "custom"
        else (209 if kind == "below209" else 212 if kind == "near" else None),
        "count": total_count,
        "episodes": episodes[:500],
    }


@router.get("/api/public/intervals", dependencies=[Depends(_public_query_slot)])
def public_intervals(
    hours: int = Query(default=24, ge=1, le=720),
    start: str | None = None,
    end: str | None = None,
):
    """15-minute averages, the interval basis referenced by the NTCSE."""
    device_id = _device()
    since, until = _range_bounds(hours, start, end)
    rows = _rows(
        """SELECT CAST(strftime('%s',captured_at) AS INTEGER)/900 AS period,
                  AVG(voltage) AS average_v, MIN(voltage) AS minimum_v,
                  MAX(voltage) AS maximum_v, COUNT(*) AS samples
           FROM readings
           WHERE device_id=? AND captured_at>=? AND captured_at<? AND voltage IS NOT NULL
           GROUP BY period ORDER BY period DESC""",
        (device_id, since, until),
    )
    result = []
    for row in rows:
        start = datetime.fromtimestamp(row["period"] * 900, UTC)
        result.append(
            {
                "start": _stamp(start.isoformat()),
                "end": _stamp((start + timedelta(minutes=15)).isoformat()),
                "average_v": round(float(row["average_v"]), 2),
                "minimum_v": round(float(row["minimum_v"]), 2),
                "maximum_v": round(float(row["maximum_v"]), 2),
                "samples": row["samples"],
                "below_limit": float(row["average_v"]) < 209.0,
                "near_limit": 209.0 <= float(row["average_v"]) < 212.0,
                "sample_complete": row["samples"] >= 81,
            }
        )
    return {"hours": hours, "count": len(result), "intervals": result}
