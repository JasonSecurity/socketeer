"""Read-only public voltage evidence endpoints and page.

This router intentionally exposes voltage telemetry only. The public hostname is
restricted by the host gate in main.py; never mount this app as a separate admin UI.
"""
import math
import statistics
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import FileResponse

from . import database as db

router = APIRouter()
STATIC = Path(__file__).parent / "static"


def _device():
    devices = db.rows(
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
        row = db.row(
            """SELECT MAX(captured_at) AS latest FROM readings
               WHERE device_id=? AND voltage IS NOT NULL""",
            (item["id"],),
        )
        if row and row["latest"]:
            candidates.append((row["latest"], item["id"]))
    if not candidates:
        raise HTTPException(503, "Todavía no hay lecturas de tensión")
    return max(candidates)[1]


def _zone():
    from zoneinfo import ZoneInfo
    return ZoneInfo(db.settings()["timezone"])


def _stamp(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(_zone()).isoformat()


def _history_rows(device_id: int, since: str, until: str | None = None):
    if until:
        return db.rows(
            """SELECT captured_at, voltage FROM readings
               WHERE device_id=? AND captured_at>=? AND captured_at<=?
                 AND voltage IS NOT NULL
               ORDER BY captured_at""",
            (device_id, since, until),
        )
    return db.rows(
        """SELECT captured_at, voltage FROM readings
           WHERE device_id=? AND captured_at>=? AND voltage IS NOT NULL
           ORDER BY captured_at""",
        (device_id, since),
    )


def _episodes(rows, predicate, label):
    """Group consecutive qualifying samples; do not bridge gaps over 20 seconds."""
    episodes = []
    active = []
    previous_time = None

    def finish(recovery=None, interrupted=False):
        nonlocal active
        if not active:
            return
        first = datetime.fromisoformat(active[0]["captured_at"].replace("Z", "+00:00"))
        last = datetime.fromisoformat(active[-1]["captured_at"].replace("Z", "+00:00"))
        recovery_time = (
            datetime.fromisoformat(recovery["captured_at"].replace("Z", "+00:00"))
            if recovery else None
        )
        end = recovery_time or last
        duration = max(0, (end - first).total_seconds())
        values = [float(row["voltage"]) for row in active]
        episodes.append({
            "kind": label,
            "start": _stamp(active[0]["captured_at"]),
            "end": _stamp(recovery["captured_at"] if recovery else active[-1]["captured_at"]),
            "recovered": bool(recovery),
            "interrupted": interrupted,
            "duration_seconds": round(duration),
            "duration_label": _duration(duration),
            "minimum_v": round(min(values), 2),
            "average_v": round(sum(values) / len(values), 2),
            "samples": len(active),
        })
        active = []

    for row in rows:
        stamp = datetime.fromisoformat(row["captured_at"].replace("Z", "+00:00"))
        qualifies = predicate(float(row["voltage"]))
        gap = (stamp - previous_time).total_seconds() if previous_time else None
        if active and (gap is None or gap <= 0 or gap > 20):
            finish(interrupted=True)
        if qualifies:
            active.append(row)
        elif active:
            finish(recovery=row)
        previous_time = stamp
    if active:
        finish()
    return episodes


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
    latest = db.row(
        """SELECT captured_at,voltage FROM readings
           WHERE device_id=? AND voltage IS NOT NULL
           ORDER BY captured_at DESC LIMIT 1""",
        (device_id,),
    )
    first = db.row(
        "SELECT MIN(captured_at) AS first FROM readings WHERE device_id=? AND voltage IS NOT NULL",
        (device_id,),
    )
    count = db.row(
        "SELECT COUNT(*) AS count FROM readings WHERE device_id=? AND voltage IS NOT NULL",
        (device_id,),
    )
    now = datetime.now(UTC)
    captured = datetime.fromisoformat(latest["captured_at"].replace("Z", "+00:00"))
    age = max(0, (now - captured).total_seconds())
    voltage = float(latest["voltage"])
    state = "stale" if age > 35 else ("critical" if voltage < 209 else "warning" if voltage < 215 else "ok")
    return {
        "voltage_v": round(voltage, 2),
        "state": state,
        "captured_at": _stamp(latest["captured_at"]),
        "age_seconds": round(age),
        "first_reading_at": _stamp(first["first"]),
        "samples_total": count["count"],
        "nominal_v": 220,
        "warning_v": 212,
        "limit_v": 209,
        "timezone": db.settings()["timezone"],
        "server_time": now.isoformat(),
    }


@router.get("/api/public/history")
def public_history(hours: int = Query(default=24, ge=1, le=720)):
    device_id = _device()
    since = (datetime.now(UTC) - timedelta(hours=hours)).isoformat()
    rows = db.rows(
        """SELECT substr(captured_at,1,16) AS bucket,
                  AVG(voltage) AS average_v, MIN(voltage) AS minimum_v,
                  MAX(voltage) AS maximum_v, COUNT(*) AS samples
           FROM readings
           WHERE device_id=? AND captured_at>=? AND voltage IS NOT NULL
           GROUP BY bucket ORDER BY bucket""",
        (device_id, since),
    )
    return {
        "hours": hours,
        "points": [{
            "timestamp": _stamp(row["bucket"] + ":00+00:00"),
            "average_v": round(float(row["average_v"]), 2),
            "minimum_v": round(float(row["minimum_v"]), 2),
            "maximum_v": round(float(row["maximum_v"]), 2),
            "samples": row["samples"],
        } for row in rows],
    }


@router.get("/api/public/episodes")
def public_episodes(
    kind: str = Query(pattern=r"^(below209|near|abrupt|custom)$"),
    threshold: float | None = Query(default=None, ge=1, le=600),
    hours: int = Query(default=720, ge=1, le=2160),
):
    if threshold is not None and not math.isfinite(threshold):
        raise HTTPException(422, "El umbral debe ser un número finito")
    if kind == "custom" and threshold is None:
        raise HTTPException(422, "Indica un umbral personalizado")
    device_id = _device()
    since_dt = datetime.now(UTC) - timedelta(hours=hours)
    since = since_dt.isoformat()
    rows = _history_rows(device_id, since)

    if kind == "below209":
        episodes = _episodes(rows, lambda value: value < 209.0, "below209")
    elif kind == "near":
        episodes = _episodes(rows, lambda value: 209.0 <= value < 212.0, "near")
    elif kind == "custom":
        episodes = _episodes(rows, lambda value: value < threshold, "custom")
    else:
        # Reconstruct the same adaptive-drop criterion used by the alert engine.
        # This is a historical analytical view, not a second notification engine.
        episodes = []
        values = []
        for index, row in enumerate(rows):
            current = datetime.fromisoformat(row["captured_at"].replace("Z", "+00:00"))
            prior = []
            for old in reversed(rows[max(0, index - 18):index]):
                old_time = datetime.fromisoformat(old["captured_at"].replace("Z", "+00:00"))
                if current - old_time > timedelta(minutes=3):
                    break
                prior.append(float(old["voltage"]))
            if len(prior) < 6:
                continue
            oldest_prior = datetime.fromisoformat(
                rows[max(0, index - 18)]["captured_at"].replace("Z", "+00:00")
            )
            if current - oldest_prior < timedelta(seconds=60):
                continue
            baseline = statistics.median(prior)
            drop = baseline - float(row["voltage"])
            limit = max(4.0, baseline * 0.02)
            if drop >= limit:
                values.append({
                    "captured_at": row["captured_at"],
                    "voltage": row["voltage"],
                    "drop_v": round(drop, 2),
                    "baseline_v": round(baseline, 2),
                })
        # Merge consecutive abrupt-drop candidates into one event.
        for item in values:
            stamp = datetime.fromisoformat(item["captured_at"].replace("Z", "+00:00"))
            if episodes:
                last = episodes[-1]
                last_stamp = datetime.fromisoformat(last["_last"].replace("Z", "+00:00"))
                if 0 <= (stamp - last_stamp).total_seconds() <= 30:
                    last["_last"] = item["captured_at"]
                    last["minimum_v"] = min(last["minimum_v"], float(item["voltage"]))
                    last["maximum_drop_v"] = max(last["maximum_drop_v"], item["drop_v"])
                    last["samples"] += 1
                    continue
            episodes.append({
                "kind": "abrupt", "start": _stamp(item["captured_at"]),
                "end": _stamp(item["captured_at"]), "_last": item["captured_at"],
                "recovered": False, "interrupted": False, "duration_seconds": 0,
                "duration_label": "Puntual / por confirmar",
                "minimum_v": float(item["voltage"]), "average_v": float(item["voltage"]),
                "maximum_drop_v": item["drop_v"], "reference_v": item["baseline_v"],
                "samples": 1,
            })
        for event in episodes:
            event.pop("_last", None)
            start = datetime.fromisoformat(event["start"].replace("Z", "+00:00"))
            later = next((r for r in rows if datetime.fromisoformat(r["captured_at"].replace("Z", "+00:00")) > start and float(r["voltage"]) >= 214), None)
            if later:
                end = datetime.fromisoformat(later["captured_at"].replace("Z", "+00:00"))
                event["end"] = _stamp(later["captured_at"])
                event["recovered"] = True
                event["duration_seconds"] = round((end - start).total_seconds())
                event["duration_label"] = _duration(event["duration_seconds"])

    episodes.sort(key=lambda event: event["start"], reverse=True)
    return {
        "kind": kind,
        "threshold_v": threshold if kind == "custom" else (209 if kind == "below209" else 212 if kind == "near" else None),
        "count": len(episodes),
        "episodes": episodes[:500],
    }


@router.get("/api/public/intervals")
def public_intervals(hours: int = Query(default=720, ge=1, le=2160)):
    """15-minute averages, the interval basis referenced by the NTCSE."""
    device_id = _device()
    since = (datetime.now(UTC) - timedelta(hours=hours)).isoformat()
    rows = db.rows(
        """SELECT CAST(strftime('%s',captured_at) AS INTEGER)/900 AS period,
                  AVG(voltage) AS average_v, MIN(voltage) AS minimum_v,
                  MAX(voltage) AS maximum_v, COUNT(*) AS samples
           FROM readings
           WHERE device_id=? AND captured_at>=? AND voltage IS NOT NULL
           GROUP BY period ORDER BY period DESC""",
        (device_id, since),
    )
    result = []
    for row in rows:
        start = datetime.fromtimestamp(row["period"] * 900, UTC)
        result.append({
            "start": _stamp(start.isoformat()),
            "end": _stamp((start + timedelta(minutes=15)).isoformat()),
            "average_v": round(float(row["average_v"]), 2),
            "minimum_v": round(float(row["minimum_v"]), 2),
            "maximum_v": round(float(row["maximum_v"]), 2),
            "samples": row["samples"],
            "below_limit": float(row["average_v"]) < 209.0,
            "near_limit": 209.0 <= float(row["average_v"]) < 212.0,
            "sample_complete": row["samples"] >= 60,
        })
    return {"hours": hours, "count": len(result), "intervals": result}
