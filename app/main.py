import asyncio
import csv
import io
import os
import secrets
import sqlite3
import tempfile
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from starlette.background import BackgroundTask

from . import __version__ as VERSION
from . import database as db
from .database import DB_PATH
from .public import router as public_router
from .services import (
    archive_readings,
    check_budget_alerts,
    cloud_devices,
    control_device,
    detect_protocol,
    device_summaries,
    live_power_total,
    mark_poll_failure,
    persist_reading,
    poll_with_retry,
    polling_loop,
    read_raw_dps,
    reading_is_stale,
    summary,
    test_lan_endpoint,
    trend_rows,
)

STATIC = Path(__file__).parent / "static"

DEFAULT_PROJECT_URL = "https://github.com/FlashZ/socketeer"
DEFAULT_SUPPORT_URL = "https://buymeacoffee.com/nickkb"


def _safe_url(value: str) -> str:
    """Allow only http(s) links. These end up as hrefs in the dashboard footer."""
    value = (value or "").strip()
    return value if value.startswith(("http://", "https://")) else ""


def about_links() -> dict:
    """Footer identity, overridable so a fork points at its own project and funding."""
    project = _safe_url(db.env("PROJECT_URL", DEFAULT_PROJECT_URL))
    licence = _safe_url(
        db.env("LICENSE_URL") or (f"{project.rstrip('/')}/blob/main/LICENSE" if project else "")
    )
    return {
        "name": db.env("PROJECT_NAME", "Monitor de tensión").strip()[:60] or "Monitor de tensión",
        "version": VERSION,
        "project_url": project,
        "license_url": licence,
        # A fork sets this to an empty string to drop the link entirely, rather
        # than soliciting on the upstream author's behalf.
        "support_url": _safe_url(db.env("SUPPORT_URL", DEFAULT_SUPPORT_URL)),
    }


def describe(exc: Exception) -> str:
    """Render an exception for the UI. Several, notably TimeoutError, stringify empty."""
    if isinstance(exc, TimeoutError | asyncio.TimeoutError):
        return "the plug did not reply within 30 seconds"
    return str(exc) or exc.__class__.__name__


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.initialise()
    app.state.poll_lock = asyncio.Lock()
    task = asyncio.create_task(polling_loop(app.state.poll_lock))
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


app = FastAPI(title="Monitor de tensión eléctrica", version=VERSION, lifespan=lifespan)
app.include_router(public_router)


@app.middleware("http")
async def optional_basic_auth(request: Request, call_next):
    """Separate the public hostname from the private administration surface."""
    public_host = db.env("PUBLIC_HOST").strip().lower().split(":")[0]
    request_host = (request.url.hostname or "").lower()
    is_public_host = bool(public_host and request_host == public_host)
    path = request.url.path
    # On the dedicated public hostname, expose the read-only evidence dashboard
    # at / so Cloudflare Tunnel origins do not need a path component.
    if is_public_host and path == "/":
        request.scope["path"] = "/public/"
        request.scope["raw_path"] = b"/public/"
        path = "/public/"
    is_public_path = path in {"/public", "/public/"} or path.startswith("/api/public/")
    if is_public_host and not is_public_path:
        return Response("Not Found", status_code=404)

    # The public evidence page is read-only and intentionally has no Basic Auth
    # prompt. The configured public hostname cannot reach private routes.
    if is_public_host and is_public_path:
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
        response.headers["Cache-Control"] = "no-store"
        return response

    password = db.env("AUTH_PASSWORD")
    if not password or path in {