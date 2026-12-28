"""HTTP-level tests, covering the contract the dashboard actually depends on."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from app import database as db
from app import main, services


@pytest.fixture(autouse=True)
def temporary_database(tmp_path, monkeypatch):
    path = tmp_path / "socketeer.db"
    monkeypatch.setattr(db, "DB_PATH", str(path))
    monkeypatch.setattr(main, "DB_PATH", str(path))
    db.initialise()
    return path


@pytest.fixture
def client(monkeypatch):
    """A client with the background polling loop stubbed out."""

    async def no_polling(*_args, **_kwargs):
        return None

    monkeypatch.setattr(main, "polling_loop", no_polling)
    with TestClient(main.app) as test_client:
        yield test_client


def make_device(client, **overrides):
    payload = {
        "name": "EV charger",
        "ip_address": "192.168.1.42",
        "tuya_device_id": "eb3ea270b5dfd9b6373wrc",
        "local_key": "0123456789abcdef",
        **overrides,
    }
    response = client.post("/api/devices", json=payload)
    assert response.status_code == 200, response.text
    return response.json()["id"]


def test_health_reports_service_and_version(client):
    body = client.get("/api/health").json()
    assert body["service"] == "socketeer"
    assert body["version"]


def test_patch_accepts_the_id_the_edit_form_posts_back(client):
    """The dashboard posts the whole record, including its hidden id field."""
    device_id = make_device(client)
    response = client.patch(
        f"/api/devices/{device_id}",
        json={"id": device_id, "name": "Garage charger", "max_watts": 2400},
    )
    assert response.status_code == 200, response.text
    device = client.get("/api/devices").json()[0]
    assert device["name"] == "Garage charger"
    assert device["max_watts"] == 2400


def test_patch_still_rejects_unknown_fields(client):
    device_id = make_device(client)
    response = client.patch(f"/api/devices/{device_id}", json={"colour": "red"})
    assert response.status_code == 422


def test_patch_can_set_every_metering_channel(client):
    """The edit dialog exposes voltage and current mapping, so the API must accept it."""
    device_id = make_device(client)
    mapping = {
        "watts_dps": "19",
        "voltage_dps": "20",
        "current_dps": "18",
        "energy_dps": "17",
        "power_scale": 0.1,
        "voltage_scale": 0.01,
        "current_scale": 0.001,
        "energy_scale": 0.01,
    }
    assert client.patch(f"/api/devices/{device_id}", json=mapping).status_code == 200
    device = client.get("/api/devices").json()[0]
    for key, value in mapping.items():
        assert device[key] == value


def test_overview_excludes_stale_readings_from_live_load(client):
    device_id = make_device(client)
    with db.connection() as con:
        con.execute(
            """INSERT INTO readings(device_id,captured_at,is_on,watts,voltage,amps,
               energy_total_kwh,energy_delta_kwh) VALUES(?,?,1,900,230,4,1,0)""",
            (device_id, (datetime.now(UTC) - timedelta(hours=3)).isoformat()),
        )
        con.execute("UPDATE devices SET online=0 WHERE id=?", (device_id,))
    body = client.get("/api/overview").json()
    assert body["live_watts"] == 0
    assert body["devices"][0]["reading_stale"] is True
    assert body["devices"][0]["watts"] == 900, "the last known value is still exposed"


def test_settings_round_trip_includes_the_safety_thresholds(client):
    settings = client.get("/api/settings").json()
    settings.update(
        {
            "sustained_load_minutes": 20,
            "sustained_load_percent": 75,
            "nominal_voltage": 230,
            "voltage_tolerance_percent": 6,
        }
    )
    response = client.put("/api/settings", json=settings)
    assert response.status_code == 200, response.text
    assert response.json()["sustained_load_minutes"] == 20
    assert client.get("/api/settings").json()["voltage_tolerance_percent"] == 6


def test_purge_requires_archiving_and_the_confirmation_word(client):
    device_id = make_device(client)
    assert client.delete(f"/api/devices/{device_id}").status_code == 422
    assert client.delete(f"/api/devices/{device_id}?confirm=PURGE").status_code == 409
    client.post(f"/api/devices/{device_id}/archive?archived=true")
    assert client.delete(f"/api/devices/{device_id}?confirm=PURGE").status_code == 200


def test_duplicate_tuya_device_is_rejected(client):
    make_device(client)
    response = client.post(
        "/api/devices",
        json={
            "name": "Second copy",
            "ip_address": "192.168.1.43",
            "tuya_device_id": "eb3ea270b5dfd9b6373wrc",
            "local_key": "0123456789abcdef",
        },
    )
    assert response.status_code == 409


def test_trends_csv_is_downloadable(client):
    response = client.get("/api/trends.csv?hours=24")
    assert response.status_code == 200
    assert "socketeer-trends.csv" in response.headers["content-disposition"]
    assert (
        response.text.splitlines()[0]
        == "bucket,kwh,avg_watts,avg_voltage,min_voltage,max_voltage,samples"
    )


def test_trends_rejects_an_unknown_bucket(client):
    assert client.get("/api/trends?bucket=fortnight").status_code == 422


def test_timer_must_be_in_the_future(client):
    device_id = make_device(client)
    past = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    response = client.post(
        "/api/timers", json={"device_id": device_id, "action": "off", "run_at": past}
    )
    assert response.status_code == 422


def test_static_assets_the_pwa_needs_are_served(client):
    assert client.get("/manifest.webmanifest").status_code == 200
    assert client.get("/icon.svg").status_code == 200
    assert client.get("/sw.js").status_code == 200


def test_about_uses_project_defaults(client):
    body = client.get("/api/about").json()
    assert body["name"] == "Monitor de tensión"
    assert body["version"]
    assert body["project_url"] == "https://github.com/FlashZ/socketeer"
    assert body["license_url"].endswith("/blob/main/LICENSE")
    assert body["support_url"].startswith("https://")


def test_about_can_be_rebranded_by_a_fork(client, monkeypatch):
    monkeypatch.setenv("SOCKETEER_PROJECT_NAME", "PlugWatch")
    monkeypatch.setenv("SOCKETEER_PROJECT_URL", "https://example.org/plugwatch")
    monkeypatch.setenv("SOCKETEER_SUPPORT_URL", "")
    body = client.get("/api/about").json()
    assert body["name"] == "PlugWatch"
    assert body["project_url"] == "https://example.org/plugwatch"
    assert body["license_url"] == "https://example.org/plugwatch/blob/main/LICENSE"
    assert body["support_url"] == "", "a fork must be able to drop the support link"


def test_about_rejects_a_non_http_url(client, monkeypatch):
    """These values are rendered as hrefs, so only http(s) may survive."""
    monkeypatch.setenv("SOCKETEER_PROJECT_URL", "javascript:alert(1)")
    monkeypatch.setenv("SOCKETEER_SUPPORT_URL", "data:text/html,<script>1</script>")
    body = client.get("/api/about").json()
    assert body["project_url"] == ""
    assert body["support_url"] == ""


def test_legacy_env_vars_still_work(monkeypatch):
    """A deployment predating the rename must keep working untouched."""
    monkeypatch.delenv("SOCKETEER_PROJECT_NAME", raising=False)
    monkeypatch.setenv("GRIDCONNECT_PROJECT_NAME", "Legacy name")
    assert db.env("PROJECT_NAME", "Socketeer") == "Legacy name"


def test_new_env_var_wins_over_the_legacy_one(monkeypatch):
    monkeypatch.setenv("GRIDCONNECT_PROJECT_NAME", "Old")
    monkeypatch.setenv("SOCKETEER_PROJECT_NAME", "New")
    assert db.env("PROJECT_NAME", "Socketeer") == "New"


def test_an_explicitly_empty_value_beats_the_default(monkeypatch):
    monkeypatch.setenv("SOCKETEER_SUPPORT_URL", "")
    assert db.env("SUPPORT_URL", "https://example.org") == ""


def test_a_pre_rename_database_is_adopted_rather_than_ignored(tmp_path, monkeypatch):
    """Renaming must not strand an existing history behind a fresh empty file."""
    monkeypatch.delenv("SOCKETEER_DB", raising=False)
    monkeypatch.delenv("GRIDCONNECT_DB", raising=False)
    # A directory of its own: the shared fixture already puts a socketeer.db in tmp_path.
    data = tmp_path / "migration"
    data.mkdir()
    new, legacy = data / "socketeer.db", data / "gridconnect.db"
    legacy.write_bytes(b"")
    assert db.resolve_db_path(str(new), str(legacy)) == str(legacy)

    # Once the new file exists it wins, and an explicit setting always wins.
    new.write_bytes(b"")
    assert db.resolve_db_path(str(new), str(legacy)) == str(new)
    monkeypatch.setenv("SOCKETEER_DB", "/tmp/chosen.db")
    assert db.resolve_db_path(str(new), str(legacy)) == "/tmp/chosen.db"


def test_voltage_detail_returns_raw_samples_and_estimates_time_below_threshold(client):
    device_id = make_device(client)
    start = datetime(2026, 12, 5, 8, 0, tzinfo=UTC)
    samples = [
        (0, 208.5),
        (10, 208.0),
        (20, 210.5),
        (30, 208.0),
        (40, 208.0),
    ]
    with db.connection() as con:
        for offset, voltage in samples:
            con.execute(
                """INSERT INTO readings(device_id,captured_at,voltage,energy_delta_kwh)
                   VALUES(?,?,?,0)""",
                (device_id, (start + timedelta(seconds=offset)).isoformat(), voltage),
            )

    response = client.get(
        "/api/voltage/detail",
        params={
            "start": start.isoformat(),
            "end": (start + timedelta(minutes=15)).isoformat(),
            "device_id": device_id,
            "threshold_low": 209,
            "threshold_high": 210,
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["count"] == 5
    assert [item["voltage"] for item in body["samples"]] == [208.5, 208.0, 210.5, 208.0, 208.0]
    assert body["minimum"] == 208.0
    assert body["maximum"] == 210.5
    low = body["thresholds"][0]
    assert low["samples_below"] == 4
    assert low["estimated_seconds_below"] == 30
    assert low["longest_estimated_seconds_below"] == 20


def test_voltage_detail_rejects_windows_longer_than_one_hour(client):
    device_id = make_device(client)
    start = datetime(2026, 12, 5, 8, 0, tzinfo=UTC)
    response = client.get(
        "/api/voltage/detail",
        params={
            "start": start.isoformat(),
            "end": (start + timedelta(hours=2)).isoformat(),
            "device_id": device_id,
        },
    )
    assert response.status_code == 422


def test_adaptive_supply_voltage_alerts_escalation_and_recovery(client, monkeypatch):
    device_id = make_device(client, name="Voltage monitor")
    device = db.rows("SELECT * FROM devices WHERE id=?", (device_id,))[0]
    sent = []
    monkeypatch.setattr(services, "publish_ntfy", lambda *args: sent.append(args))
    monkeypatch.setenv("SOCKETEER_VOLTAGE_ALERT_BELOW", "212")
    monkeypatch.setenv("SOCKETEER_VOLTAGE_ALERT_RECOVERY", "214")
    monkeypatch.setenv("SOCKETEER_VOLTAGE_ALERT_ESCALATION_STEP", "3")
    config = db.settings()
    start = datetime.now(UTC) - timedelta(minutes=4)

    def sample(offset, voltage):
        captured_at = (start + timedelta(seconds=offset)).isoformat()
        with db.connection() as con:
            con.execute(
                """INSERT INTO readings(device_id,captured_at,voltage,energy_delta_kwh)
                   VALUES(?,?,?,0)""",
                (device_id, captured_at, voltage),
            )
        asyncio.run(
            services.check_supply_voltage_alert(
                device, {"voltage": voltage, "captured_at": captured_at}, config
            )
        )

    # A stable baseline must not generate notifications.
    for offset in range(0, 80, 10):
        sample(offset, 215.4)
    assert sent == []

    # One low sample is treated as a possible glitch; the second confirms the fall.
    sample(80, 208.0)
    assert sent == []
    sample(90, 208.0)
    assert len(sent) == 1
    assert "Caída significativa" in sent[0][0]
    assert "| Hora | Tensión |" in sent[0][1]
    assert "🟢" in sent[0][1] and "🔴" in sent[0][1]

    # A new episode minimum 3 V below the previous minimum sends one escalation.
    sample(100, 204.5)
    assert len(sent) == 2
    assert "agravada" in sent[1][0].lower()

    # A single rebound is insufficient to declare recovery.
    sample(110, 214.7)
    sample(120, 214.8)
    assert len(sent) == 2
    sample(130, 214.9)
    assert len(sent) == 3
    assert "Tensión recuperada" in sent[2][0]
    assert "🔴" not in sent[2][1]
    assert (
        db.row("SELECT id FROM alerts WHERE kind='supply_voltage' AND resolved_at IS NULL") is None
    )


def test_public_voltage_dashboard_exposes_read_only_evidence(client, monkeypatch):
    monkeypatch.setenv("SOCKETEER_TIMEZONE", "America/Lima")
    device_id = make_device(client, name="Monitor voltaje")
    now = datetime.now(UTC).replace(microsecond=0)
    samples = [
        (now - timedelta(seconds=30), 208.5),
        (now - timedelta(seconds=20), 208.0),
        (now - timedelta(seconds=10), 214.5),
        (now, 220.0),
    ]
    with db.connection() as con:
        for stamp, voltage in samples:
            con.execute(
                """INSERT INTO readings(device_id,captured_at,voltage,energy_delta_kwh)
                   VALUES(?,?,?,0)""",
                (device_id, stamp.isoformat(), voltage),
            )

    assert client.get("/public/").status_code == 200
    status = client.get("/api/public/status")
    assert status.status_code == 200
    assert status.json()["voltage_v"] == 220.0
    assert status.json()["state"] == "ok"

    history = client.get("/api/public/history?hours=1")
    assert history.status_code == 200
    assert history.json()["points"]

    episodes = client.get("/api/public/episodes?kind=below209&hours=1")
    assert episodes.status_code == 200
    assert episodes.json()["count"] == 1
    episode = episodes.json()["episodes"][0]
    assert episode["minimum_v"] == 208.0
    assert episode["recovered"] is True
    assert episode["duration_seconds"] == 20

    intervals = client.get("/api/public/intervals?hours=1")
    assert intervals.status_code == 200
    assert intervals.json()["count"] >= 1

    # The public API is read-only: no device configuration endpoints are mounted.
    assert client.post("/api/public/devices", json={}).status_code == 404


def test_public_hostname_cannot_reach_private_dashboard_or_api(client, monkeypatch):
    monkeypatch.setenv("SOCKETEER_PUBLIC_HOST", "evidence.example.pe")
    headers = {"host": "evidence.example.pe"}
    assert client.get("/public/", headers=headers).status_code == 200
    assert client.get("/api/public/status", headers=headers).status_code == 503
    assert client.get("/api/devices", headers=headers).status_code == 404
    assert client.get("/", headers=headers).status_code == 200
    assert client.get("/docs", headers=headers).status_code == 404


def test_public_custom_threshold_requires_a_finite_numeric_value(client):
    assert client.get("/api/public/episodes?kind=custom").status_code == 422
    assert client.get("/api/public/episodes?kind=custom&threshold=NaN").status_code == 422
    assert client.get("/api/public/episodes?kind=custom&threshold=abc").status_code == 422


def test_public_abrupt_view_lists_notified_drop_and_recovery_duration(client):
    device_id = make_device(client, name="Voltage monitor")
    now = datetime.now(UTC).replace(microsecond=0)
    started = now - timedelta(seconds=80)
    resolved = started + timedelta(seconds=20)
    with db.connection() as con:
        for offset in range(-140, 0, 10):
            con.execute(
                """INSERT INTO readings(device_id,captured_at,voltage,energy_delta_kwh)
                   VALUES(?,?,219.6,0)""",
                (device_id, (started + timedelta(seconds=offset)).isoformat()),
            )
        for offset, voltage in ((0, 211.5), (10, 211.5), (20, 214.7)):
            con.execute(
                """INSERT INTO readings(device_id,captured_at,voltage,energy_delta_kwh)
                   VALUES(?,?,?,0)""",
                (device_id, (started + timedelta(seconds=offset)).isoformat(), voltage),
            )
        con.execute(
            """INSERT INTO alerts(device_id,kind,message,created_at,resolved_at)
               VALUES(NULL,'supply_voltage','Supply voltage event',?,?)""",
            (started.isoformat(), resolved.isoformat()),
        )

    response = client.get("/api/public/episodes?kind=abrupt&hours=1")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["count"] == 1
    event = body["episodes"][0]
    assert event["minimum_v"] == 211.5
    assert event["maximum_drop_v"] == 8.1
    assert event["classification"] == "Caída crítica"
    assert event["recovered"] is True
    assert event["duration_seconds"] == 20
