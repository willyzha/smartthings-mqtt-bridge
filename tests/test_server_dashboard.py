"""Tests for BridgeServer HTTP status and control endpoints."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from smartthings_mqtt.browser_login import InteractiveBrowserLogin
from smartthings_mqtt.dashboard import SmartThingsDashboardClient
from smartthings_mqtt.server import BridgeServer


@pytest.fixture
async def bridge_client_and_app(tmp_path):
    dashboard = SmartThingsDashboardClient(storage_state_file=tmp_path / "session.json")
    dashboard.devices = {
        "dev-1": {
            "deviceId": "dev-1",
            "name": "Washer",
            "capabilities": ["washerJobState"],
        }
    }
    dashboard.device_status = {
        "dev-1": {"washerJobState": {"value": "wash", "componentId": "main"}}
    }

    mock_browser = InteractiveBrowserLogin()
    mock_browser.run_websocket_session = AsyncMock()
    server = BridgeServer(dashboard_client=dashboard, browser_login=mock_browser)
    return server, dashboard


@pytest.mark.asyncio
async def test_bridge_endpoints(bridge_client_and_app):
    server, dashboard = bridge_client_and_app
    app = server.app

    async with TestClient(TestServer(app)) as client:
        # GET / (built-in mobile sign-in and cookie refresh Web UI)
        resp = await client.get("/")
        assert resp.status == 200
        html = await resp.text()
        assert "SmartThings MQTT Bridge" in html
        assert "/session" in html
        assert "/ws/login" in html
        assert "Sign In to SmartThings" in html

        # GET /health
        resp = await client.get("/health")
        assert resp.status == 200
        health = await resp.json()
        assert health["status"] == "healthy"
        assert health["devices_count"] == 1
        assert health["mqtt_enabled"] is False
        assert health["mqtt_bridge_connected"] is False
        assert "browser_login_available" in health

        # GET /ws/login upgrades to WebSocket and runs interactive session handler
        async with client.ws_connect("/ws/login") as ws:
            await ws.close()
        server.browser_login.run_websocket_session.assert_awaited_once()

        # POST /session with missing cake_session -> 400
        resp = await client.post("/session", json={"cookies": "other=abc"})
        assert resp.status == 400
        err_body = await resp.json()
        assert "cake_session" in err_body["error"]

        # POST /session with valid Cookie-Editor JSON -> 200 and saves storage_state.json
        import json
        import time

        future_exp = time.time() + 86400 * 29
        cookie_json = json.dumps(
            [{"name": "cake_session", "value": "fresh_val", "expirationDate": future_exp}]
        )
        resp = await client.post("/session", json={"cookies": cookie_json})
        assert resp.status == 200
        sess_res = await resp.json()
        assert sess_res["status"] == "ok"
        assert sess_res["reconnecting"] is True
        assert sess_res["cookies_saved"] == 1
        assert sess_res["days_left"] >= 28.9
        assert dashboard.storage_state_file.is_file()

        # GET /dashboard/health
        resp = await client.get("/dashboard/health")
        assert resp.status == 200
        dash_health = await resp.json()
        assert "connected" in dash_health
        assert dash_health["devices_count"] == 1

        # GET /dashboard/devices
        resp = await client.get("/dashboard/devices")
        assert resp.status == 200
        data = await resp.json()
        assert data["count"] == 1
        assert data["devices"][0]["name"] == "Washer"

        # GET /dashboard/devices/{device_id}/status
        resp = await client.get("/dashboard/devices/dev-1/status")
        assert resp.status == 200
        st = await resp.json()
        assert st["deviceId"] == "dev-1"
        assert st["state"]["washerJobState"] == "wash"

        # GET /dashboard/devices/unknown/status -> 404
        resp = await client.get("/dashboard/devices/unknown/status")
        assert resp.status == 404

        # Legacy PAT endpoints removed -> 404
        resp = await client.get("/token")
        assert resp.status == 404
        resp = await client.post("/rotate")
        assert resp.status == 404

        # POST /dashboard/devices/{device_id}/command
        dashboard.async_send_command = AsyncMock(return_value={"status": "OK"})
        resp = await client.post(
            "/dashboard/devices/dev-1/command",
            json={"capability": "switch", "command": "on"},
        )
        assert resp.status == 200
        res = await resp.json()
        assert res["status"] == "success"
        dashboard.async_send_command.assert_awaited_once_with(
            device_id="dev-1",
            capability="switch",
            command="on",
            arguments=[],
            component_id="main",
        )
