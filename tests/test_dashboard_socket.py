"""Unit tests for SmartThings Dashboard Socket.IO client."""

from __future__ import annotations

import json
from unittest.mock import AsyncMock

import pytest

from smartthings_mqtt.dashboard import (
    DashboardAuthError,
    DashboardError,
    SmartThingsDashboardClient,
    parse_cookies_to_storage_state,
)


def test_extract_cookies_missing_file(tmp_path):
    missing_file = tmp_path / "does_not_exist.json"
    client = SmartThingsDashboardClient(storage_state_file=missing_file)
    with pytest.raises(DashboardAuthError):
        client._extract_cookies_and_expiry()


def test_extract_cookies_success(tmp_path):
    state_file = tmp_path / "storage_state.json"
    state_data = {
        "cookies": [
            {"name": "cake_session", "value": "secret_cake_val", "expires": 1800000000},
            {"name": "sa_did", "value": "device_id_val", "expires": 1900000000},
        ]
    }
    state_file.write_text(json.dumps(state_data), encoding="utf-8")

    client = SmartThingsDashboardClient(storage_state_file=state_file)
    cookie_str, cake_exp = client._extract_cookies_and_expiry()

    assert "cake_session=secret_cake_val" in cookie_str
    assert "sa_did=device_id_val" in cookie_str
    assert cake_exp == 1800000000
    assert client.get_health()["session_valid"] is True


def test_parse_devices_payload():
    client = SmartThingsDashboardClient()
    client.location_id = "loc-123"

    raw_devices = [
        {
            "deviceId": "dev-1",
            "name": "Front Door",
            "capabilities": ["lock", "battery"],
        },
        {
            "complexCloud": {
                "deviceId": "dev-2",
                "deviceName": "Washer",
                "capabilities": ["washerJobState", "washerMode"],
            }
        },
    ]

    client._parse_devices_payload(raw_devices)
    assert len(client.devices) == 2
    assert client.devices["dev-1"]["name"] == "Front Door"
    assert "lock" in client.devices["dev-1"]["capabilities"]
    assert client.devices["dev-2"]["name"] == "Washer"
    assert "washerJobState" in client.devices["dev-2"]["capabilities"]


def test_parse_status_and_flat_state():
    client = SmartThingsDashboardClient()

    raw_status = [
        {
            "deviceId": "dev-washer",
            "componentId": "main",
            "capabilityId": "washerJobState",
            "attributeName": "washerJobState",
            "value": "wash",
            "unit": None,
        },
        {
            "deviceId": "dev-washer",
            "componentId": "main",
            "capabilityId": "temperatureMeasurement",
            "attributeName": "temperature",
            "value": 72,
            "unit": "F",
        },
        {
            "deviceId": "dev-fridge",
            "componentId": "cooler",
            "capabilityId": "temperatureMeasurement",
            "attributeName": "temperature",
            "value": 37,
            "unit": "F",
        },
        {
            "deviceId": "dev-fridge",
            "componentId": "freezer",
            "capabilityId": "temperatureMeasurement",
            "attributeName": "temperature",
            "value": 0,
            "unit": "F",
        },
    ]

    client._parse_status_payload(raw_status)
    assert "dev-washer" in client.device_status
    assert client.device_status["dev-washer"]["washerJobState"]["value"] == "wash"

    flat_washer = client.get_device_flat_state("dev-washer")
    assert flat_washer["washerJobState"] == "wash"
    assert flat_washer["temperature"] == 72

    flat_fridge = client.get_device_flat_state("dev-fridge")
    assert flat_fridge["cooler_temperature"] == 37
    assert flat_fridge["freezer_temperature"] == 0


def test_handle_server_event_and_listeners():
    listener_calls = []

    def on_event(dev_id, state):
        listener_calls.append((dev_id, state))

    client = SmartThingsDashboardClient()
    client.add_listener(on_event)

    event_payload = {
        "data": {
            "deviceId": "dev-lock",
            "capability": "lock",
            "attribute": "lock",
            "value": "locked",
            "componentId": "main",
        }
    }

    client._handle_server_event("DEVICE_EVENT", event_payload)

    assert len(listener_calls) == 1
    assert listener_calls[0][0] == "dev-lock"
    assert listener_calls[0][1]["lock"] == "locked"
    assert client.get_device_flat_state("dev-lock")["lock"] == "locked"


def test_handle_server_event_nested_device_event():
    listener_calls = []

    def on_event(dev_id, state):
        listener_calls.append((dev_id, state))

    client = SmartThingsDashboardClient()
    client.add_listener(on_event)

    real_event_payload = {
        "data": {
            "eventTime": 1794545214054,
            "eventType": "DEVICE_EVENT",
            "deviceEvent": {
                "deviceId": "460a0a22-071b-4008-a158-89a2a49ed718",
                "componentId": "main",
                "capability": "carbonDioxideMeasurement",
                "attribute": "carbonDioxide",
                "value": 734,
                "unit": "ppm",
            },
        },
        "subscriptionId": "sub-123",
    }

    client._handle_server_event("api/subscription DEVICE_EVENT", real_event_payload)

    assert len(listener_calls) == 1
    assert listener_calls[0][0] == "460a0a22-071b-4008-a158-89a2a49ed718"
    assert listener_calls[0][1]["carbonDioxide"] == 734
    assert (
        client.get_device_flat_state("460a0a22-071b-4008-a158-89a2a49ed718")["carbonDioxide"] == 734
    )


@pytest.mark.asyncio
async def test_async_send_command():
    client = SmartThingsDashboardClient()
    client._call_service = AsyncMock(return_value={"status": "ACCEPTED"})

    res = await client.async_send_command(
        device_id="dev-switch",
        capability="switch",
        command="on",
    )

    assert res == {"status": "ACCEPTED"}
    client._call_service.assert_awaited_once_with(
        "create",
        "api/command",
        {
            "deviceId": "dev-switch",
            "componentId": "main",
            "capability": "switch",
            "command": "on",
            "arguments": [],
        },
        {},
    )
    # Check optimistic update
    assert client.device_status["dev-switch"]["switch"]["value"] == "on"


def test_parse_cookies_cookie_editor_json_and_raw_header(tmp_path):
    # Cookie-Editor JSON array with expirationDate
    cookie_editor_json = json.dumps(
        [
            {"name": "cake_session", "value": "cake_123", "expirationDate": 1800000123.5},
            {"name": "sa_did", "value": "did_456"},
        ]
    )
    parsed = parse_cookies_to_storage_state(cookie_editor_json)
    assert len(parsed["cookies"]) == 2
    assert parsed["cookies"][0]["expires"] == 1800000123.5

    state_file = tmp_path / "cookie_editor.json"
    state_file.write_text(cookie_editor_json, encoding="utf-8")
    client = SmartThingsDashboardClient(storage_state_file=state_file)
    cookie_str, cake_exp = client._extract_cookies_and_expiry()
    assert "cake_session=cake_123" in cookie_str
    assert "sa_did=did_456" in cookie_str
    assert cake_exp == 1800000123.5

    # Raw Cookie header string
    header_file = tmp_path / "cookie_header.txt"
    header_file.write_text("cake_session=raw_cake; other=abc", encoding="utf-8")
    client2 = SmartThingsDashboardClient(storage_state_file=header_file)
    cookie_str2, cake_exp2 = client2._extract_cookies_and_expiry()
    assert "cake_session=raw_cake" in cookie_str2
    assert "other=abc" in cookie_str2
    assert cake_exp2 == 0.0


def test_persist_updated_cookies_from_http_response(tmp_path):
    import time
    from http.cookies import SimpleCookie
    from unittest.mock import MagicMock

    state_file = tmp_path / "storage_state.json"
    old_exp = time.time() + 86400 * 2  # 2 days left
    state_file.write_text(
        json.dumps(
            {
                "cookies": [
                    {"name": "cake_session", "value": "old_cake", "expires": old_exp},
                    {"name": "sa_did", "value": "did_1"},
                ]
            }
        ),
        encoding="utf-8",
    )

    client = SmartThingsDashboardClient(storage_state_file=state_file)
    client._extract_cookies_and_expiry()

    status_updates = []
    client.add_status_listener(lambda h: status_updates.append(h))

    jar = SimpleCookie()
    jar["cake_session"] = "fresh_cake"
    jar["cake_session"]["max-age"] = str(86400 * 30)
    jar["cake_session"]["path"] = "/"
    jar["extra_tok"] = "xyz"

    fake_resp = MagicMock()
    fake_resp.cookies = jar

    changed = client._persist_updated_cookies(fake_resp)
    assert changed is True

    # Calling again with identical values should be a no-op
    assert client._persist_updated_cookies(fake_resp) is False

    saved = json.loads(state_file.read_text(encoding="utf-8"))
    by_name = {c["name"]: c for c in saved["cookies"]}
    assert by_name["cake_session"]["value"] == "fresh_cake"
    assert by_name["cake_session"]["expires"] > old_exp + 86400 * 20
    assert by_name["extra_tok"]["value"] == "xyz"
    assert client.get_health()["days_left"] >= 29.0
    assert len(status_updates) == 1


def test_update_cookies_validates_cake_session_and_triggers_reconnect(tmp_path):
    import time

    state_file = tmp_path / "storage_state.json"
    client = SmartThingsDashboardClient(storage_state_file=state_file)
    client._last_error = "previous error"

    with pytest.raises(DashboardAuthError, match="cake_session"):
        client.update_cookies('[{"name": "other", "value": "123"}]')

    future_exp = time.time() + 86400 * 25
    payload = json.dumps(
        [{"name": "cake_session", "value": "new_cake_val", "expirationDate": future_exp}]
    )
    res = client.update_cookies(payload)

    assert res["cookies_saved"] == 1
    assert res["session_valid"] is True
    assert res["expiring_soon"] is False
    assert res["days_left"] >= 24.9
    assert client._last_error is None
    assert client._reconnect_event.is_set() is True
    assert state_file.is_file()


def test_parse_incoming_frame_auth_error_vs_generic_error():
    import asyncio

    async def _run():
        client = SmartThingsDashboardClient()
        loop = asyncio.get_running_loop()

        fut_auth = loop.create_future()
        client._pending_responses[1] = fut_auth
        auth_err = json.dumps([{"name": "NotAuthenticated", "message": "Error", "code": 401}, None])
        client._parse_incoming_frame(f"431{auth_err}")
        assert isinstance(fut_auth.exception(), DashboardAuthError)

        fut_gen = loop.create_future()
        client._pending_responses[2] = fut_gen
        client._parse_incoming_frame('432[{"name":"GeneralError","code":500},null]')
        exc = fut_gen.exception()
        assert isinstance(exc, DashboardError)
        assert not isinstance(exc, DashboardAuthError)

    asyncio.run(_run())


@pytest.mark.asyncio
async def test_periodic_poll_loop_reconnects_on_auth_error_or_three_failures(monkeypatch):
    import asyncio
    from unittest.mock import MagicMock

    async def fast_sleep(_delay):
        return None

    monkeypatch.setattr("smartthings_mqtt.dashboard.asyncio.sleep", fast_sleep)

    # 1. Immediate reconnect on DashboardAuthError
    client = SmartThingsDashboardClient()
    client._running = True
    client._connected = True
    client.location_id = "loc-1"
    client.trigger_reconnect = MagicMock()
    client._call_service = AsyncMock(
        side_effect=DashboardAuthError("{'name': 'NotAuthenticated', 'code': 401}")
    )

    await asyncio.wait_for(client._periodic_poll_loop(), timeout=1.0)
    assert client._call_service.await_count == 1
    client.trigger_reconnect.assert_called_once()

    # 2. Reconnect after 3 consecutive transient failures
    client2 = SmartThingsDashboardClient()
    client2._running = True
    client2._connected = True
    client2.location_id = "loc-1"
    client2.trigger_reconnect = MagicMock()
    client2._call_service = AsyncMock(side_effect=TimeoutError("poll timed out"))

    await asyncio.wait_for(client2._periodic_poll_loop(), timeout=1.0)
    assert client2._call_service.await_count == 3
    client2.trigger_reconnect.assert_called_once()


@pytest.mark.asyncio
async def test_async_extend_session_triggers_reconnect_on_auth_error():
    from unittest.mock import MagicMock

    client = SmartThingsDashboardClient()
    client._call_service = AsyncMock(
        side_effect=DashboardAuthError("{'name': 'NotAuthenticated', 'code': 401}")
    )
    client._async_http_refresh_cookies = AsyncMock()
    client.trigger_reconnect = MagicMock()

    await client.async_extend_session()
    client._async_http_refresh_cookies.assert_awaited_once()
    client.trigger_reconnect.assert_called_once()


def test_health_marks_auth_invalid_and_filters_cookie_domains(tmp_path):
    import time

    state_file = tmp_path / "storage_state.json"
    future_exp = time.time() + 86400 * 25
    state_file.write_text(
        json.dumps(
            {
                "cookies": [
                    {
                        "name": "cake_session",
                        "value": "cake_val",
                        "domain": "my.smartthings.com",
                        "expires": future_exp,
                    },
                    {"name": "_JTKN", "value": "jwt_val", "domain": ".smartthings.com"},
                    {"name": "_GRECAPTCHA", "value": "skip_me", "domain": "www.recaptcha.net"},
                    {"name": "sa_did", "value": "skip_samsung", "domain": ".samsung.com"},
                    {"name": "domainless", "value": "keep_me"},
                ]
            }
        ),
        encoding="utf-8",
    )

    client = SmartThingsDashboardClient(storage_state_file=state_file)
    cookie_str, _ = client._extract_cookies_and_expiry()
    assert "cake_session=cake_val" in cookie_str
    assert "_JTKN=jwt_val" in cookie_str
    assert "domainless=keep_me" in cookie_str
    assert "skip_me" not in cookie_str
    assert "skip_samsung" not in cookie_str

    client._auth_invalid = True
    health = client.get_health()
    assert health["session_valid"] is False
    assert health["expiring_soon"] is True

    res = client.update_cookies(
        json.dumps([{"name": "cake_session", "value": "new_val", "expires": future_exp}])
    )
    assert client._auth_invalid is False
    assert res["session_valid"] is True


@pytest.mark.asyncio
async def test_async_http_refresh_cookies_uses_get_only_and_detects_login_redirect(tmp_path):
    import time
    from http.cookies import SimpleCookie
    from unittest.mock import MagicMock

    state_file = tmp_path / "storage_state.json"
    state_file.write_text(
        json.dumps(
            {
                "cookies": [
                    {
                        "name": "cake_session",
                        "value": "old_cake",
                        "domain": "my.smartthings.com",
                        "expires": time.time() + 86400 * 10,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    class FakeRespCtx:
        def __init__(self, status, headers=None, cookies=None):
            self.resp = MagicMock()
            self.resp.status = status
            self.resp.headers = headers or {}
            self.resp.cookies = cookies

        async def __aenter__(self):
            return self.resp

        async def __aexit__(self, *args):
            return False

    fake_session = MagicMock()
    fake_session.closed = False
    fake_session.post = MagicMock()

    jar = SimpleCookie()
    jar["cake_session"] = "rolled_cake"
    jar["cake_session"]["max-age"] = str(86400 * 30)
    fake_session.get = MagicMock(return_value=FakeRespCtx(200, cookies=jar))

    client = SmartThingsDashboardClient(storage_state_file=state_file)
    client._session = fake_session
    client.trigger_reconnect = MagicMock()

    await client._async_http_refresh_cookies()
    fake_session.post.assert_not_called()
    fake_session.get.assert_called_once()
    saved = json.loads(state_file.read_text(encoding="utf-8"))
    assert saved["cookies"][0]["value"] == "rolled_cake"
    client.trigger_reconnect.assert_not_called()

    # Login redirect should trigger immediate reconnect
    fake_session.get = MagicMock(
        return_value=FakeRespCtx(302, headers={"Location": "https://account.samsung.com/login"})
    )
    await client._async_http_refresh_cookies()
    client.trigger_reconnect.assert_called_once()


@pytest.mark.asyncio
async def test_run_loop_silent_refresh_success_and_cooldown(monkeypatch, tmp_path):
    import asyncio
    import time

    state_file = tmp_path / "storage_state.json"
    future_exp = time.time() + 86400 * 20
    state_file.write_text(
        json.dumps([{"name": "cake_session", "value": "old_cake", "expirationDate": future_exp}]),
        encoding="utf-8",
    )

    refreshed_payload = json.dumps(
        [{"name": "cake_session", "value": "refreshed_cake", "expirationDate": future_exp}]
    )
    attempts = []

    async def fake_silent_refresh():
        attempts.append(len(attempts) + 1)
        if len(attempts) == 1:
            return refreshed_payload
        client._running = False
        return None

    client = SmartThingsDashboardClient(
        storage_state_file=state_file,
        silent_refresh_callback=fake_silent_refresh,
    )
    client._running = True

    fetch_calls = []

    async def fake_fetch_csrf(cookie_str):
        fetch_calls.append(cookie_str)
        if len(fetch_calls) >= 2:
            # Fail again on the refreshed cookie to trigger a second auth error
            if len(fetch_calls) >= 3:
                client._running = False
        raise DashboardAuthError("session expired")

    client._fetch_csrf_token = AsyncMock(side_effect=fake_fetch_csrf)

    wait_calls = []

    async def fake_wait(secs):
        wait_calls.append(secs)
        # Advance cooldown check on 2nd failure via clock test below, stop after cooldown test
        if len(wait_calls) >= 1:
            client._running = False

    client._wait_or_reconnect = AsyncMock(side_effect=fake_wait)

    try:
        await asyncio.wait_for(client._run_loop(), timeout=2.0)
    finally:
        await client.stop()

    # First DashboardAuthError triggers silent refresh immediately and retries without waiting 60s
    assert len(attempts) == 1
    assert any("refreshed_cake" in c for c in fetch_calls)
    # Second DashboardAuthError is within 30m cooldown, so silent refresh is NOT called again
    assert len(wait_calls) == 1
    assert wait_calls[0] == 60
