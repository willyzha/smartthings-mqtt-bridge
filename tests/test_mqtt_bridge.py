"""Unit tests for SmartThings MQTT Discovery Bridge."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from smartthings_mqtt.dashboard import SmartThingsDashboardClient
from smartthings_mqtt.mqtt_bridge import (
    SmartThingsMQTTBridge,
    _clean_entity_name,
    _normalize_unit,
)


@pytest.mark.asyncio
async def test_mqtt_discovery_payloads():
    dashboard = SmartThingsDashboardClient()
    dashboard.devices["dev-washer"] = {
        "deviceId": "dev-washer",
        "name": "Washer",
        "capabilities": ["washerJobState", "temperatureMeasurement"],
    }
    dashboard.devices["dev-lock"] = {
        "deviceId": "dev-lock",
        "name": "Front Door",
        "capabilities": ["lock", "battery"],
    }
    dashboard.devices["dev-switch"] = {
        "deviceId": "dev-switch",
        "name": "Living Room Plug",
        "capabilities": ["switch"],
    }

    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
        topic_prefix="smartthings",
        discovery_prefix="homeassistant",
    )

    published_messages = []

    async def mock_publish(topic, payload, retain=False, qos=0):
        published_messages.append(
            (topic, json.loads(payload) if payload.startswith("{") else payload)
        )

    bridge._safe_publish = mock_publish
    bridge._connected = True
    bridge._client = MagicMock()

    # Sync washer
    washer_state = {
        "washerJobState": "wash",
        "temperature": 105,
    }
    await bridge._sync_device("dev-washer", washer_state)

    # Check that HA discovery configs were published
    washer_configs = [p for p in published_messages if "homeassistant/sensor" in p[0]]
    assert len(washer_configs) >= 2

    # Check temperature sensor config
    temp_conf = next(c for c in washer_configs if "temperature" in c[0])[1]
    assert temp_conf["has_entity_name"] is True
    assert temp_conf["name"] == "Temperature"
    assert temp_conf["device_class"] == "temperature"
    assert temp_conf["state_topic"] == "smartthings/dev-washer/state"
    assert temp_conf["value_template"] == "{{ value_json.temperature }}"
    assert temp_conf["device"]["name"] == "Washer"

    # Check washer job state sensor config (cleaned suffix without device name)
    job_conf = next(c for c in washer_configs if "washerJobState" in c[0])[1]
    assert job_conf["has_entity_name"] is True
    assert job_conf["name"] == "Job State"

    # Sync lock
    published_messages.clear()
    lock_state = {"lock": "locked", "battery": 90}
    await bridge._sync_device("dev-lock", lock_state)

    lock_conf = next(c for c in published_messages if "homeassistant/lock" in c[0])[1]
    assert lock_conf["has_entity_name"] is True
    assert lock_conf["name"] == "Lock"
    assert lock_conf["command_topic"] == "smartthings/dev-lock/lock/set"
    assert lock_conf["payload_lock"] == "LOCK"
    assert lock_conf["payload_unlock"] == "UNLOCK"
    assert lock_conf["state_locked"] == "locked"

    # Sync switch
    published_messages.clear()
    switch_state = {"switch": "off"}
    await bridge._sync_device("dev-switch", switch_state)

    switch_conf = next(c for c in published_messages if "homeassistant/switch" in c[0])[1]
    assert switch_conf["has_entity_name"] is True
    assert switch_conf["name"] == "Switch"
    assert switch_conf["command_topic"] == "smartthings/dev-switch/switch/set"
    assert switch_conf["payload_on"] == "on"
    assert switch_conf["payload_off"] == "off"


@pytest.mark.asyncio
async def test_handle_mqtt_command_switch():
    dashboard = SmartThingsDashboardClient()
    dashboard.async_send_command = AsyncMock()
    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
    )
    bridge._safe_publish = AsyncMock()

    # Simulate incoming message: smartthings/dev-plug/switch/set -> ON
    msg = MagicMock()
    msg.topic = "smartthings/dev-plug/switch/set"
    msg.payload = b"ON"

    await bridge._handle_mqtt_message(msg)

    dashboard.async_send_command.assert_awaited_once_with("dev-plug", "switch", "on")
    bridge._safe_publish.assert_awaited()


@pytest.mark.asyncio
async def test_handle_mqtt_command_lock():
    dashboard = SmartThingsDashboardClient()
    dashboard.async_send_command = AsyncMock()
    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
    )
    bridge._safe_publish = AsyncMock()

    # Simulate incoming message: smartthings/dev-lock/lock/set -> UNLOCK
    msg = MagicMock()
    msg.topic = "smartthings/dev-lock/lock/set"
    msg.payload = b"UNLOCK"

    await bridge._handle_mqtt_message(msg)

    dashboard.async_send_command.assert_awaited_once_with("dev-lock", "lock", "unlock")
    bridge._safe_publish.assert_awaited()


def test_clean_entity_name():
    assert _clean_entity_name("Black", "Auto Reconnection") == "Auto Reconnection"
    assert (
        _clean_entity_name(
            "Alpstuga Air Quality Monitor",
            "Alpstuga Air Quality Monitor Available Version",
        )
        == "Available Version"
    )
    assert _clean_entity_name("Washer", "Washer Job State") == "Job State"
    assert _clean_entity_name("Washer", "Temperature") == "Temperature"
    assert _clean_entity_name("Switch", "Switch") == "Switch"


def test_normalize_unit():
    assert _normalize_unit("C") == "°C"
    assert _normalize_unit("c") == "°C"
    assert _normalize_unit("F") == "°F"
    assert _normalize_unit("f") == "°F"
    assert _normalize_unit("ppm") == "ppm"
    assert _normalize_unit("%") == "%"
    assert _normalize_unit("μg/m^3") == "µg/m³"
    assert _normalize_unit(None) is None


@pytest.mark.asyncio
async def test_mqtt_discovery_air_quality_dynamic_units():
    dashboard = SmartThingsDashboardClient()
    dashboard.devices["dev-air"] = {
        "deviceId": "dev-air",
        "name": "ALPSTUGA air quality monitor",
        "capabilities": ["temperatureMeasurement", "carbonDioxideMeasurement"],
    }
    dashboard.device_status["dev-air"] = {
        "temperature": {"value": 21.2, "unit": "C"},
        "carbonDioxide": {"value": 950, "unit": "ppm"},
    }

    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
    )

    published = []

    async def mock_publish(topic, payload, retain=False, qos=0):
        published.append((topic, json.loads(payload) if payload.startswith("{") else payload))

    bridge._safe_publish = mock_publish
    bridge._connected = True
    bridge._client = MagicMock()

    flat_state = {"temperature": 21.2, "carbonDioxide": 950}
    await bridge._sync_device("dev-air", flat_state)

    # Verify temperature uses dynamic °C
    temp_conf = next(c for c in published if "temperature" in c[0])[1]
    assert temp_conf["unit_of_measurement"] == "°C"
    assert temp_conf["device_class"] == "temperature"
    assert temp_conf["state_class"] == "measurement"
    assert temp_conf["has_entity_name"] is True
    assert temp_conf["name"] == "Temperature"

    # Verify carbon dioxide uses ppm and carbon_dioxide device class
    co2_conf = next(c for c in published if "carbonDioxide" in c[0])[1]
    assert co2_conf["unit_of_measurement"] == "ppm"
    assert co2_conf["device_class"] == "carbon_dioxide"
    assert co2_conf["state_class"] == "measurement"
    assert co2_conf["has_entity_name"] is True
    assert co2_conf["name"] == "Carbon Dioxide"


@pytest.mark.asyncio
async def test_ha_status_online_republishes_discovery():
    dashboard = SmartThingsDashboardClient()
    dashboard.devices["dev-1"] = {
        "deviceId": "dev-1",
        "name": "ALPSTUGA",
        "capabilities": ["temperatureMeasurement"],
    }
    dashboard.device_status["dev-1"] = {
        "temperature": {"value": 21.5, "unit": "C"},
    }

    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
        topic_prefix="smartthings",
        discovery_prefix="homeassistant",
    )

    published = []

    async def mock_publish(topic, payload, retain=False, qos=0):
        published.append((topic, payload, retain))

    bridge._safe_publish = mock_publish
    bridge._connected = True
    bridge._client = MagicMock()

    await bridge._publish_all_discoveries_and_states(force_discovery=True)
    assert "dev-1_temperature" in bridge._discovered_entities
    published.clear()

    # "offline" should NOT trigger discovery republish
    offline_msg = MagicMock()
    offline_msg.topic = "homeassistant/status"
    offline_msg.payload = b"offline"
    await bridge._handle_mqtt_message(offline_msg)
    assert published == []

    # "online" birth message MUST republish bridge status, discovery config, and state
    online_msg = MagicMock()
    online_msg.topic = "homeassistant/status"
    online_msg.payload = b"online"
    await bridge._handle_mqtt_message(online_msg)

    topics = [t for t, _, _ in published]
    assert "smartthings/status" in topics
    assert any(t.startswith("homeassistant/sensor/") and t.endswith("/config") for t in topics)
    assert "smartthings/dev-1/state" in topics


@pytest.mark.asyncio
async def test_publish_all_force_discovery_on_reconnect():
    dashboard = SmartThingsDashboardClient()
    dashboard.devices["dev-1"] = {
        "deviceId": "dev-1",
        "name": "Washer",
        "capabilities": ["washerJobState"],
    }
    dashboard.device_status["dev-1"] = {
        "washerJobState": {"value": "stop"},
    }

    bridge = SmartThingsMQTTBridge(dashboard_client=dashboard, mqtt_host="127.0.0.1")
    published = []

    async def mock_publish(topic, payload, retain=False, qos=0):
        published.append((topic, payload))

    bridge._safe_publish = mock_publish
    bridge._connected = True
    bridge._client = MagicMock()

    await bridge._publish_all_discoveries_and_states(force_discovery=True)
    assert any("config" in t for t, _ in published)
    published.clear()

    # Without force_discovery, discovery config is skipped (already discovered)
    await bridge._publish_all_discoveries_and_states(force_discovery=False)
    assert not any("config" in t for t, _ in published)
    assert any(t == "smartthings/dev-1/state" for t, _ in published)
    published.clear()

    # With force_discovery=True, discovery config + state are both re-published
    await bridge._publish_all_discoveries_and_states(force_discovery=True)
    assert any("config" in t for t, _ in published)
    assert any(t == "smartthings/dev-1/state" for t, _ in published)


@pytest.mark.asyncio
async def test_run_loop_subscribes_ha_status_and_republishes_on_reconnect():
    dashboard = SmartThingsDashboardClient()
    dashboard.devices["dev-1"] = {
        "deviceId": "dev-1",
        "name": "ALPSTUGA",
        "capabilities": ["temperatureMeasurement"],
    }
    dashboard.device_status["dev-1"] = {
        "temperature": {"value": 20.0, "unit": "C"},
    }

    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
        topic_prefix="smartthings",
        discovery_prefix="homeassistant",
    )
    bridge._running = True

    subscriptions = []
    published = []
    client_kwargs_list = []
    connect_attempts = 0

    class FakeMessages:
        def __init__(self, attempt: int) -> None:
            self.attempt = attempt

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self.attempt == 1:
                raise RuntimeError("simulated MQTT disconnect")
            bridge._running = False
            raise StopAsyncIteration

    class FakeClient:
        def __init__(self, attempt: int) -> None:
            self.attempt = attempt

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def subscribe(self, topic: str) -> None:
            subscriptions.append(topic)

        async def publish(self, topic: str, payload: str, retain: bool = False, qos: int = 0):
            published.append((topic, payload, retain))

        @property
        def messages(self):
            return FakeMessages(self.attempt)

    def client_factory(*args, **kwargs):
        nonlocal connect_attempts
        connect_attempts += 1
        client_kwargs_list.append(kwargs)
        return FakeClient(connect_attempts)

    with (
        patch("smartthings_mqtt.mqtt_bridge.aiomqtt.Client", side_effect=client_factory),
        patch("smartthings_mqtt.mqtt_bridge.asyncio.sleep", new=AsyncMock()),
    ):
        await asyncio.wait_for(bridge._run_loop(), timeout=5.0)

    assert connect_attempts == 2
    assert [kw["identifier"] for kw in client_kwargs_list] == [
        "smartthings-mqtt-bridge",
        "smartthings-mqtt-bridge",
    ]
    assert subscriptions.count("smartthings/+/+/set") == 2
    assert subscriptions.count("homeassistant/status") == 2
    assert subscriptions.count("smartthings/status") == 2
    assert published.count(("smartthings/status", "online", True)) == 2
    discovery_publishes = [
        t
        for t, _, _ in published
        if t.startswith("homeassistant/sensor/")
        and t.endswith("/config")
        and "smartthings_bridge_" not in t
    ]
    assert len(discovery_publishes) == 2

    bridge_sensor_publishes = [
        t for t, _, _ in published if "smartthings_bridge_session_days_left" in t
    ]
    assert len(bridge_sensor_publishes) == 2


@pytest.mark.asyncio
async def test_bridge_session_health_sensors():
    import time

    dashboard = SmartThingsDashboardClient()
    dashboard._cake_expires = time.time() + 86400 * 12  # 12 days left
    dashboard._connected = True
    dashboard._ws = MagicMock()
    dashboard._ws.closed = False
    dashboard.devices = {"dev-1": {"deviceId": "dev-1", "name": "Washer"}}

    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
        topic_prefix="smartthings",
        discovery_prefix="homeassistant",
    )

    published = []

    async def mock_publish(topic, payload, retain=False, qos=0):
        published.append((topic, json.loads(payload) if payload.startswith("{") else payload))

    bridge._safe_publish = mock_publish
    bridge._connected = True
    bridge._client = MagicMock()

    await bridge._publish_bridge_health(publish_discovery=True)

    topics = dict(published)
    days_cfg = topics["homeassistant/sensor/smartthings_bridge_session_days_left/config"]
    assert days_cfg["has_entity_name"] is True
    assert days_cfg["entity_category"] == "diagnostic"
    assert days_cfg["unit_of_measurement"] == "d"
    assert days_cfg["device"]["name"] == "SmartThings Bridge"

    exp_cfg = topics["homeassistant/binary_sensor/smartthings_bridge_session_expiring_soon/config"]
    assert exp_cfg["device_class"] == "problem"

    conn_cfg = topics["homeassistant/binary_sensor/smartthings_bridge_dashboard_connected/config"]
    assert conn_cfg["device_class"] == "connectivity"

    state = topics["smartthings/bridge/state"]
    assert state["session_days_left"] >= 11.9
    assert state["session_expiring_soon"] is False
    assert state["dashboard_connected"] is True
    assert state["devices_count"] == 1

    # Simulate expiring soon (2 days left)
    published.clear()
    dashboard._cake_expires = time.time() + 86400 * 2
    await bridge._publish_bridge_health(publish_discovery=False)
    state2 = dict(published)["smartthings/bridge/state"]
    assert state2["session_expiring_soon"] is True


@pytest.mark.asyncio
async def test_own_status_offline_republishes_online():
    dashboard = SmartThingsDashboardClient()
    bridge = SmartThingsMQTTBridge(
        dashboard_client=dashboard,
        mqtt_host="127.0.0.1",
        topic_prefix="smartthings",
    )

    published = []

    async def mock_publish(topic, payload, retain=False, qos=0):
        published.append((topic, payload, retain))

    bridge._safe_publish = mock_publish
    bridge._connected = True
    bridge._client = MagicMock()

    # Normal "online" message should not trigger another publish
    online_msg = MagicMock()
    online_msg.topic = "smartthings/status"
    online_msg.payload = b"online"
    await bridge._handle_mqtt_message(online_msg)
    assert published == []

    # Stale "offline" LWT while connected should immediately self-heal back to "online"
    offline_msg = MagicMock()
    offline_msg.topic = "smartthings/status"
    offline_msg.payload = b"offline"
    await bridge._handle_mqtt_message(offline_msg)
    assert published == [("smartthings/status", "online", True)]

    # If disconnected, do not republish "online"
    published.clear()
    bridge._connected = False
    await bridge._handle_mqtt_message(offline_msg)
    assert published == []
