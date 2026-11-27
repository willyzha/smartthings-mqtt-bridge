"""HTTP status/control server for SmartThings Web-to-MQTT Bridge."""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path

from aiohttp import web

from .const import (
    DEFAULT_DISCOVERY_PREFIX,
    DEFAULT_MQTT_PORT,
    DEFAULT_MQTT_TOPIC_PREFIX,
    DEFAULT_SERVER_HOST,
    DEFAULT_SERVER_PORT,
    DEFAULT_STORAGE_STATE_FILE,
)
from .dashboard import SmartThingsDashboardClient
from .mqtt_bridge import SmartThingsMQTTBridge

_LOGGER = logging.getLogger(__name__)


class BridgeServer:
    """Lightweight HTTP status & control server paired with Dashboard WebSocket & MQTT Bridge."""

    def __init__(
        self,
        dashboard_client: SmartThingsDashboardClient | None = None,
        storage_state_file: Path | str = DEFAULT_STORAGE_STATE_FILE,
        host: str = DEFAULT_SERVER_HOST,
        port: int = DEFAULT_SERVER_PORT,
        mqtt_host: str | None = None,
        mqtt_port: int | None = None,
        mqtt_username: str | None = None,
        mqtt_password: str | None = None,
        mqtt_topic_prefix: str = DEFAULT_MQTT_TOPIC_PREFIX,
        mqtt_discovery_prefix: str = DEFAULT_DISCOVERY_PREFIX,
    ) -> None:
        """Initialize server, SmartThings dashboard client, and MQTT discovery bridge."""
        self.host = host
        self.port = port
        self.app = web.Application()

        # Dashboard Socket.IO client (30-day session)
        self.dashboard = dashboard_client or SmartThingsDashboardClient(
            storage_state_file=storage_state_file
        )

        # Home Assistant MQTT Bridge (if configured via arg or env)
        m_host = mqtt_host or os.getenv("MQTT_HOST")
        if m_host:
            m_port = mqtt_port or int(os.getenv("MQTT_PORT", str(DEFAULT_MQTT_PORT)))
            m_user = mqtt_username or os.getenv("MQTT_USER") or os.getenv("MQTT_USERNAME")
            m_pass = mqtt_password or os.getenv("MQTT_PASSWORD")
            m_topic = os.getenv("MQTT_TOPIC_PREFIX", mqtt_topic_prefix)
            m_disc = os.getenv("MQTT_DISCOVERY_PREFIX", mqtt_discovery_prefix)
            self.mqtt_bridge: SmartThingsMQTTBridge | None = SmartThingsMQTTBridge(
                dashboard_client=self.dashboard,
                mqtt_host=m_host,
                mqtt_port=m_port,
                mqtt_username=m_user,
                mqtt_password=m_pass,
                topic_prefix=m_topic,
                discovery_prefix=m_disc,
            )
            _LOGGER.info("MQTT Discovery Bridge configured for broker at %s:%s", m_host, m_port)
        else:
            self.mqtt_bridge = None
            _LOGGER.info("MQTT Bridge disabled (set MQTT_HOST to enable Home Assistant discovery).")

        self._setup_routes()

    def _setup_routes(self) -> None:
        """Register HTTP routes."""
        self.app.router.add_get("/health", self.handle_health)
        self.app.router.add_get("/dashboard/health", self.handle_dashboard_health)
        self.app.router.add_get("/dashboard/devices", self.handle_dashboard_devices)
        self.app.router.add_get(
            "/dashboard/devices/{device_id}/status", self.handle_dashboard_device_status
        )
        self.app.router.add_post(
            "/dashboard/devices/{device_id}/command", self.handle_dashboard_command
        )

    def _health_payload(self) -> dict[str, object]:
        """Build shared health payload for /health and /dashboard/health."""
        data = self.dashboard.get_health()
        data["mqtt_bridge_connected"] = self.mqtt_bridge.is_connected if self.mqtt_bridge else False
        data["mqtt_enabled"] = self.mqtt_bridge is not None
        return data

    async def handle_health(self, request: web.Request) -> web.Response:
        """Overall service health including dashboard session and MQTT status."""
        payload = {"status": "healthy", **self._health_payload()}
        return web.json_response(payload)

    async def handle_dashboard_health(self, request: web.Request) -> web.Response:
        """Dashboard WebSocket and session health."""
        return web.json_response(self._health_payload())

    async def handle_dashboard_devices(self, request: web.Request) -> web.Response:
        """List all devices discovered from my.smartthings.com dashboard."""
        return web.json_response(
            {
                "devices": list(self.dashboard.devices.values()),
                "count": len(self.dashboard.devices),
            }
        )

    async def handle_dashboard_device_status(self, request: web.Request) -> web.Response:
        """Get live status for a specific device."""
        device_id = request.match_info.get("device_id", "")
        if (
            device_id not in self.dashboard.devices
            and device_id not in self.dashboard.device_status
        ):
            return web.json_response({"error": f"Device {device_id} not found"}, status=404)
        status = self.dashboard.device_status.get(device_id, {})
        flat = self.dashboard.get_device_flat_state(device_id)
        return web.json_response(
            {
                "deviceId": device_id,
                "status": status,
                "state": flat,
                "health": self.dashboard.device_health.get(device_id, "ONLINE"),
            }
        )

    async def handle_dashboard_command(self, request: web.Request) -> web.Response:
        """Send command to device via dashboard Socket.IO."""
        device_id = request.match_info.get("device_id", "")
        try:
            body = await request.json()
        except Exception:
            return web.json_response({"error": "Invalid JSON payload"}, status=400)

        capability = body.get("capability", "switch")
        command = body.get("command", "")
        arguments = body.get("arguments", [])
        component_id = body.get("componentId", "main")

        if not command:
            return web.json_response({"error": "Missing 'command' in payload"}, status=400)

        try:
            result = await self.dashboard.async_send_command(
                device_id=device_id,
                capability=capability,
                command=command,
                arguments=arguments,
                component_id=component_id,
            )
            return web.json_response({"status": "success", "result": result})
        except Exception as err:
            _LOGGER.exception("Dashboard command error: %s", err)
            return web.json_response({"error": str(err)}, status=500)

    async def start(self) -> None:
        """Start HTTP server, dashboard Socket.IO client, and MQTT discovery bridge."""
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        _LOGGER.info("SmartThings MQTT Bridge server running at http://%s:%s", self.host, self.port)

        self.dashboard.start()
        if self.mqtt_bridge:
            self.mqtt_bridge.start()

        try:
            await asyncio.Event().wait()
        finally:
            if self.mqtt_bridge:
                await self.mqtt_bridge.stop()
            await self.dashboard.stop()
            await runner.cleanup()
