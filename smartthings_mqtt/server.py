"""HTTP status/control server for SmartThings Web-to-MQTT Bridge."""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
from typing import Any

from aiohttp import web

from .browser_login import InteractiveBrowserLogin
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
        browser_login: InteractiveBrowserLogin | None = None,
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
        profile_dir = Path(storage_state_file).parent / "browser_profile"
        self.browser_login = browser_login or InteractiveBrowserLogin(profile_dir=profile_dir)

        # Dashboard Socket.IO client (30-day session)
        self.dashboard = dashboard_client or SmartThingsDashboardClient(
            storage_state_file=storage_state_file,
            silent_refresh_callback=self.browser_login.async_silent_refresh,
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
        self.app.router.add_get("/", self.handle_index)
        self.app.router.add_get("/ws/login", self.handle_ws_login)
        self.app.router.add_post("/session", self.handle_post_session)
        self.app.router.add_get("/health", self.handle_health)
        self.app.router.add_get("/dashboard/health", self.handle_dashboard_health)
        self.app.router.add_get("/dashboard/devices", self.handle_dashboard_devices)
        self.app.router.add_get(
            "/dashboard/devices/{device_id}/status", self.handle_dashboard_device_status
        )
        self.app.router.add_post(
            "/dashboard/devices/{device_id}/command", self.handle_dashboard_command
        )

    async def handle_index(self, request: web.Request) -> web.Response:
        """Serve built-in status and cookie refresh web UI."""
        return web.Response(text=_INDEX_HTML, content_type="text/html")

    async def handle_ws_login(self, request: web.Request) -> web.WebSocketResponse:
        """Interactive browser login WebSocket for capturing my.smartthings.com cookies."""
        ws = web.WebSocketResponse(heartbeat=20.0)
        await ws.prepare(request)

        def on_captured(raw_json: str) -> dict[str, Any]:
            res = self.dashboard.update_cookies(raw_json)
            if self.mqtt_bridge and self.mqtt_bridge.is_connected:
                asyncio.create_task(
                    self.mqtt_bridge._publish_bridge_health(publish_discovery=False)
                )
            return res

        await self.browser_login.run_websocket_session(ws, on_captured)
        if not ws.closed:
            await ws.close()
        return ws

    async def handle_post_session(self, request: web.Request) -> web.Response:
        """Accept updated my.smartthings.com cookies, persist them, and reconnect."""
        raw_cookies = ""
        content_type = request.content_type or ""
        if content_type == "application/x-www-form-urlencoded":
            post_data = await request.post()
            raw_cookies = str(post_data.get("cookies", ""))
        else:
            body_text = await request.text()
            if body_text.strip().startswith("{"):
                try:
                    parsed = await request.json()
                    if isinstance(parsed, dict) and isinstance(parsed.get("cookies"), str):
                        raw_cookies = parsed["cookies"]
                    else:
                        raw_cookies = body_text
                except Exception:
                    raw_cookies = body_text
            else:
                raw_cookies = body_text

        try:
            result = self.dashboard.update_cookies(raw_cookies)
        except Exception as err:
            return web.json_response({"error": str(err)}, status=400)

        if self.mqtt_bridge and self.mqtt_bridge.is_connected:
            await self.mqtt_bridge._publish_bridge_health(publish_discovery=False)

        return web.json_response({"status": "ok", "reconnecting": True, **result})

    def _health_payload(self) -> dict[str, object]:
        """Build shared health payload for /health and /dashboard/health."""
        data = self.dashboard.get_health()
        data["mqtt_bridge_connected"] = self.mqtt_bridge.is_connected if self.mqtt_bridge else False
        data["mqtt_enabled"] = self.mqtt_bridge is not None
        data["browser_login_available"] = self.browser_login.is_available()
        data["browser_profile_exists"] = self.browser_login.has_profile()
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


_INDEX_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>SmartThings MQTT Bridge</title>
  <style>
  :root {
    --bg: #0b1120; --card: #111827; --border: #1f2937; --text: #f3f4f6;
    --muted: #9ca3af; --ok: #10b981; --warn: #f59e0b; --err: #ef4444;
    --accent: #38bdf8;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0; font-family: system-ui, -apple-system, sans-serif;
    background: var(--bg); color: var(--text); padding: 16px;
  }
  .wrap { max-width: 720px; margin: 0 auto; }
  h1 { margin: 0 0 6px; font-size: 1.45rem; }
  p.sub { margin: 0 0 18px; color: var(--muted); font-size: 0.92rem; }
  .card {
    background: var(--card); border: 1px solid var(--border);
    border-radius: 12px; padding: 18px; margin-bottom: 16px;
  }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 10px; }
  .stat { background: #0f172a; padding: 12px; border-radius: 8px; border: 1px solid #1e293b; }
  .stat .label { font-size: 0.78rem; color: var(--muted); margin-bottom: 4px; }
  .stat .val { font-size: 1.05rem; font-weight: 600; }
  .ok { color: var(--ok); } .warn { color: var(--warn); } .err { color: var(--err); }
  .banner {
    margin-top: 12px; padding: 10px 12px; border-radius: 8px;
    background: rgba(239, 68, 68, 0.12); border: 1px solid rgba(239, 68, 68, 0.4);
    color: #fca5a5; font-size: 0.88rem; display: none; word-break: break-word;
  }
  ol { margin: 8px 0 14px 20px; padding: 0; color: var(--muted); font-size: 0.9rem; }
  li { margin-bottom: 6px; }
  a { color: var(--accent); }
  textarea, input[type="text"], input[type="password"] {
    background: #0f172a; color: var(--text);
    border: 1px solid #334155; border-radius: 8px; padding: 10px 12px;
    font-size: 16px;
  }
  textarea {
    width: 100%; min-height: 130px; font-family: ui-monospace, monospace;
    font-size: 0.85rem; resize: vertical;
  }
  .actions { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin-top: 12px; }
  button {
    background: var(--accent); color: #082f49; border: none; border-radius: 8px;
    padding: 10px 16px; font-weight: 600; font-size: 0.95rem; cursor: pointer;
    touch-action: manipulation;
  }
  button.sec { background: #1f2937; color: var(--text); }
  button.sm { padding: 7px 11px; font-size: 0.85rem; }
  button:disabled { opacity: 0.55; cursor: wait; }
  #msg, #loginStatus { font-size: 0.9rem; }
  #viewerWrap { display: none; margin-top: 14px; }
  .toolbar {
    display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 8px; align-items: center;
  }
  .screenBox {
    background: #020617; border: 1px solid #334155; border-radius: 10px;
    overflow: hidden; max-width: 460px; margin: 0 auto; outline: none;
  }
  #screen {
    display: block; width: 100%; height: auto; cursor: pointer;
    touch-action: manipulation; user-select: none; -webkit-user-select: none;
  }
  .typeBar {
    display: flex; flex-wrap: wrap; gap: 6px; margin-top: 10px;
    max-width: 460px; margin-left: auto; margin-right: auto; align-items: center;
  }
  .typeBar input { flex: 1 1 180px; min-width: 0; }
  .hideLbl {
    display: flex; align-items: center; gap: 4px; font-size: 0.82rem; color: var(--muted);
  }
  summary { cursor: pointer; font-weight: 600; color: var(--muted); }
</style>
</head>
<body>
<div class="wrap">
  <h1>SmartThings MQTT Bridge</h1>
  <p class="sub">Sign in directly from mobile/iPad or manage your my.smartthings.com session</p>

  <div class="card">
    <div class="grid">
      <div class="stat">
        <div class="label">Dashboard WebSocket</div>
        <div class="val" id="ws">Checking...</div>
      </div>
      <div class="stat">
        <div class="label">Session Cookie</div>
        <div class="val" id="sess">Checking...</div>
      </div>
      <div class="stat">
        <div class="label">MQTT Broker</div>
        <div class="val" id="mqtt">Checking...</div>
      </div>
      <div class="stat">
        <div class="label">Devices</div>
        <div class="val" id="devs">-</div>
      </div>
    </div>
    <div class="banner" id="errbox"></div>
    <div class="actions">
      <button type="button" class="sec" onclick="loadHealth()">Refresh Status</button>
    </div>
  </div>

  <div class="card">
    <strong>Interactive Samsung Sign-In (iPhone / iPad / Desktop)</strong>
    <p class="sub" style="margin:6px 0 12px;">
      Tap below to sign in to Samsung. Once the SmartThings dashboard loads, open Settings and
      enable 'Keep me signed in', then tap 'Save &amp; Connect'.
    </p>
    <div class="actions" style="margin-top:0;">
      <button type="button" id="loginBtn" onclick="startLogin()">Sign In to SmartThings</button>
      <button type="button" id="saveLoginBtn"
        style="display:none; background: var(--ok); color: #052e16;" onclick="saveLogin()">
        Save &amp; Connect
      </button>
      <button type="button" id="stopBtn" class="sec" style="display:none;" onclick="stopLogin()">
        Close Browser
      </button>
      <span id="loginStatus"></span>
    </div>

    <div id="viewerWrap">
      <div class="toolbar">
        <button type="button" class="sec sm" onclick="sendCmd({type:'back'})">&larr; Back</button>
        <button type="button" class="sec sm" onclick="sendCmd({type:'reload'})">
          &#8635; Reload
        </button>
        <button type="button" class="sec sm" onclick="sendCmd({type:'scroll',dy:-300})">
          &uarr; Up
        </button>
        <button type="button" class="sec sm" onclick="sendCmd({type:'scroll',dy:300})">
          &darr; Down
        </button>
      </div>
      <div class="screenBox" id="screenBox" tabindex="0">
        <img id="screen" alt="SmartThings Sign-In Stream" />
      </div>
      <div class="typeBar">
        <input id="typeInput" type="text" autocomplete="off" autocapitalize="none"
          autocorrect="off" placeholder="Tap a field above, then type here..." />
        <label class="hideLbl">
          <input type="checkbox" id="hideChk" onchange="toggleHide()" /> Hide
        </label>
        <button type="button" class="sm" onclick="sendTyped(false)">Send</button>
        <button type="button" class="sec sm" onclick="sendTyped(true)" title="Enter">
          &#8629;
        </button>
        <button type="button" class="sec sm" onclick="sendKey('Backspace')" title="Backspace">
          &#9003;
        </button>
        <button type="button" class="sec sm" onclick="sendKey('Tab')" title="Tab">&#8677;</button>
      </div>
    </div>
  </div>

  <details class="card">
    <summary>Manual Cookie Paste (Desktop / Advanced)</summary>
    <ol>
      <li>Open <a href="https://my.smartthings.com" target="_blank" rel="noreferrer">
        my.smartthings.com</a> in your browser and sign in (check Stay signed in).</li>
      <li>Export cookies using <strong>Cookie-Editor &rarr; Export &rarr; JSON</strong>
        (or copy the <code>Cookie:</code> header from DevTools Network tab).</li>
      <li>Paste below and click <strong>Save &amp; Reconnect</strong>.</li>
    </ol>
    <textarea id="cookies" placeholder='[{"name":"cake_session","value":"..."}]'></textarea>
    <div class="actions">
      <button type="button" id="savebtn" onclick="saveCookies()">Save &amp; Reconnect</button>
      <span id="msg"></span>
    </div>
  </details>
</div>
<script>
let loginWs = null;
let frameW = 460;
let frameH = 780;

function setLoginStatus(text, cls) {
  const el = document.getElementById('loginStatus');
  el.textContent = text;
  el.className = cls || '';
}

function sendCmd(obj) {
  if (loginWs && loginWs.readyState === WebSocket.OPEN) {
    loginWs.send(JSON.stringify(obj));
  }
}

function toggleHide() {
  const inp = document.getElementById('typeInput');
  inp.type = document.getElementById('hideChk').checked ? 'password' : 'text';
}

function sendTyped(withEnter) {
  const inp = document.getElementById('typeInput');
  const val = inp.value;
  if (val) {
    sendCmd({type: 'text', text: val});
    inp.value = '';
  }
  if (withEnter) {
    sendCmd({type: 'key', key: 'Enter'});
  }
}

function sendKey(key) {
  sendCmd({type: 'key', key});
}

function startLogin() {
  if (loginWs) return;
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  document.getElementById('loginBtn').disabled = true;
  document.getElementById('stopBtn').style.display = 'inline-block';
  document.getElementById('viewerWrap').style.display = 'block';
  setLoginStatus('Connecting...', '');

  loginWs = new WebSocket(proto + '//' + location.host + '/ws/login');
  loginWs.onmessage = (ev) => {
    const d = JSON.parse(ev.data);
    if (d.type === 'frame') {
      frameW = d.width || 460;
      frameH = d.height || 780;
      document.getElementById('screen').src = 'data:image/jpeg;base64,' + d.data;
    } else if (d.type === 'status') {
      setLoginStatus(d.message, '');
    } else if (d.type === 'logged_in') {
      setLoginStatus(d.message, 'ok');
      const sb = document.getElementById('saveLoginBtn');
      sb.style.display = 'inline-block';
      sb.disabled = false;
    } else if (d.type === 'success') {
      setLoginStatus(d.message, 'ok');
      cleanupLoginUi(false);
      setTimeout(loadHealth, 3000);
    } else if (d.type === 'error') {
      setLoginStatus(d.message, 'err');
      cleanupLoginUi(false);
    }
  };
  loginWs.onclose = () => cleanupLoginUi(true);
  loginWs.onerror = () => setLoginStatus('WebSocket connection error.', 'err');
}

function saveLogin() {
  const sb = document.getElementById('saveLoginBtn');
  sb.disabled = true;
  setLoginStatus('Saving session...', '');
  sendCmd({type: 'save'});
}

function stopLogin() {
  sendCmd({type: 'close'});
  cleanupLoginUi(true);
}

function cleanupLoginUi(clearStatus) {
  if (loginWs) {
    try { loginWs.close(); } catch (_) {}
    loginWs = null;
  }
  document.getElementById('loginBtn').disabled = false;
  const sb = document.getElementById('saveLoginBtn');
  sb.style.display = 'none';
  sb.disabled = false;
  document.getElementById('stopBtn').style.display = 'none';
  document.getElementById('viewerWrap').style.display = 'none';
  if (clearStatus) {
    const cur = document.getElementById('loginStatus');
    if (cur.className !== 'ok' && cur.className !== 'err') {
      cur.textContent = '';
    }
  }
}

document.getElementById('screen').addEventListener('click', (e) => {
  const img = e.currentTarget;
  const rect = img.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const x = Math.round(((e.clientX - rect.left) / rect.width) * frameW);
  const y = Math.round(((e.clientY - rect.top) / rect.height) * frameH);
  sendCmd({type: 'click', x, y});
});

document.getElementById('typeInput').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') {
    e.preventDefault();
    sendTyped(true);
  }
});

document.getElementById('screenBox').addEventListener('keydown', (e) => {
  const special = ['Enter', 'Backspace', 'Tab', 'Escape',
    'ArrowUp', 'ArrowDown', 'ArrowLeft', 'ArrowRight'];
  if (special.includes(e.key)) {
    e.preventDefault();
    sendKey(e.key);
  } else if (e.key.length === 1 && !e.ctrlKey && !e.metaKey) {
    e.preventDefault();
    sendCmd({type: 'text', text: e.key});
  }
});

async function loadHealth() {
  try {
    const r = await fetch('/health');
    const d = await r.json();
    const ws = document.getElementById('ws');
    ws.textContent = d.connected ? 'Connected' : 'Disconnected';
    ws.className = 'val ' + (d.connected ? 'ok' : 'err');

    const sess = document.getElementById('sess');
    if (!d.session_valid) {
      sess.textContent = 'Expired';
      sess.className = 'val err';
    } else if (d.expiring_soon) {
      sess.textContent = d.days_left + 'd left';
      sess.className = 'val warn';
    } else {
      sess.textContent = d.days_left > 0 ? (d.days_left + 'd left') : 'Active';
      sess.className = 'val ok';
    }

    const mqtt = document.getElementById('mqtt');
    if (!d.mqtt_enabled) {
      mqtt.textContent = 'Disabled';
      mqtt.className = 'val';
    } else {
      mqtt.textContent = d.mqtt_bridge_connected ? 'Connected' : 'Disconnected';
      mqtt.className = 'val ' + (d.mqtt_bridge_connected ? 'ok' : 'err');
    }

    document.getElementById('devs').textContent = d.devices_count ?? 0;
    const eb = document.getElementById('errbox');
    if (d.last_error) {
      eb.textContent = 'Last error: ' + d.last_error;
      eb.style.display = 'block';
    } else {
      eb.style.display = 'none';
    }
  } catch (e) {
    document.getElementById('ws').textContent = 'Error';
  }
}

async function saveCookies() {
  const btn = document.getElementById('savebtn');
  const msg = document.getElementById('msg');
  const raw = document.getElementById('cookies').value.trim();
  if (!raw) {
    msg.textContent = 'Please paste your cookies first.';
    msg.className = 'err';
    return;
  }
  btn.disabled = true;
  msg.textContent = 'Saving...';
  msg.className = '';
  try {
    const r = await fetch('/session', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({cookies: raw})
    });
    const d = await r.json();
    if (!r.ok) {
      msg.textContent = d.error || 'Failed to update cookies.';
      msg.className = 'err';
    } else {
      msg.textContent = 'Saved ' + d.cookies_saved + ' cookies. Reconnecting...';
      msg.className = 'ok';
      document.getElementById('cookies').value = '';
      setTimeout(loadHealth, 3000);
    }
  } catch (e) {
    msg.textContent = 'Request failed: ' + e;
    msg.className = 'err';
  } finally {
    btn.disabled = false;
  }
}

loadHealth();
</script>
</body>
</html>
"""
