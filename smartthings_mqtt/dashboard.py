"""SmartThings Consumer Dashboard Socket.IO Client.

Connects to wss://my.smartthings.com/socket.io/ using the 30-day persistent cake_session cookie.
Receives real-time push events, fetches device states, and sends control commands.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import aiohttp

from .const import DEFAULT_STORAGE_STATE_FILE

_LOGGER = logging.getLogger(__name__)

DASHBOARD_URL = "https://my.smartthings.com/location"
WS_BASE_URL = "wss://my.smartthings.com/socket.io/"
SESSION_EXPIRING_SOON_DAYS = 3.0
SESSION_EXTEND_INTERVAL_SECONDS = 1800.0
SILENT_REFRESH_COOLDOWN_SECONDS = 1800.0


class DashboardError(Exception):
    """Base error for dashboard client."""


class DashboardAuthError(DashboardError):
    """Authentication failed or session expired."""


def _is_auth_error(err: Any) -> bool:
    """Return True when an error payload or exception represents 401 NotAuthenticated."""
    if isinstance(err, DashboardAuthError):
        return True
    if isinstance(err, dict):
        if err.get("code") == 401:
            return True
        if str(err.get("name", "")).lower() == "notauthenticated":
            return True
        if str(err.get("className", "")).lower() == "not-authenticated":
            return True
    lowered = str(err).lower()
    return any(
        token in lowered
        for token in (
            "notauthenticated",
            "not-authenticated",
            "'code': 401",
            '"code": 401',
            "unauthorized",
        )
    )


def parse_cookies_to_storage_state(raw_input: str) -> dict[str, Any]:
    """Normalize storage_state, Cookie-Editor JSON, or Cookie header into storage_state."""
    raw = raw_input.strip()
    if not raw:
        raise DashboardAuthError("Cookie input is empty.")

    cookies: list[dict[str, Any]] = []

    if raw.startswith("{") or raw.startswith("["):
        try:
            parsed = json.loads(raw)
        except Exception as err:
            raise DashboardAuthError(f"Could not parse cookie JSON: {err}") from err

        if isinstance(parsed, dict) and isinstance(parsed.get("cookies"), list):
            raw_list = parsed["cookies"]
        elif isinstance(parsed, list):
            raw_list = parsed
        elif isinstance(parsed, dict) and "name" in parsed and "value" in parsed:
            raw_list = [parsed]
        else:
            raise DashboardAuthError("Unrecognized JSON cookie structure.")

        for c in raw_list:
            if not isinstance(c, dict):
                continue
            name = c.get("name")
            value = c.get("value")
            if not name or value is None:
                continue
            entry: dict[str, Any] = {
                "name": str(name).strip(),
                "value": str(value).strip(),
            }
            if "expires" in c and c["expires"] is not None:
                entry["expires"] = float(c["expires"])
            elif "expirationDate" in c and c["expirationDate"] is not None:
                entry["expires"] = float(c["expirationDate"])
            if "domain" in c:
                entry["domain"] = c["domain"]
            if "path" in c:
                entry["path"] = c["path"]
            cookies.append(entry)
    else:
        for item in raw.split(";"):
            if "=" in item:
                k, v = item.strip().split("=", 1)
                k_clean = k.strip()
                if k_clean:
                    cookies.append({"name": k_clean, "value": v.strip()})

    if not cookies:
        raise DashboardAuthError("No valid cookies found in input.")

    return {"cookies": cookies}


class SmartThingsDashboardClient:
    """Maintains a persistent FeathersJS Socket.IO connection to my.smartthings.com."""

    def __init__(
        self,
        storage_state_file: Path | str = DEFAULT_STORAGE_STATE_FILE,
        on_event: Callable[[str, dict[str, Any]], Any] | None = None,
        silent_refresh_callback: Callable[[], Awaitable[str | None]] | None = None,
    ) -> None:
        self.storage_state_file = Path(storage_state_file)
        self.on_event = on_event
        self._silent_refresh_callback = silent_refresh_callback
        self._listeners: list[Callable[[str, dict[str, Any]], Any]] = []
        if on_event:
            self._listeners.append(on_event)
        self._status_listeners: list[Callable[[dict[str, Any]], Any]] = []
        self._running = False
        self._connected = False
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._session: aiohttp.ClientSession | None = None
        self._task: asyncio.Task[None] | None = None
        self._reconnect_event = asyncio.Event()
        self._msg_id = 0

        # Cached data
        self.location_id: str | None = None
        self.devices: dict[str, dict[str, Any]] = {}
        self.device_status: dict[str, dict[str, Any]] = {}
        self.device_health: dict[str, str] = {}
        self._pending_responses: dict[int, asyncio.Future[Any]] = {}
        self._cake_expires: float = 0.0
        self._auth_invalid: bool = False
        self._last_extend_at: float = 0.0
        self._last_silent_refresh_attempt: float = 0.0
        self._last_error: str | None = None
        self._last_csrf_token: str | None = None
        self._last_cookie_str: str = ""

    @property
    def is_connected(self) -> bool:
        return self._connected and self._ws is not None and not self._ws.closed

    def get_health(self) -> dict[str, Any]:
        """Return status metrics for the dashboard connection."""
        now = time.time()
        days_left = max(0.0, (self._cake_expires - now) / 86400) if self._cake_expires else 0.0
        session_valid = (not self._auth_invalid) and (days_left > 0 or self._connected)
        expiring_soon = (not session_valid) or (
            self._cake_expires > 0 and days_left <= SESSION_EXPIRING_SOON_DAYS
        )
        expires_iso = (
            datetime.fromtimestamp(self._cake_expires, tz=timezone.utc).isoformat()
            if self._cake_expires > 0
            else None
        )
        return {
            "connected": self.is_connected,
            "devices_count": len(self.devices),
            "location_id": self.location_id,
            "session_valid": session_valid,
            "expiring_soon": expiring_soon,
            "cake_session_expires": self._cake_expires,
            "cake_session_expires_iso": expires_iso,
            "days_left": round(days_left, 1),
            "last_error": self._last_error,
        }

    def add_status_listener(self, listener: Callable[[dict[str, Any]], Any]) -> None:
        """Register a callback for bridge/session health updates."""
        if listener not in self._status_listeners:
            self._status_listeners.append(listener)

    def remove_status_listener(self, listener: Callable[[dict[str, Any]], Any]) -> None:
        """Unregister a health status callback."""
        if listener in self._status_listeners:
            self._status_listeners.remove(listener)

    def _notify_status_listeners(self) -> None:
        """Notify all registered listeners of bridge/session health changes."""
        health = self.get_health()
        for cb in list(self._status_listeners):
            try:
                res = cb(health)
                if asyncio.iscoroutine(res):
                    try:
                        asyncio.create_task(res)
                    except RuntimeError:
                        res.close()
            except Exception as err:
                _LOGGER.debug("Error in status listener: %s", err)

    def add_listener(self, listener: Callable[[str, dict[str, Any]], Any]) -> None:
        """Register a callback for device state changes."""
        if listener not in self._listeners:
            self._listeners.append(listener)

    def remove_listener(self, listener: Callable[[str, dict[str, Any]], Any]) -> None:
        """Unregister a callback."""
        if listener in self._listeners:
            self._listeners.remove(listener)

    def _notify_listeners(self, dev_id: str, state: dict[str, Any]) -> None:
        """Notify all registered listeners of a state change."""
        for cb in list(self._listeners):
            try:
                res = cb(dev_id, state)
                if asyncio.iscoroutine(res):
                    asyncio.create_task(res)
            except Exception as e:
                _LOGGER.debug("Error in state change listener: %s", e)

    def get_device_flat_state(self, device_id: str) -> dict[str, Any]:
        """Return a flat dictionary of attribute values for a device."""
        st = self.device_status.get(device_id, {})
        flat: dict[str, Any] = {}
        for key, data in st.items():
            if isinstance(data, dict) and "value" in data:
                flat[key] = data["value"]
            else:
                flat[key] = data
        return flat

    def _extract_cookies_and_expiry(self) -> tuple[str, float]:
        """Extract cookie header string and expiration timestamp from storage_state.json."""
        if not self.storage_state_file.is_file():
            raise DashboardAuthError(f"Session file not found: {self.storage_state_file}")

        try:
            state = parse_cookies_to_storage_state(
                self.storage_state_file.read_text(encoding="utf-8")
            )
            cookies = state.get("cookies", [])
            cake_exp = 0.0
            cookie_parts = []
            for c in cookies:
                domain = str(c.get("domain") or "").lower().lstrip(".")
                if (
                    domain
                    and domain != "smartthings.com"
                    and not domain.endswith(".smartthings.com")
                ):
                    continue
                cookie_parts.append(f"{c['name']}={c['value']}")
                if c.get("name") == "cake_session":
                    exp = c.get("expires") or c.get("expirationDate") or 0
                    if float(exp) > 0:
                        cake_exp = float(exp)

            self._cake_expires = cake_exp
            return "; ".join(cookie_parts), cake_exp
        except DashboardAuthError:
            raise
        except Exception as err:
            raise DashboardAuthError(f"Failed to read storage state: {err}") from err

    def _write_storage_state(self, state: dict[str, Any]) -> None:
        """Atomically persist storage_state JSON to disk with restricted permissions."""
        self.storage_state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.storage_state_file.with_suffix(".json.tmp")
        tmp_path.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
        tmp_path.chmod(0o600)
        os.replace(tmp_path, self.storage_state_file)

    def _persist_updated_cookies(self, resp: aiohttp.ClientResponse) -> bool:
        """Persist any Set-Cookie headers returned by my.smartthings.com."""
        resp_cookies = getattr(resp, "cookies", None)
        if not resp_cookies:
            return False

        try:
            if self.storage_state_file.is_file():
                state = parse_cookies_to_storage_state(
                    self.storage_state_file.read_text(encoding="utf-8")
                )
            else:
                state = {"cookies": []}
        except Exception:
            state = {"cookies": []}

        cookies_list: list[dict[str, Any]] = list(state.get("cookies", []))
        by_name: dict[str, dict[str, Any]] = {
            c["name"]: c for c in cookies_list if isinstance(c, dict) and c.get("name")
        }

        changed = False
        updated_names: list[str] = []

        for name, morsel in resp_cookies.items():
            val = morsel.value if hasattr(morsel, "value") else morsel.get("value")
            if not val:
                continue
            m_dict = (
                morsel
                if isinstance(morsel, dict)
                else {
                    "max-age": morsel["max-age"],
                    "expires": morsel["expires"],
                    "domain": morsel["domain"],
                    "path": morsel["path"],
                }
            )

            expires: float | None = None
            max_age_raw = m_dict.get("max-age")
            if max_age_raw not in (None, ""):
                try:
                    max_age = float(max_age_raw)
                    if max_age > 0:
                        expires = time.time() + max_age
                except (TypeError, ValueError):
                    pass
            if expires is None and m_dict.get("expires"):
                try:
                    expires = parsedate_to_datetime(str(m_dict["expires"])).timestamp()
                except (TypeError, ValueError, IndexError):
                    pass

            existing = by_name.get(name)
            if existing is not None:
                cookie_changed = False
                if existing.get("value") != val:
                    existing["value"] = val
                    cookie_changed = True
                old_exp = float(existing.get("expires") or 0)
                if expires is not None and expires > 0 and expires > old_exp + 60:
                    existing["expires"] = expires
                    cookie_changed = True
                if m_dict.get("domain") and not existing.get("domain"):
                    existing["domain"] = m_dict["domain"]
                    cookie_changed = True
                if m_dict.get("path") and not existing.get("path"):
                    existing["path"] = m_dict["path"]
                    cookie_changed = True
                if cookie_changed:
                    changed = True
                    updated_names.append(name)
            else:
                entry: dict[str, Any] = {
                    "name": name,
                    "value": val,
                    "domain": m_dict.get("domain") or "my.smartthings.com",
                    "path": m_dict.get("path") or "/",
                }
                if expires is not None and expires > 0:
                    entry["expires"] = expires
                cookies_list.append(entry)
                by_name[name] = entry
                changed = True
                updated_names.append(name)

        if not changed:
            return False

        self._write_storage_state({"cookies": cookies_list})
        cake = by_name.get("cake_session")
        if cake and (cake.get("expires") or 0) > 0:
            self._cake_expires = float(cake["expires"])
        days = self.get_health()["days_left"]
        _LOGGER.info(
            "Persisted updated SmartThings cookies (%s); session days_left=%.1f",
            ", ".join(updated_names),
            days,
        )
        self._notify_status_listeners()
        return True

    def trigger_reconnect(self) -> None:
        """Wake the dashboard connection loop and force an immediate reconnect."""
        self._reconnect_event.set()
        if self._ws and not self._ws.closed:
            try:
                asyncio.create_task(self._ws.close())
            except RuntimeError:
                pass

    def update_cookies(
        self, raw_cookies: str, *, reset_silent_cooldown: bool = True
    ) -> dict[str, Any]:
        """Validate, atomically save new cookies, and trigger immediate reconnect."""
        state = parse_cookies_to_storage_state(raw_cookies)
        cookies = state.get("cookies", [])
        if not any(c.get("name") == "cake_session" and c.get("value") for c in cookies):
            raise DashboardAuthError(
                "Missing 'cake_session' cookie. Please export cookies from "
                "https://my.smartthings.com while signed in."
            )
        self._write_storage_state(state)
        self._extract_cookies_and_expiry()
        self._auth_invalid = False
        if reset_silent_cooldown:
            self._last_silent_refresh_attempt = 0.0
        self._last_error = None
        self._notify_status_listeners()
        self.trigger_reconnect()
        return {"cookies_saved": len(cookies), **self.get_health()}

    async def _wait_or_reconnect(self, seconds: float) -> None:
        """Sleep for `seconds` unless `trigger_reconnect()` wakes us immediately."""
        try:
            await asyncio.wait_for(self._reconnect_event.wait(), timeout=seconds)
        except TimeoutError:
            pass
        finally:
            self._reconnect_event.clear()

    async def _fetch_csrf_token(self, cookie_str: str) -> str:
        """Fetch csrfToken from my.smartthings.com HTML."""
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"
            ),
            "Cookie": cookie_str,
            "Origin": "https://my.smartthings.com",
        }
        assert self._session is not None
        async with self._session.get(DASHBOARD_URL, headers=headers, allow_redirects=False) as resp:
            if resp.status in (301, 302, 307):
                loc = resp.headers.get("Location", "")
                if "login" in loc or "signin" in loc:
                    raise DashboardAuthError(
                        "my.smartthings.com session expired (redirected to login). "
                        "Paste fresh cookies in the Web UI or run './scripts/interactive_login.sh'."
                    )
            if resp.status != 200:
                raise DashboardError(f"HTTP error fetching dashboard HTML: {resp.status}")

            self._persist_updated_cookies(resp)
            text = await resp.text()
            # Extract csrfToken
            match = re.search(r'csrfToken:\s*["\']([^"\']+)["\']', text)
            if not match:
                idx = text.find('csrfToken: "')
                if idx != -1:
                    end = text.find('"', idx + 12)
                    token = text[idx + 12 : end]
                    self._last_csrf_token = token
                    self._last_cookie_str = cookie_str
                    return token
                raise DashboardError("csrfToken not found in my.smartthings.com HTML.")
            token = match.group(1)
            self._last_csrf_token = token
            self._last_cookie_str = cookie_str
            return token

    async def _send_frame(self, frame: str) -> None:
        """Send raw frame over active WebSocket."""
        if self._ws and not self._ws.closed:
            await self._ws.send_str(frame)

    async def _call_service(
        self, method: str, service: str, *args: Any, timeout: float = 15.0
    ) -> Any:
        """Send a FeathersJS service request frame and await response."""
        self._msg_id += 1
        msg_id = self._msg_id
        payload = [method, service] + list(args)
        frame = f"42{msg_id}{json.dumps(payload, separators=(',', ':'))}"

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending_responses[msg_id] = fut

        await self._send_frame(frame)
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending_responses.pop(msg_id, None)

    async def async_send_command(
        self,
        device_id: str,
        capability: str,
        command: str,
        arguments: list[Any] | None = None,
        component_id: str = "main",
    ) -> Any:
        """Send device control command over Socket.IO."""
        cmd_payload = {
            "deviceId": device_id,
            "componentId": component_id,
            "capability": capability,
            "command": command,
            "arguments": arguments or [],
        }
        _LOGGER.info(
            "Sending SmartThings command to %s: %s.%s(%s)",
            device_id,
            capability,
            command,
            arguments,
        )
        res = await self._call_service("create", "api/command", cmd_payload, {})
        # Optimistically update cached attribute
        if capability == "switch":
            self.device_status.setdefault(device_id, {})["switch"] = {"value": command}
        elif capability == "lock":
            self.device_status.setdefault(device_id, {})["lock"] = {
                "value": "locked" if command == "lock" else "unlocked"
            }
        return res

    async def _async_http_refresh_cookies(self) -> None:
        """Probe GET dashboard endpoint to capture Set-Cookie headers and detect login expiry."""
        if not self._session or self._session.closed:
            return
        try:
            cookie_str, _ = self._extract_cookies_and_expiry()
        except Exception:
            cookie_str = self._last_cookie_str
        if not cookie_str:
            return

        headers: dict[str, str] = {
            "User-Agent": (
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"
            ),
            "Cookie": cookie_str,
            "Origin": "https://my.smartthings.com",
        }

        try:
            async with self._session.get(
                DASHBOARD_URL, headers=headers, allow_redirects=False
            ) as resp:
                if resp.status == 200:
                    self._persist_updated_cookies(resp)
                elif resp.status in (301, 302, 307):
                    loc = resp.headers.get("Location", "").lower()
                    if "login" in loc or "signin" in loc:
                        _LOGGER.warning(
                            "Dashboard HTTP check redirected to login; triggering reconnect..."
                        )
                        self.trigger_reconnect()
        except Exception as err:
            _LOGGER.debug("HTTP dashboard cookie check skipped: %s", err)

    async def async_extend_session(self) -> Any:
        """Extend 30-day session via WebSocket api/auth.create and capture HTTP Set-Cookie."""
        _LOGGER.info("Calling api/auth.create to extend 30-day dashboard session...")
        res = None
        auth_failed = False
        try:
            res = await self._call_service(
                "create",
                "api/auth",
                {"extend": True, "stayLoggedIn": True, "sessionLength": 2592000},
                {},
            )
            _LOGGER.info("Extended session result: %s", res)
        except Exception as err:
            _LOGGER.warning("Could not extend session: %s", err)
            if _is_auth_error(err):
                auth_failed = True
        await self._async_http_refresh_cookies()
        if auth_failed:
            _LOGGER.warning("Dashboard session reported unauthenticated; triggering reconnect...")
            self.trigger_reconnect()
        return res

    def _parse_incoming_frame(self, payload: str) -> None:
        """Parse Socket.IO / Engine.IO frame from server."""
        if not payload:
            return

        # 1. Engine.IO ping -> reply pong 3
        if payload == "2":
            asyncio.create_task(self._send_frame("3"))
            return

        # 2. Socket.IO ACK response: 43<id>[null, <result>]
        if payload.startswith("43"):
            idx = payload.find("[")
            if idx != -1:
                try:
                    msg_id = int(payload[2:idx])
                    data = json.loads(payload[idx:])
                    # data format: [err, result]
                    err, result = data[0], data[1] if len(data) > 1 else None
                    if msg_id in self._pending_responses:
                        fut = self._pending_responses[msg_id]
                        if not fut.done():
                            if err:
                                exc_cls = (
                                    DashboardAuthError if _is_auth_error(err) else DashboardError
                                )
                                fut.set_exception(exc_cls(str(err)))
                            else:
                                fut.set_result(result)
                except Exception as exc:
                    _LOGGER.debug("Error parsing ACK frame: %s", exc)
            return

        # 3. Server event push: 42[event_name, data]
        if payload.startswith("42"):
            idx = payload.find("[")
            if idx != -1:
                try:
                    data = json.loads(payload[idx:])
                    event_name = data[0] if len(data) > 0 else ""
                    event_data = data[1] if len(data) > 1 else {}
                    self._handle_server_event(event_name, event_data)
                except Exception as exc:
                    _LOGGER.debug("Error parsing event frame: %s", exc)

    def _handle_server_event(self, event_name: str, event_data: Any) -> None:
        """Handle real-time push events from SmartThings server."""
        if "DEVICE_EVENT" in event_name or "SPIGOT_EVENT" in event_name:
            # Extract device updates
            update_data = event_data.get("data") if isinstance(event_data, dict) else event_data
            items = update_data if isinstance(update_data, list) else [update_data]
            for item in items:
                if not isinstance(item, dict):
                    continue
                inner = (
                    item.get("deviceEvent") if isinstance(item.get("deviceEvent"), dict) else item
                )
                dev_id = inner.get("deviceId") or item.get("deviceId")
                cap = inner.get("capability") or item.get("capability")
                attr = (
                    inner.get("attribute")
                    or inner.get("attributeName")
                    or item.get("attribute")
                    or item.get("attributeName")
                )
                val = inner.get("value") if "value" in inner else item.get("value")
                unit = inner.get("unit") or item.get("unit")
                comp = inner.get("componentId") or item.get("componentId") or "main"
                if dev_id and attr:
                    key = attr if comp in ("main", None, "") else f"{comp}_{attr}"
                    st = self.device_status.setdefault(dev_id, {})
                    st[key] = {
                        "value": val,
                        "unit": unit,
                        "capability": cap,
                        "componentId": comp,
                        "timestamp": time.time(),
                    }
                    _LOGGER.info("Live state update: %s -> %s = %s", dev_id, key, val)
                    self._notify_listeners(dev_id, self.get_device_flat_state(dev_id))

    def _parse_devices_payload(self, raw_data: list[dict[str, Any]]) -> None:
        """Normalize raw device objects from 435 api/device query."""
        for item in raw_data:
            dev_id = item.get("deviceId")
            name = item.get("label") or item.get("name") or item.get("deviceName")

            # Handle complexCloud / cloud / basic nested wrappers
            for wrapper_key in ("complexCloud", "cloud", "basic"):
                if not dev_id and wrapper_key in item and isinstance(item[wrapper_key], dict):
                    wrapper = item[wrapper_key]
                    dev_id = wrapper.get("deviceId")
                    name = (
                        wrapper.get("deviceName")
                        or wrapper.get("name")
                        or wrapper.get("label")
                        or name
                    )
                    caps = wrapper.get("capabilities", [])
                    break
            else:
                caps = item.get("capabilities", [])

            if dev_id and name:
                self.devices[dev_id] = {
                    "deviceId": dev_id,
                    "name": name,
                    "label": item.get("label", name),
                    "locationId": item.get("locationId", self.location_id),
                    "roomId": item.get("roomId"),
                    "capabilities": caps,
                }
        _LOGGER.info("Parsed %d SmartThings devices from dashboard.", len(self.devices))

    def _parse_status_payload(self, raw_status: list[dict[str, Any]]) -> None:
        """Normalize raw attribute list from 433 api/device/status query."""
        for item in raw_status:
            dev_id = item.get("deviceId")
            attr = item.get("attributeName")
            val = item.get("value")
            unit = item.get("unit")
            cap = item.get("capabilityId")
            comp = item.get("componentId", "main")
            if dev_id and attr:
                key = attr if comp in ("main", None, "") else f"{comp}_{attr}"
                st = self.device_status.setdefault(dev_id, {})
                st[key] = {
                    "value": val,
                    "unit": unit,
                    "capability": cap,
                    "componentId": comp,
                    "timestamp": item.get("timestamp"),
                }

    async def _periodic_poll_loop(self) -> None:
        """Periodically refresh full device statuses and extend session every 30 minutes."""
        consecutive_failures = 0
        if self._last_extend_at <= 0:
            self._last_extend_at = time.monotonic()
        while self._running and self._connected:
            await asyncio.sleep(60)
            if not self._connected or not self.location_id:
                continue
            try:
                status_res = await self._call_service(
                    "find",
                    "api/device/status",
                    {"locationId": self.location_id, "deviceIds": None},
                    timeout=15.0,
                )
                if isinstance(status_res, list):
                    consecutive_failures = 0
                    updated_devs: set[str] = set()
                    for item in status_res:
                        dev_id = item.get("deviceId")
                        attr = item.get("attributeName")
                        val = item.get("value")
                        unit = item.get("unit")
                        cap = item.get("capabilityId")
                        comp = item.get("componentId", "main")
                        if dev_id and attr:
                            key = attr if comp in ("main", None, "") else f"{comp}_{attr}"
                            st = self.device_status.setdefault(dev_id, {})
                            old_entry = st.get(key)
                            old_val = (
                                old_entry.get("value") if isinstance(old_entry, dict) else None
                            )
                            if old_val != val:
                                st[key] = {
                                    "value": val,
                                    "unit": unit,
                                    "capability": cap,
                                    "componentId": comp,
                                    "timestamp": item.get("timestamp"),
                                }
                                updated_devs.add(dev_id)
                    for dev_id in updated_devs:
                        _LOGGER.info("Polled state update for device %s", dev_id)
                        self._notify_listeners(dev_id, self.get_device_flat_state(dev_id))
            except Exception as err:
                if _is_auth_error(err):
                    _LOGGER.warning(
                        "Periodic status poll returned unauthenticated (%s); reconnecting...",
                        err,
                    )
                    self.trigger_reconnect()
                    return
                consecutive_failures += 1
                _LOGGER.warning(
                    "Error in periodic status poll (%d/3): %s",
                    consecutive_failures,
                    err,
                )
                if consecutive_failures >= 3:
                    _LOGGER.warning(
                        "Periodic status poll failed 3 consecutive times; triggering reconnect..."
                    )
                    self.trigger_reconnect()
                    return

            if time.monotonic() - self._last_extend_at >= SESSION_EXTEND_INTERVAL_SECONDS:
                self._last_extend_at = time.monotonic()
                await self.async_extend_session()

    async def _reader_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        """Continuously read and process frames from WebSocket."""
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                self._parse_incoming_frame(msg.data)
            elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                break

    async def _run_loop(self) -> None:
        """Main loop managing connection, sync, and event listening."""
        while self._running:
            self._reconnect_event.clear()
            try:
                cookie_str, _ = self._extract_cookies_and_expiry()
                if not self._session or self._session.closed:
                    self._session = aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar())

                _LOGGER.info("Connecting to my.smartthings.com dashboard...")
                csrf_token = await self._fetch_csrf_token(cookie_str)
                ws_url = (
                    f"{WS_BASE_URL}?csrfToken={csrf_token}"
                    "&x-st-client-os=unknown&x-st-client-appversion=unknown"
                    "&x-st-client-devicemodel=unknown&lang=en-US&EIO=4&transport=websocket"
                )
                headers = {
                    "User-Agent": (
                        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                        "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"
                    ),
                    "Cookie": cookie_str,
                    "Origin": "https://my.smartthings.com",
                }

                async with self._session.ws_connect(
                    ws_url, headers=headers, receive_timeout=90.0
                ) as ws:
                    self._ws = ws
                    self._connected = True
                    _LOGGER.info("Connected to SmartThings Socket.IO WebSocket!")

                    # Start reader task to process frames concurrently while initializing
                    reader_task = asyncio.create_task(self._reader_loop(ws))

                    try:
                        # 1. Handshake: Send 40
                        await self._send_frame("40")
                        await asyncio.sleep(0.2)

                        # 2. Authenticate
                        auth_res = await self._call_service("authenticate", {})
                        self._auth_invalid = False
                        self._last_extend_at = time.monotonic()
                        self._last_silent_refresh_attempt = 0.0
                        self._last_error = None
                        self._notify_status_listeners()
                        _LOGGER.info(
                            "Authenticated dashboard session for: %s",
                            auth_res.get("user", {}).get("userName", "User"),
                        )

                        # 3. Find locations
                        locations = await self._call_service("find", "api/location", {})
                        if locations and isinstance(locations, list) and len(locations) > 0:
                            self.location_id = locations[0].get("locationId")
                            _LOGGER.info(
                                "Active Location: %s (%s)",
                                locations[0].get("name"),
                                self.location_id,
                            )

                        if self.location_id:
                            # 4. Fetch Devices
                            dev_res = await self._call_service(
                                "find",
                                "api/device",
                                {"locationId": self.location_id, "locale": {"language": "en"}},
                            )
                            raw_devs = (
                                dev_res.get("data", []) if isinstance(dev_res, dict) else dev_res
                            )
                            if isinstance(raw_devs, list):
                                self._parse_devices_payload(raw_devs)

                            # 5. Fetch Full Status Dump
                            status_res = await self._call_service(
                                "find",
                                "api/device/status",
                                {"locationId": self.location_id, "deviceIds": None},
                            )
                            if isinstance(status_res, list):
                                self._parse_status_payload(status_res)
                                _LOGGER.info(
                                    "Loaded full status for %d devices.", len(self.device_status)
                                )

                            # 6. Fetch Health
                            health_res = await self._call_service(
                                "find", "api/device/health", {"locationId": self.location_id}
                            )
                            if isinstance(health_res, list):
                                for h in health_res:
                                    if "deviceId" in h:
                                        self.device_health[h["deviceId"]] = h.get("state", "ONLINE")

                            # 7. Subscribe to Live Push Events
                            await self._call_service(
                                "create",
                                "api/subscription",
                                {"locationId": self.location_id, "filters": []},
                                {},
                            )
                            _LOGGER.info("Subscribed to live device events successfully!")

                            # 8. Notify initial state & bridge health
                            self._notify_status_listeners()
                            for dev_id in self.device_status:
                                self._notify_listeners(dev_id, self.get_device_flat_state(dev_id))

                        poll_task = asyncio.create_task(self._periodic_poll_loop())
                        try:
                            # Await reader task until disconnect
                            await reader_task
                        finally:
                            if not poll_task.done():
                                poll_task.cancel()
                                try:
                                    await poll_task
                                except asyncio.CancelledError:
                                    pass
                    finally:
                        if not reader_task.done():
                            reader_task.cancel()
                            try:
                                await reader_task
                            except asyncio.CancelledError:
                                pass

            except DashboardAuthError as err:
                _LOGGER.error("Dashboard auth failed: %s", err)
                self._auth_invalid = True
                self._last_error = str(err)
                self._connected = False
                self._notify_status_listeners()

                now_mono = time.monotonic()
                can_silent_refresh = self._silent_refresh_callback is not None and (
                    self._last_silent_refresh_attempt <= 0
                    or (now_mono - self._last_silent_refresh_attempt)
                    >= SILENT_REFRESH_COOLDOWN_SECONDS
                )
                if can_silent_refresh:
                    self._last_silent_refresh_attempt = now_mono
                    _LOGGER.info("Session expired; attempting silent browser re-authentication...")
                    refreshed: str | None = None
                    try:
                        refreshed = await self._silent_refresh_callback()
                    except Exception as refresh_err:
                        _LOGGER.warning("Silent browser re-authentication error: %s", refresh_err)
                    if refreshed:
                        self.update_cookies(refreshed, reset_silent_cooldown=False)
                        continue
                    _LOGGER.warning(
                        "Silent browser re-authentication did not complete; "
                        "manual sign-in required."
                    )

                await self._wait_or_reconnect(60)
            except Exception as err:
                _LOGGER.warning("Dashboard connection dropped (%s). Reconnecting in 10s...", err)
                self._last_error = str(err)
                self._connected = False
                self._notify_status_listeners()
                await self._wait_or_reconnect(10)
            finally:
                self._connected = False
                self._notify_status_listeners()

    def start(self) -> None:
        """Start the background dashboard client task."""
        if not self._running:
            self._running = True
            self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        """Stop client and disconnect."""
        self._running = False
        if self._ws and not self._ws.closed:
            await self._ws.close()
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._session and not self._session.closed:
            await self._session.close()
        self._connected = False
