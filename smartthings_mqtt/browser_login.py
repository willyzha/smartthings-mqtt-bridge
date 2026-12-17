"""On-demand Playwright Chromium + CDP screencast login helper for mobile/iPad web UI."""

from __future__ import annotations

import asyncio
import base64
import importlib.util
import json
import logging
import os
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from aiohttp import WSMsgType, web

from .const import DEFAULT_BROWSER_PROFILE_DIR

_LOGGER = logging.getLogger(__name__)

LOGIN_START_URL = "https://my.smartthings.com"
SILENT_REFRESH_URL = "https://my.smartthings.com/location"
SILENT_REFRESH_TIMEOUT_SECONDS = 45.0
SINGLETON_LOCK_FILES = ("SingletonLock", "SingletonSocket", "SingletonCookie")
DEFAULT_VIEWPORT = {"width": 460, "height": 780}
SESSION_TIMEOUT_SECONDS = 420
LAUNCH_TIMEOUT_SECONDS = 120
USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"
)
ALLOWED_KEYS = {
    "Enter",
    "Backspace",
    "Tab",
    "Escape",
    "ArrowUp",
    "ArrowDown",
    "ArrowLeft",
    "ArrowRight",
    "Space",
}


def _build_launch_args(display: str | None) -> list[str]:
    """Build Chromium launch flags optimized for low-overhead container environments."""
    args = [
        "--no-sandbox",
        "--disable-dev-shm-usage",
        "--disable-gpu",
        "--disable-extensions",
        "--no-first-run",
        "--disable-background-networking",
        "--disable-sync",
        "--disable-default-apps",
        "--mute-audio",
        "--disable-blink-features=AutomationControlled",
    ]
    if display is None:
        args.insert(0, "--headless=new")
    return args


def _cleanup_stale_singleton_locks(profile_dir: Path) -> None:
    """Remove stale Chromium Singleton* lock files left behind after unclean container stops."""
    for name in SINGLETON_LOCK_FILES:
        try:
            (profile_dir / name).unlink(missing_ok=True)
        except OSError:
            pass


def _is_logged_in(url: str, cookies: list[dict[str, Any]]) -> bool:
    """Return True when active URL is my.smartthings.com and cake_session is present."""
    lowered = (url or "").lower()
    if "my.smartthings.com" not in lowered:
        return False
    if any(token in lowered for token in ("signin", "login", "account.samsung.com")):
        return False
    return any(c.get("name") == "cake_session" and bool(c.get("value")) for c in cookies)


def _start_xvfb() -> tuple[subprocess.Popen[bytes] | None, str | None]:
    """Start Xvfb only if DISPLAY is set or BROWSER_USE_XVFB=true is configured."""
    existing = os.environ.get("DISPLAY")
    if existing:
        return None, existing

    use_xvfb = os.environ.get("BROWSER_USE_XVFB", "").strip().lower() in ("1", "true", "yes")
    if not use_xvfb:
        return None, None

    xvfb_bin = shutil.which("Xvfb")
    if not xvfb_bin:
        return None, None

    try:
        Path("/tmp/.X99-lock").unlink(missing_ok=True)
    except OSError:
        pass

    proc = subprocess.Popen(
        [xvfb_bin, ":99", "-screen", "0", "1024x900x24", "-nolisten", "tcp"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return proc, ":99"


async def _handle_input_message(page: Any, payload: dict[str, Any]) -> bool:
    """Apply a remote pointer/keyboard/navigation command to the active Playwright page."""
    msg_type = str(payload.get("type", "")).lower()
    if msg_type == "click":
        x = float(payload.get("x", 0))
        y = float(payload.get("y", 0))
        await page.mouse.click(x, y)
    elif msg_type == "text":
        text = str(payload.get("text", ""))
        if text:
            await page.keyboard.insert_text(text)
    elif msg_type == "key":
        key = str(payload.get("key", ""))
        if key in ALLOWED_KEYS:
            await page.keyboard.press(key)
    elif msg_type == "scroll":
        dy = float(payload.get("dy", 250))
        await page.mouse.wheel(0, dy)
    elif msg_type == "back":
        await page.go_back(wait_until="domcontentloaded", timeout=10000)
    elif msg_type == "reload":
        await page.reload(wait_until="domcontentloaded", timeout=15000)
    elif msg_type == "close":
        return False
    return True


class InteractiveBrowserLogin:
    """Manages an on-demand interactive Chromium session and silent profile-based refresh."""

    def __init__(self, profile_dir: Path | str | None = None) -> None:
        self._lock = asyncio.Lock()
        self.profile_dir = (
            Path(profile_dir) if profile_dir is not None else DEFAULT_BROWSER_PROFILE_DIR
        )

    def is_available(self) -> bool:
        """Return True if Playwright is installed in this Python environment."""
        return importlib.util.find_spec("playwright") is not None

    def has_profile(self) -> bool:
        """Return True when a non-empty persistent Chromium profile exists on disk."""
        try:
            return self.profile_dir.is_dir() and any(self.profile_dir.iterdir())
        except OSError:
            return False

    async def run_websocket_session(
        self,
        ws: web.WebSocketResponse,
        on_cookies_captured: Callable[[str], dict[str, Any]],
    ) -> None:
        """Run interactive SmartThings login session over WebSocket until captured or closed."""

        async def send_json_safe(data: dict[str, Any]) -> None:
            if not ws.closed:
                try:
                    await ws.send_json(data)
                except Exception:
                    pass

        if not self.is_available():
            await send_json_safe(
                {
                    "type": "error",
                    "message": "Playwright browser is not installed in this environment.",
                }
            )
            return

        if self._lock.locked():
            await send_json_safe(
                {
                    "type": "error",
                    "message": "Another login session is already active.",
                }
            )
            return

        async with self._lock:
            xvfb_proc: subprocess.Popen[bytes] | None = None
            context = None
            pw_ctx: Any = None
            pw = None
            state_holder: dict[str, Any] = {"page": None, "cdp": None}
            done_event = asyncio.Event()
            logged_in_notified = False
            cookies_saved = False
            setup_task: asyncio.Task[None] | None = None
            watcher_task: asyncio.Task[None] | None = None
            reader_task: asyncio.Task[None] | None = None

            async def capture_and_save() -> bool:
                nonlocal cookies_saved
                if cookies_saved:
                    return True
                if context is None:
                    return False
                cookies = await context.cookies(["https://my.smartthings.com"])
                active = state_holder["page"]
                if active is None or not _is_logged_in(active.url, cookies):
                    return False
                storage_state = await context.storage_state()
                res = on_cookies_captured(json.dumps(storage_state))
                cookies_saved = True
                await send_json_safe(
                    {
                        "type": "success",
                        "message": "Session saved! Reconnecting bridge...",
                        **res,
                    }
                )
                done_event.set()
                return True

            async def attach_screencast(target_page: Any) -> None:
                old_cdp = state_holder.get("cdp")
                if old_cdp is not None:
                    try:
                        await old_cdp.send("Page.stopScreencast")
                    except Exception:
                        pass

                state_holder["page"] = target_page
                assert context is not None
                cdp = await context.new_cdp_session(target_page)
                state_holder["cdp"] = cdp

                async def handle_frame(params: dict[str, Any]) -> None:
                    try:
                        await cdp.send(
                            "Page.screencastFrameAck",
                            {"sessionId": params["sessionId"]},
                        )
                        await send_json_safe(
                            {
                                "type": "frame",
                                "data": params["data"],
                                "width": DEFAULT_VIEWPORT["width"],
                                "height": DEFAULT_VIEWPORT["height"],
                            }
                        )
                    except Exception:
                        pass

                cdp.on(
                    "Page.screencastFrame",
                    lambda params: asyncio.create_task(handle_frame(params)),
                )
                await cdp.send(
                    "Page.startScreencast",
                    {
                        "format": "jpeg",
                        "quality": 75,
                        "maxWidth": DEFAULT_VIEWPORT["width"],
                        "maxHeight": DEFAULT_VIEWPORT["height"],
                        "everyNthFrame": 1,
                    },
                )

            async def ws_reader() -> None:
                try:
                    async for msg in ws:
                        if done_event.is_set():
                            break
                        if msg.type == WSMsgType.TEXT:
                            try:
                                payload = json.loads(msg.data)
                            except Exception:
                                continue
                            msg_type = str(payload.get("type", "")).lower()
                            if msg_type == "save":
                                if await capture_and_save():
                                    return
                                await send_json_safe(
                                    {
                                        "type": "status",
                                        "message": (
                                            "Not signed in yet — finish Samsung sign-in first, "
                                            "then tap Save & Connect."
                                        ),
                                    }
                                )
                                continue
                            if msg_type == "close":
                                try:
                                    await capture_and_save()
                                except Exception:
                                    pass
                                done_event.set()
                                return
                            active = state_holder["page"]
                            if active is None:
                                continue
                            try:
                                keep = await _handle_input_message(active, payload)
                                if not keep:
                                    try:
                                        await capture_and_save()
                                    except Exception:
                                        pass
                                    done_event.set()
                                    return
                            except Exception as err:
                                _LOGGER.debug("Input handler ignored error: %s", err)
                        elif msg.type in (WSMsgType.CLOSED, WSMsgType.ERROR):
                            break
                finally:
                    if not cookies_saved and context is not None:
                        try:
                            await capture_and_save()
                        except Exception:
                            pass
                    done_event.set()

            async def setup_browser() -> None:
                nonlocal xvfb_proc, pw_ctx, pw, context
                from playwright.async_api import async_playwright

                await send_json_safe({"type": "status", "message": "Starting browser runtime..."})

                xvfb_proc, display = _start_xvfb()
                if xvfb_proc is not None:
                    await asyncio.sleep(0.4)

                pw_ctx = async_playwright()
                pw = await pw_ctx.__aenter__()
                if done_event.is_set():
                    return

                await send_json_safe({"type": "status", "message": "Launching Chromium..."})
                launch_env = os.environ.copy()
                if display:
                    launch_env["DISPLAY"] = display

                self.profile_dir.mkdir(parents=True, exist_ok=True)
                _cleanup_stale_singleton_locks(self.profile_dir)

                context = await pw.chromium.launch_persistent_context(
                    user_data_dir=str(self.profile_dir),
                    headless=display is None,
                    args=_build_launch_args(display),
                    ignore_default_args=["--enable-automation"],
                    env=launch_env,
                    viewport=DEFAULT_VIEWPORT,
                    user_agent=USER_AGENT,
                )
                if done_event.is_set():
                    return

                page = context.pages[0] if context.pages else await context.new_page()

                def on_new_page(new_page: Any) -> None:
                    asyncio.create_task(attach_screencast(new_page))

                context.on("page", on_new_page)
                await attach_screencast(page)

                await send_json_safe(
                    {"type": "status", "message": "Opening SmartThings sign-in page..."}
                )
                await page.goto(LOGIN_START_URL, wait_until="domcontentloaded", timeout=60000)

                try:
                    shot = await page.screenshot(type="jpeg", quality=75)
                    await send_json_safe(
                        {
                            "type": "frame",
                            "data": base64.b64encode(shot).decode("ascii"),
                            "width": DEFAULT_VIEWPORT["width"],
                            "height": DEFAULT_VIEWPORT["height"],
                        }
                    )
                except Exception as err:
                    _LOGGER.debug("Initial screenshot ignored error: %s", err)

                await send_json_safe(
                    {
                        "type": "status",
                        "message": (
                            "Sign in to Samsung below. Once the dashboard loads, open Settings "
                            "to enable 'Keep me signed in', then tap 'Save & Connect'."
                        ),
                    }
                )

            async def cookie_watcher() -> None:
                nonlocal logged_in_notified
                assert context is not None
                while not done_event.is_set():
                    try:
                        if not logged_in_notified:
                            active = state_holder["page"]
                            cookies = await context.cookies(["https://my.smartthings.com"])
                            if active is not None and _is_logged_in(active.url, cookies):
                                logged_in_notified = True
                                await send_json_safe(
                                    {
                                        "type": "logged_in",
                                        "message": (
                                            "Signed in! Open SmartThings Settings and enable "
                                            "'Keep me signed in', then tap 'Save & Connect'."
                                        ),
                                    }
                                )
                    except Exception as err:
                        _LOGGER.debug("Cookie watcher error: %s", err)
                    await asyncio.sleep(1.0)

            try:
                # Start reading WebSocket immediately so aiohttp heartbeat pings stay drained
                # during Chromium launch and client closes abort startup cleanly.
                reader_task = asyncio.create_task(ws_reader())
                setup_task = asyncio.create_task(setup_browser())

                done, pending = await asyncio.wait(
                    {setup_task, reader_task},
                    timeout=LAUNCH_TIMEOUT_SECONDS,
                    return_when=asyncio.FIRST_COMPLETED,
                )

                if setup_task in pending:
                    setup_task.cancel()
                    try:
                        await setup_task
                    except asyncio.CancelledError:
                        pass
                    if not done_event.is_set():
                        await send_json_safe(
                            {
                                "type": "error",
                                "message": "Browser startup timed out. Please try again.",
                            }
                        )
                    return

                if setup_task in done and not setup_task.cancelled():
                    setup_exc = setup_task.exception()
                    if setup_exc is not None:
                        raise setup_exc

                if not done_event.is_set() and reader_task not in done:
                    watcher_task = asyncio.create_task(cookie_watcher())
                    _watch_done, watch_pending = await asyncio.wait(
                        {watcher_task, reader_task},
                        timeout=SESSION_TIMEOUT_SECONDS,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if not done_event.is_set() and watch_pending:
                        if not await capture_and_save():
                            await send_json_safe(
                                {
                                    "type": "error",
                                    "message": (
                                        "Login session timed out (7 minutes). "
                                        "Click Sign In to retry."
                                    ),
                                }
                            )

            except Exception as err:
                _LOGGER.exception("Interactive login session error: %s", err)
                await send_json_safe({"type": "error", "message": f"Browser error: {err}"})
            finally:
                done_event.set()
                for task in (setup_task, watcher_task, reader_task):
                    if task and not task.done():
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
                        except Exception:
                            pass
                cdp = state_holder.get("cdp")
                if cdp is not None:
                    try:
                        await cdp.send("Page.stopScreencast")
                    except Exception:
                        pass
                if context is not None:
                    try:
                        await context.close()
                    except Exception:
                        pass
                if pw_ctx is not None and pw is not None:
                    try:
                        await pw_ctx.__aexit__(None, None, None)
                    except Exception:
                        pass
                if xvfb_proc is not None:
                    try:
                        xvfb_proc.terminate()
                        xvfb_proc.wait(timeout=5)
                    except Exception:
                        try:
                            xvfb_proc.kill()
                        except Exception:
                            pass

    async def async_silent_refresh(
        self, timeout: float = SILENT_REFRESH_TIMEOUT_SECONDS
    ) -> str | None:
        """Attempt headless silent SSO re-login using the saved persistent Chromium profile."""
        if not self.is_available() or not self.has_profile():
            return None
        if self._lock.locked():
            _LOGGER.debug("Skipping silent refresh: browser lock is held.")
            return None

        async with self._lock:
            pw_ctx: Any = None
            pw = None
            context = None
            try:
                from playwright.async_api import async_playwright

                _cleanup_stale_singleton_locks(self.profile_dir)
                pw_ctx = async_playwright()
                pw = await pw_ctx.__aenter__()
                context = await pw.chromium.launch_persistent_context(
                    user_data_dir=str(self.profile_dir),
                    headless=True,
                    args=_build_launch_args(None),
                    ignore_default_args=["--enable-automation"],
                    viewport=DEFAULT_VIEWPORT,
                    user_agent=USER_AGENT,
                )

                old_cookies = await context.cookies(["https://my.smartthings.com"])
                old_cake = next(
                    (
                        str(c.get("value", ""))
                        for c in old_cookies
                        if c.get("name") == "cake_session" and c.get("value")
                    ),
                    None,
                )
                try:
                    await context.clear_cookies(name="cake_session")
                except TypeError:
                    await context.clear_cookies()

                page = context.pages[0] if context.pages else await context.new_page()
                await page.goto(SILENT_REFRESH_URL, wait_until="domcontentloaded", timeout=30000)

                loop = asyncio.get_running_loop()
                deadline = loop.time() + timeout
                while True:
                    cookies = await context.cookies(["https://my.smartthings.com"])
                    new_cake = next(
                        (
                            str(c.get("value", ""))
                            for c in cookies
                            if c.get("name") == "cake_session" and c.get("value")
                        ),
                        None,
                    )
                    if _is_logged_in(page.url, cookies) and new_cake and new_cake != old_cake:
                        await asyncio.sleep(1.0)
                        storage_state = await context.storage_state()
                        _LOGGER.info(
                            "Silent headless re-authentication succeeded; "
                            "captured fresh cake_session."
                        )
                        return json.dumps(storage_state)
                    if loop.time() >= deadline:
                        break
                    await asyncio.sleep(min(1.0, max(0.05, deadline - loop.time())))

                parsed = urlsplit(page.url or "")
                redacted_url = (
                    f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
                    if parsed.netloc
                    else parsed.path
                )
                _LOGGER.warning(
                    "Silent headless re-authentication timed out at %s; manual sign-in required.",
                    redacted_url or "unknown",
                )
                return None
            except Exception as err:
                _LOGGER.warning("Silent headless re-authentication failed: %s", err)
                return None
            finally:
                if context is not None:
                    try:
                        await context.close()
                    except Exception:
                        pass
                if pw_ctx is not None and pw is not None:
                    try:
                        await pw_ctx.__aexit__(None, None, None)
                    except Exception:
                        pass
