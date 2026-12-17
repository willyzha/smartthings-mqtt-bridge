"""Unit tests for on-demand interactive browser login helper."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from smartthings_mqtt.browser_login import (
    InteractiveBrowserLogin,
    _build_launch_args,
    _cleanup_stale_singleton_locks,
    _handle_input_message,
    _is_logged_in,
)


def test_build_launch_args():
    headless_args = _build_launch_args(None)
    assert "--headless=new" in headless_args
    assert "--disable-gpu" in headless_args
    assert "--no-sandbox" in headless_args
    assert "--disable-dev-shm-usage" in headless_args

    xvfb_args = _build_launch_args(":99")
    assert "--headless=new" not in xvfb_args
    assert "--disable-gpu" in xvfb_args
    assert "--no-sandbox" in xvfb_args


def test_is_logged_in_detection():
    valid_cookies = [{"name": "cake_session", "value": "abc123"}]

    assert _is_logged_in("https://my.smartthings.com/location", valid_cookies) is True
    assert _is_logged_in("https://my.smartthings.com/", valid_cookies) is True
    assert _is_logged_in("https://my.smartthings.com/signin", valid_cookies) is False
    assert _is_logged_in("https://my.smartthings.com/login", valid_cookies) is False
    assert _is_logged_in("https://account.samsung.com/accounts/v1/...", valid_cookies) is False
    assert _is_logged_in("https://my.smartthings.com/location", []) is False
    assert (
        _is_logged_in(
            "https://my.smartthings.com/location", [{"name": "cake_session", "value": ""}]
        )
        is False
    )


@pytest.mark.asyncio
async def test_handle_input_messages():
    page = MagicMock()
    page.mouse.click = AsyncMock()
    page.mouse.wheel = AsyncMock()
    page.keyboard.insert_text = AsyncMock()
    page.keyboard.press = AsyncMock()
    page.go_back = AsyncMock()
    page.reload = AsyncMock()

    assert await _handle_input_message(page, {"type": "click", "x": 120, "y": 340}) is True
    page.mouse.click.assert_awaited_once_with(120.0, 340.0)

    assert await _handle_input_message(page, {"type": "text", "text": "hello@example.com"}) is True
    page.keyboard.insert_text.assert_awaited_once_with("hello@example.com")

    assert await _handle_input_message(page, {"type": "key", "key": "Enter"}) is True
    page.keyboard.press.assert_awaited_once_with("Enter")

    # Disallowed key should be ignored safely
    assert await _handle_input_message(page, {"type": "key", "key": "F12"}) is True
    assert page.keyboard.press.await_count == 1

    assert await _handle_input_message(page, {"type": "scroll", "dy": 300}) is True
    page.mouse.wheel.assert_awaited_once_with(0, 300.0)

    assert await _handle_input_message(page, {"type": "back"}) is True
    page.go_back.assert_awaited_once()

    assert await _handle_input_message(page, {"type": "reload"}) is True
    page.reload.assert_awaited_once()

    assert await _handle_input_message(page, {"type": "close"}) is False


@pytest.mark.asyncio
async def test_run_websocket_session_unavailable():
    login = InteractiveBrowserLogin()
    login.is_available = MagicMock(return_value=False)

    ws = MagicMock()
    ws.closed = False
    ws.send_json = AsyncMock()

    await login.run_websocket_session(ws, lambda raw: {"cookies_saved": 1})
    ws.send_json.assert_awaited_once()
    sent = ws.send_json.call_args.args[0]
    assert sent["type"] == "error"
    assert "not installed" in sent["message"]


@pytest.mark.asyncio
async def test_run_websocket_session_aborts_on_early_close(monkeypatch):
    import asyncio
    import types

    from aiohttp import WSMsgType

    entered_pw = asyncio.Event()

    class SlowPlaywrightCtx:
        async def __aenter__(self):
            entered_pw.set()
            await asyncio.sleep(10)
            return MagicMock()

        async def __aexit__(self, *args):
            pass

    fake_async_pw = types.SimpleNamespace(async_playwright=lambda: SlowPlaywrightCtx())
    monkeypatch.setitem(__import__("sys").modules, "playwright", types.SimpleNamespace())
    monkeypatch.setitem(__import__("sys").modules, "playwright.async_api", fake_async_pw)

    class ClosingWS:
        closed = False

        def __init__(self):
            self.sent = []

        async def send_json(self, data):
            self.sent.append(data)

        def __aiter__(self):
            return self

        async def __anext__(self):
            await entered_pw.wait()
            return types.SimpleNamespace(type=WSMsgType.TEXT, data='{"type": "close"}')

    login = InteractiveBrowserLogin()
    login.is_available = MagicMock(return_value=True)
    ws = ClosingWS()

    await asyncio.wait_for(
        login.run_websocket_session(ws, lambda raw: {"cookies_saved": 1}),
        timeout=2.0,
    )
    assert ws.sent == [{"type": "status", "message": "Starting browser runtime..."}]


def test_cleanup_stale_singleton_locks_and_has_profile(tmp_path):
    profile = tmp_path / "browser_profile"
    login = InteractiveBrowserLogin(profile_dir=profile)
    assert login.has_profile() is False

    profile.mkdir()
    assert login.has_profile() is False

    (profile / "SingletonLock").write_text("1234", encoding="utf-8")
    (profile / "SingletonSocket").write_text("", encoding="utf-8")
    (profile / "SingletonCookie").write_text("", encoding="utf-8")
    (profile / "Preferences").write_text("{}", encoding="utf-8")
    assert login.has_profile() is True

    _cleanup_stale_singleton_locks(profile)
    assert not (profile / "SingletonLock").exists()
    assert not (profile / "SingletonSocket").exists()
    assert not (profile / "SingletonCookie").exists()
    assert (profile / "Preferences").exists()


@pytest.mark.asyncio
async def test_async_silent_refresh_guards(tmp_path):
    profile = tmp_path / "browser_profile"
    login = InteractiveBrowserLogin(profile_dir=profile)
    login.is_available = MagicMock(return_value=False)
    assert await login.async_silent_refresh() is None

    login.is_available = MagicMock(return_value=True)
    # No profile on disk yet
    assert await login.async_silent_refresh() is None


@pytest.mark.asyncio
async def test_async_silent_refresh_success_and_timeout(monkeypatch, tmp_path):
    import json
    import types

    profile = tmp_path / "browser_profile"
    profile.mkdir()
    (profile / "Preferences").write_text("{}", encoding="utf-8")

    # 1. Success path: stale cake_session cleared, fresh cake_session != old_cake captured
    fake_page = MagicMock()
    fake_page.url = "https://account.samsung.com/authorize"

    async def fake_goto(url, **_kwargs):
        fake_page.url = "https://my.smartthings.com/location"

    fake_page.goto = AsyncMock(side_effect=fake_goto)

    cookie_calls = 0

    async def fake_cookies(_urls=None):
        nonlocal cookie_calls
        cookie_calls += 1
        if cookie_calls == 1:
            return [{"name": "cake_session", "value": "stale_cake"}]
        if cookie_calls == 2:
            # First poll: not yet refreshed
            return []
        return [{"name": "cake_session", "value": "fresh_cake"}]

    fake_context = MagicMock()
    fake_context.pages = [fake_page]
    fake_context.cookies = AsyncMock(side_effect=fake_cookies)
    fake_context.clear_cookies = AsyncMock()
    fake_context.storage_state = AsyncMock(
        return_value={"cookies": [{"name": "cake_session", "value": "fresh_cake"}]}
    )
    fake_context.close = AsyncMock()

    fake_pw = MagicMock()
    fake_pw.chromium.launch_persistent_context = AsyncMock(return_value=fake_context)

    class FakePwCtx:
        async def __aenter__(self):
            return fake_pw

        async def __aexit__(self, *args):
            pass

    monkeypatch.setitem(__import__("sys").modules, "playwright", types.SimpleNamespace())
    monkeypatch.setitem(
        __import__("sys").modules,
        "playwright.async_api",
        types.SimpleNamespace(async_playwright=lambda: FakePwCtx()),
    )

    async def fast_sleep(_delay):
        return None

    monkeypatch.setattr("smartthings_mqtt.browser_login.asyncio.sleep", fast_sleep)

    login = InteractiveBrowserLogin(profile_dir=profile)
    login.is_available = MagicMock(return_value=True)

    result = await login.async_silent_refresh(timeout=5.0)
    assert result is not None
    parsed = json.loads(result)
    assert parsed["cookies"][0]["value"] == "fresh_cake"
    fake_context.clear_cookies.assert_awaited_once_with(name="cake_session")
    fake_context.close.assert_awaited_once()

    # 2. Timeout path: stuck on Samsung login page -> returns None cleanly
    fake_page2 = MagicMock()
    fake_page2.url = "https://account.samsung.com/accounts/v1/STWS/signIn?secret=abc"
    fake_page2.goto = AsyncMock()

    fake_context2 = MagicMock()
    fake_context2.pages = [fake_page2]
    fake_context2.cookies = AsyncMock(return_value=[])
    fake_context2.clear_cookies = AsyncMock()
    fake_context2.storage_state = AsyncMock()
    fake_context2.close = AsyncMock()

    fake_pw2 = MagicMock()
    fake_pw2.chromium.launch_persistent_context = AsyncMock(return_value=fake_context2)

    class FakePwCtx2:
        async def __aenter__(self):
            return fake_pw2

        async def __aexit__(self, *args):
            pass

    monkeypatch.setitem(
        __import__("sys").modules,
        "playwright.async_api",
        types.SimpleNamespace(async_playwright=lambda: FakePwCtx2()),
    )

    timed_out = await login.async_silent_refresh(timeout=0.01)
    assert timed_out is None
    fake_context2.storage_state.assert_not_awaited()
    fake_context2.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_run_websocket_session_waits_for_save_and_saves_on_close(monkeypatch, tmp_path):
    import asyncio
    import json
    import types

    from aiohttp import WSMsgType

    async def _run_case(trigger_msg_type: str) -> None:
        fake_page = MagicMock()
        fake_page.url = "https://my.smartthings.com/location"
        fake_page.goto = AsyncMock()
        fake_page.screenshot = AsyncMock(return_value=b"jpg")

        fake_cdp = MagicMock()
        fake_cdp.on = MagicMock()
        fake_cdp.send = AsyncMock()

        fake_context = MagicMock()
        fake_context.pages = [fake_page]
        fake_context.on = MagicMock()
        fake_context.new_cdp_session = AsyncMock(return_value=fake_cdp)
        fake_context.cookies = AsyncMock(
            return_value=[{"name": "cake_session", "value": "fresh_cake"}]
        )
        fake_context.storage_state = AsyncMock(
            return_value={"cookies": [{"name": "cake_session", "value": "fresh_cake"}]}
        )
        fake_context.close = AsyncMock()

        fake_pw = MagicMock()
        fake_pw.chromium.launch_persistent_context = AsyncMock(return_value=fake_context)

        class FakePwCtx:
            async def __aenter__(self):
                return fake_pw

            async def __aexit__(self, *args):
                pass

        monkeypatch.setitem(__import__("sys").modules, "playwright", types.SimpleNamespace())
        monkeypatch.setitem(
            __import__("sys").modules,
            "playwright.async_api",
            types.SimpleNamespace(async_playwright=lambda: FakePwCtx()),
        )

        logged_in_event = asyncio.Event()
        captured = []

        class ControlledWS:
            closed = False

            def __init__(self):
                self.sent = []
                self._step = 0

            async def send_json(self, data):
                self.sent.append(data)
                if data.get("type") == "logged_in":
                    # Assert browser stayed open and did NOT capture cookies prematurely
                    assert len(captured) == 0
                    logged_in_event.set()

            def __aiter__(self):
                return self

            async def __anext__(self):
                if self._step == 0:
                    self._step += 1
                    await logged_in_event.wait()
                    return types.SimpleNamespace(
                        type=WSMsgType.TEXT,
                        data=json.dumps({"type": trigger_msg_type}),
                    )
                raise StopAsyncIteration

        login = InteractiveBrowserLogin(profile_dir=tmp_path / f"prof_{trigger_msg_type}")
        login.is_available = MagicMock(return_value=True)
        ws = ControlledWS()

        await asyncio.wait_for(
            login.run_websocket_session(
                ws,
                lambda raw: captured.append(raw) or {"cookies_saved": 1},
            ),
            timeout=3.0,
        )

        msg_types = [m.get("type") for m in ws.sent]
        assert msg_types.count("logged_in") == 1
        assert msg_types.count("success") == 1
        assert len(captured) == 1
        assert "fresh_cake" in captured[0]

    await _run_case("save")
    await _run_case("close")
