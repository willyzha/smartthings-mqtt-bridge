"""Unit tests for on-demand interactive browser login helper."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from smartthings_mqtt.browser_login import (
    InteractiveBrowserLogin,
    _build_launch_args,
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


@pytest.mark.asyncio
async def test_run_websocket_session_waits_for_save_and_saves_on_close(monkeypatch):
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
        fake_context.on = MagicMock()
        fake_context.new_page = AsyncMock(return_value=fake_page)
        fake_context.new_cdp_session = AsyncMock(return_value=fake_cdp)
        fake_context.cookies = AsyncMock(
            return_value=[{"name": "cake_session", "value": "fresh_cake"}]
        )
        fake_context.storage_state = AsyncMock(
            return_value={"cookies": [{"name": "cake_session", "value": "fresh_cake"}]}
        )
        fake_context.close = AsyncMock()

        fake_browser = MagicMock()
        fake_browser.new_context = AsyncMock(return_value=fake_context)
        fake_browser.close = AsyncMock()

        fake_pw = MagicMock()
        fake_pw.chromium.launch = AsyncMock(return_value=fake_browser)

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

        login = InteractiveBrowserLogin()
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
