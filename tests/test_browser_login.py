"""Unit tests for on-demand interactive browser login helper."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from smartthings_mqtt.browser_login import (
    InteractiveBrowserLogin,
    _handle_input_message,
    _is_logged_in,
)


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
