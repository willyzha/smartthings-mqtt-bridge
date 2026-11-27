"""CLI interface for SmartThings Web-to-MQTT Bridge."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path

from .const import (
    DEFAULT_DISCOVERY_PREFIX,
    DEFAULT_MQTT_TOPIC_PREFIX,
    DEFAULT_SERVER_HOST,
    DEFAULT_SERVER_PORT,
    DEFAULT_STORAGE_STATE_FILE,
)
from .dashboard import parse_cookies_to_storage_state
from .server import BridgeServer


def setup_logging(verbose: bool = False) -> None:
    """Configure stdout logging."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def cmd_import_cookies(args: argparse.Namespace) -> None:
    """Import my.smartthings.com cookies into normalized storage_state.json."""
    cookie_input = args.cookies
    if not cookie_input:
        if args.file:
            cookie_input = Path(args.file).read_text(encoding="utf-8")
        else:
            print(
                "Paste your my.smartthings.com cookies (storage_state JSON, Cookie-Editor JSON, "
                "or Cookie header string) and press Enter followed by Ctrl+D:"
            )
            cookie_input = sys.stdin.read()

    try:
        state = parse_cookies_to_storage_state(cookie_input)
        target = Path(args.storage_state)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
        target.chmod(0o600)
        print(f"Saved {len(state['cookies'])} cookies to {target}")
    except Exception as err:
        print(f"\n[ERROR] Cookie import failed: {err}", file=sys.stderr)
        sys.exit(1)


def cmd_serve(args: argparse.Namespace) -> None:
    """Start SmartThings dashboard WebSocket client, MQTT discovery bridge, and HTTP server."""
    server = BridgeServer(
        storage_state_file=args.storage_state,
        host=args.host,
        port=args.port,
        mqtt_host=args.mqtt_host,
        mqtt_port=args.mqtt_port,
        mqtt_username=args.mqtt_user,
        mqtt_password=args.mqtt_password,
        mqtt_topic_prefix=args.mqtt_topic_prefix,
        mqtt_discovery_prefix=args.mqtt_discovery_prefix,
    )
    try:
        asyncio.run(server.start())
    except KeyboardInterrupt:
        print("\nServer stopped.")


def main() -> None:
    """CLI entrypoint."""
    parser = argparse.ArgumentParser(
        prog="smartthings-mqtt-bridge",
        description="SmartThings my.smartthings.com WebSocket to Home Assistant MQTT Bridge",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose debug logging")
    parser.add_argument(
        "--storage-state",
        default=str(DEFAULT_STORAGE_STATE_FILE),
        help=f"Path to session storage_state.json (default: {DEFAULT_STORAGE_STATE_FILE})",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    # import-cookies
    p_import = subparsers.add_parser(
        "import-cookies",
        help="Import my.smartthings.com session cookies into storage_state.json",
    )
    p_import.add_argument("--file", help="Path to cookie JSON or text file")
    p_import.add_argument("cookies", nargs="?", help="Cookie JSON or header string")
    p_import.set_defaults(func=cmd_import_cookies)

    # serve
    p_serve = subparsers.add_parser(
        "serve", help="Run dashboard WebSocket client, MQTT bridge, and HTTP server"
    )
    p_serve.add_argument(
        "--host", default=DEFAULT_SERVER_HOST, help=f"Host (default: {DEFAULT_SERVER_HOST})"
    )
    p_serve.add_argument(
        "--port",
        type=int,
        default=DEFAULT_SERVER_PORT,
        help=f"Port (default: {DEFAULT_SERVER_PORT})",
    )
    p_serve.add_argument(
        "--mqtt-host",
        default=None,
        help="MQTT broker host (enables Home Assistant MQTT Discovery Bridge)",
    )
    p_serve.add_argument(
        "--mqtt-port",
        type=int,
        default=None,
        help="MQTT broker port (default: 1883)",
    )
    p_serve.add_argument(
        "--mqtt-user",
        default=None,
        help="MQTT broker username",
    )
    p_serve.add_argument(
        "--mqtt-password",
        default=None,
        help="MQTT broker password",
    )
    p_serve.add_argument(
        "--mqtt-topic-prefix",
        default=DEFAULT_MQTT_TOPIC_PREFIX,
        help=f"MQTT topic prefix (default: {DEFAULT_MQTT_TOPIC_PREFIX})",
    )
    p_serve.add_argument(
        "--mqtt-discovery-prefix",
        default=DEFAULT_DISCOVERY_PREFIX,
        help=f"Home Assistant MQTT discovery prefix (default: {DEFAULT_DISCOVERY_PREFIX})",
    )
    p_serve.set_defaults(func=cmd_serve)

    args = parser.parse_args()
    setup_logging(args.verbose)
    args.func(args)


if __name__ == "__main__":
    main()
