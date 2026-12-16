"""Constants for SmartThings Web-to-MQTT Bridge."""

from pathlib import Path

DEFAULT_DATA_DIR = Path("data")
DEFAULT_STORAGE_STATE_FILE = DEFAULT_DATA_DIR / "storage_state.json"
DEFAULT_BROWSER_PROFILE_DIR = DEFAULT_DATA_DIR / "browser_profile"
DEFAULT_SERVER_PORT = 8765
DEFAULT_SERVER_HOST = "0.0.0.0"
DEFAULT_MQTT_PORT = 1883
DEFAULT_MQTT_TOPIC_PREFIX = "smartthings"
DEFAULT_MQTT_DISCOVERY_PREFIX = "homeassistant"
DEFAULT_DISCOVERY_PREFIX = "homeassistant"
