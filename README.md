<p align="center">
  <img src="assets/logo.png" alt="SmartThings MQTT Bridge Logo" width="160" />
</p>

# SmartThings Web-to-MQTT Bridge

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Bridge your Samsung SmartThings devices and appliances directly into **Home Assistant** via **MQTT Auto-Discovery** using the `my.smartthings.com` web dashboard — **100% free**, with no developer fees, no expiring 24-hour Personal Access Tokens (PATs), and no custom Home Assistant integration required.

---

## How It Works

```mermaid
flowchart LR
    subgraph Host["Your Server (Unraid / Docker)"]
        Bridge["smartthings-mqtt-bridge\n(Container :8765)"]
        MQTT["Mosquitto MQTT Broker\n(:1883)"]
        HA["Home Assistant"]

        Bridge -->|"MQTT Discovery & State\n(homeassistant/... / smartthings/...)"| MQTT
        MQTT -->|"Native Auto-Discovery"| HA
        HA -->|"Control Commands\n(smartthings/<device_id>/<cap>/set)"| MQTT
        MQTT --> Bridge
    end

    subgraph Samsung["Samsung Cloud"]
        Dashboard["my.smartthings.com/socket.io\n(30-Day Rolling Web Session)"]
    end

    Bridge <-->|"Live Push Events + 60s Poll\n& Device Commands"| Dashboard
```

- **Real-time WebSocket push + 60s safety-net poll**: Connects directly to `my.smartthings.com`'s Socket.IO feed (`api/subscription DEVICE_EVENT`) for instant state updates, plus a 60-second fallback poll.
- **Native Home Assistant MQTT Discovery**: Publishes clean `has_entity_name: true` configs, dynamically resolves native device units (`°C`, `°F`, `ppm`, `%`, `µg/m³`), supports bidirectional control (`switch`, `lock`), and exposes **SmartThings Bridge** diagnostic sensors (`Session Days Left`, `Session Expiring Soon`, `Dashboard Connected`) for expiry alerts.
- **10-second Mobile/iPad Sign-In Web UI (`:8765`) + HTTP `Set-Cookie` persistence**: Built-in Web UI at `http://<server-ip>:8765/` lets you sign into Samsung directly from iPhone/iPad (streaming an on-demand Chromium session) or paste cookies manually, while persisting any updated `Set-Cookie` headers atomically to `storage_state.json`.
- **Docker image**: Built on `python:3.12-slim` + Chromium (multi-arch `amd64`/`arm64`) published to `ghcr.io/willyzha/smartthings-mqtt-bridge:latest`.

---

## Setup Guide

### 1. Capture Your `my.smartthings.com` Session

#### Option A: Sign In via the Built-in Web UI (Recommended for iPhone / iPad / Desktop)

1. Start the container (see Step 2 below).
2. Open `http://<server-ip>:8765/` in Safari, Chrome, or any browser on your phone, tablet, or computer.
3. Tap **Sign In to SmartThings**, enter your Samsung login & 2FA using the touch screen + type bar, and wait ~2 seconds — cookies are captured into `data/storage_state.json` and MQTT reconnects automatically.

#### Option B: Manual Cookie Import (Headless / CLI)

1. Open [https://my.smartthings.com](https://my.smartthings.com) in your desktop browser and sign in (completing 2FA and checking **Stay signed in** if prompted).
2. Export cookies for `my.smartthings.com` using either:
   - **Cookie-Editor extension** → **Export** → **Export as JSON**, or
   - **DevTools Network tab** (`F12`) → copy the `Cookie:` header value on a `my.smartthings.com` request.
3. Paste into the **Manual Cookie Paste** section at `http://<server-ip>:8765/` or import via CLI:
   ```bash
   docker run --rm -i -v /path/to/data:/app/data \
     ghcr.io/willyzha/smartthings-mqtt-bridge:latest \
     smartthings-mqtt-bridge import-cookies
   # Paste your JSON or Cookie header string, then press Enter and Ctrl+D
   ```

#### Option C: Desktop Chrome Capture Script

If running on a machine with a desktop display (requires `playwright` locally):
```bash
./scripts/interactive_login.sh
```
Sign in when Chrome opens; once `my.smartthings.com` loads with `cake_session`, it automatically writes `data/storage_state.json` and closes Chrome. Then copy `data/storage_state.json` to your server.

---

### 2. Run the Container

#### Option A: Unraid Docker Tab

- **Repository:** `ghcr.io/willyzha/smartthings-mqtt-bridge:latest`
- **Icon URL:** `https://raw.githubusercontent.com/willyzha/smartthings-mqtt-bridge/main/assets/logo.png`
- **Network Type:** `Bridge` (or custom network with access to your MQTT broker)
- **Port:** `8765` → `8765` (`TCP`)
- **Path:** `/app/data` → `/mnt/user/appdata/smartthings-pat-rotator/data` (`Read/Write`)
- **Environment Variables:**
  - `MQTT_HOST` = `<your-mqtt-broker-ip>`
  - `MQTT_PORT` = `1883`
  - `MQTT_USER` = *(optional)*
  - `MQTT_PASSWORD` = *(optional)*
  - `MQTT_TOPIC_PREFIX` = `smartthings`
  - `MQTT_DISCOVERY_PREFIX` = `homeassistant`

#### Option B: Docker Compose

```yaml
services:
  smartthings-mqtt-bridge:
    image: ghcr.io/willyzha/smartthings-mqtt-bridge:latest
    container_name: smartthings-mqtt-bridge
    restart: unless-stopped
    ports:
      - "8765:8765"
    volumes:
      - ./data:/app/data
    environment:
      - PYTHONUNBUFFERED=1
      - MQTT_HOST=192.168.1.10
      - MQTT_PORT=1883
      - MQTT_TOPIC_PREFIX=smartthings
      - MQTT_DISCOVERY_PREFIX=homeassistant
```

Start it:
```bash
docker compose up -d
```

Open Home Assistant → **Settings → Devices & Services → MQTT** — all discovered SmartThings devices and entities will appear automatically.

---

## HTTP Status & Control API (`:8765`)

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/` | `GET` | Built-in Web UI with mobile-friendly Samsung Sign-In and manual cookie paste |
| `/ws/login` | `WS` | Live Chromium screencast & input WebSocket for interactive Samsung login |
| `/session` | `POST` | Update `storage_state.json` with fresh cookies (`{"cookies": ...}`) and reconnect |
| `/health` | `GET` | Service, WebSocket, session, and MQTT bridge health |
| `/dashboard/health` | `GET` | Detailed WebSocket connection, device count, and cookie expiry info |
| `/dashboard/devices` | `GET` | List all discovered SmartThings devices |
| `/dashboard/devices/{device_id}/status` | `GET` | Live attributes, units, flat state, and online health for a device |
| `/dashboard/devices/{device_id}/command` | `POST` | Send a control command (`{"capability": "switch", "command": "on"}`) |

---

## Development & Testing

```bash
pip install -e ".[dev]"
ruff check smartthings_mqtt/ tests/
ruff format --check smartthings_mqtt/ tests/
pytest -v
```

---

## License

This project is licensed under the [MIT License](LICENSE).
