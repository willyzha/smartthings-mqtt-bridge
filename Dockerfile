FROM python:3.12-slim-bookworm

LABEL org.opencontainers.image.source="https://github.com/willyzha/smartthings-mqtt-bridge"
LABEL org.opencontainers.image.description="SmartThings Dashboard WebSocket & Home Assistant MQTT Discovery Bridge"
LABEL org.opencontainers.image.licenses="MIT"

WORKDIR /app

# Install Xvfb and Chromium (on-demand browser for mobile/iPad web login)
RUN apt-get update && apt-get install -y --no-install-recommends xvfb \
    && pip install --no-cache-dir playwright==1.49.1 \
    && playwright install --with-deps chromium \
    && rm -rf /var/lib/apt/lists/*

# Copy project definitions
COPY pyproject.toml README.md ./
COPY smartthings_mqtt/ ./smartthings_mqtt/

# Install lightweight runtime dependencies
RUN pip install --no-cache-dir .

ENV PYTHONUNBUFFERED=1

# Expose HTTP status, Web UI, and control server port
EXPOSE 8765

# Volume mount for authenticated session (storage_state.json)
VOLUME ["/app/data"]

CMD ["smartthings-mqtt-bridge", "serve", "--host", "0.0.0.0", "--port", "8765"]
