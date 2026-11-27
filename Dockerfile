FROM python:3.12-slim

LABEL org.opencontainers.image.source="https://github.com/willyzha/smartthings-pat-refresher"
LABEL org.opencontainers.image.description="SmartThings Dashboard WebSocket & Home Assistant MQTT Discovery Bridge"
LABEL org.opencontainers.image.licenses="MIT"

WORKDIR /app

# Copy project definitions
COPY pyproject.toml README.md ./
COPY smartthings_mqtt/ ./smartthings_mqtt/

# Install lightweight runtime dependencies
RUN pip install --no-cache-dir .

ENV PYTHONUNBUFFERED=1

# Expose HTTP status & control server port
EXPOSE 8765

# Volume mount for authenticated session (storage_state.json)
VOLUME ["/app/data"]

CMD ["smartthings-mqtt-bridge", "serve", "--host", "0.0.0.0", "--port", "8765"]
