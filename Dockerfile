FROM python:3.12-slim

LABEL org.opencontainers.image.source="https://github.com/willyzha/smartthings-pat-refresher"
LABEL org.opencontainers.image.description="SmartThings Dashboard WebSocket & Home Assistant MQTT Discovery Bridge"
LABEL org.opencontainers.image.licenses="MIT"

WORKDIR /app

# Copy project definitions
COPY pyproject.toml README.md ./
COPY rotator/ ./rotator/

# Install lightweight runtime dependencies (no Playwright/Chromium needed for Dashboard/MQTT mode)
RUN pip install --no-cache-dir .

# Default to Dashboard/MQTT mode (no headless browser in slim image)
ENV PYTHONUNBUFFERED=1 \
    ENABLE_PAT_ROTATION=false

# Expose HTTP status/control server port
EXPOSE 8765

# Volume mount for authenticated session (storage_state.json)
VOLUME ["/app/data"]

CMD ["smartthings-pat-rotator", "serve", "--host", "0.0.0.0", "--port", "8765", "--interval", "20"]
