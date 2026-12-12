# incident_copilot package: triage steps, poller (phase 2); MCP servers, KB refresh and
# investigation are added in later phases (holmesgpt joins in phase 5).
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /src
# Dependencies first (cached layer), then the package itself.
COPY pyproject.toml README.md LICENSE /src/
RUN mkdir -p src/incident_copilot && echo '__version__ = "0"' > src/incident_copilot/__init__.py \
 && pip install . && pip uninstall -y incident-copilot
COPY src/ /src/src/
RUN pip install --no-deps . && rm -rf /src

RUN useradd --uid 10001 --create-home appuser && mkdir -p /data /tmp/out && chown -R 10001 /data /tmp/out
USER 10001
WORKDIR /home/appuser

CMD ["python", "-m", "incident_copilot.monitoring.poller", "--help"]
