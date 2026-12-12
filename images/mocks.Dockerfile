# FastAPI mocks: results-api (phase 1), mock observability (New Relic-compatible) and
# mock ITSM (ServiceNow-compatible) (phase 2). One image, the command picks the app.
# The observability mock creates incidents through incident_copilot.clients.servicenow,
# so the package source is copied in as well (dependencies above cover what it imports).
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app:/app/src

COPY images/requirements-mocks.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

WORKDIR /app
COPY mocks/ /app/mocks/
COPY src/incident_copilot/ /app/src/incident_copilot/

RUN useradd --uid 10001 --no-create-home appuser && mkdir -p /data && chown 10001 /data
USER 10001

EXPOSE 8080
CMD ["uvicorn", "mocks.results_api.app:app", "--host", "0.0.0.0", "--port", "8080"]
