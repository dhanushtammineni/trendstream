FROM python:3.11.18-slim-trixie@sha256:460ebf263e489b10d56154d7e3f4380623a3dbbb28c1c71d49a0a9766864801d AS runtime
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=UTC
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && if [ -d /var/cache/apt/archives/partial ]; then rmdir /var/cache/apt/archives/partial; fi
COPY docker/runtime.txt /tmp/runtime.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/runtime.txt && pip check
RUN groupadd --gid 10001 trendstream \
    && useradd --uid 10001 --gid 10001 --no-create-home trendstream
WORKDIR /app
USER trendstream

FROM runtime AS app-deps
USER root
COPY docker/app.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/requirements.txt && pip check

FROM app-deps AS app
COPY telemetry.py .
COPY ingestor ingestor
COPY processor processor
COPY dashboard dashboard
COPY semantic semantic
COPY rag rag
COPY intelligence intelligence
COPY sql sql
USER trendstream
CMD ["python", "-m", "processor.main"]

FROM app-deps AS archive
COPY docker/archive.txt /tmp/archive.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/archive.txt && pip check
COPY --from=app /app /app
COPY archive archive
USER trendstream
CMD ["python", "-m", "archive.main"]

FROM app-deps AS ml
COPY docker/ml.txt /tmp/ml.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/ml.txt \
    && pip install --no-cache-dir --only-binary=:all: --no-deps --index-url https://download.pytorch.org/whl/cpu "torch==2.13.0+cpu"
COPY docker/research.txt /tmp/research.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/research.txt && pip check
COPY research research
COPY docker/accounts.txt /tmp/accounts.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/accounts.txt && pip check
COPY accounts accounts
COPY --from=app /app /app
USER trendstream
CMD ["uvicorn", "intelligence.web:app", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "15", "--no-access-log"]

FROM runtime AS dbt
USER root
COPY docker/dbt.txt /tmp/dbt.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/dbt.txt && pip check
COPY analytics analytics
WORKDIR /app/analytics
ENV DBT_PROFILES_DIR=/app/analytics DBT_TARGET_PATH=/app/data/dbt-target \
    DBT_LOG_PATH=/app/data/dbt-logs DBT_SEND_ANONYMOUS_USAGE_STATS=false
USER trendstream
CMD ["python", "locked_build.py"]
