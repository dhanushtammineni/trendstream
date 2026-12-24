FROM maven:3.9.12-eclipse-temurin-17@sha256:a0603aab698040d9c94259f379ec0487da1678560748d6c7508483034033c53d AS connector
WORKDIR /build
COPY spark_streaming/pom.xml spark_streaming/resolve-connector.sh ./
RUN --mount=type=cache,id=trendstream-spark-maven,target=/root/.m2/repository,sharing=locked \
    timeout -k 10s 300s sh resolve-connector.sh

# CI materializes only the verified JARs when warming the shared builder.
FROM scratch AS connector-cache
COPY --from=connector /connector/ /

FROM python:3.11.18-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless tini && rm -rf /var/lib/apt/lists/*
COPY spark_streaming/requirements.txt /tmp/spark-requirements.txt
RUN pip install --no-cache-dir -r /tmp/spark-requirements.txt
COPY docker/runtime.txt /tmp/runtime.txt
RUN pip install --no-cache-dir --only-binary=:all: --no-deps -r /tmp/runtime.txt && pip check
COPY --from=connector-cache / /opt/spark-kafka/
WORKDIR /app
COPY telemetry.py .
COPY spark_streaming spark_streaming
COPY processor processor
COPY sql sql
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 SPARK_LOCAL_IP=127.0.0.1 SPARK_LOCAL_DIRS=/spark-data/local
ENTRYPOINT ["tini", "--"]
CMD ["python", "-m", "spark_streaming.main"]
