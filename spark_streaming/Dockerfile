FROM maven:3.9.12-eclipse-temurin-17 AS connector
WORKDIR /build
COPY spark_streaming/pom.xml .
RUN mvn -B -q dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/connector

FROM python:3.11.9-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless tini && rm -rf /var/lib/apt/lists/*
COPY spark_streaming/requirements.txt /tmp/spark-requirements.txt
RUN pip install --no-cache-dir -r /tmp/spark-requirements.txt
COPY --from=connector /connector /opt/spark-kafka
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 SPARK_LOCAL_IP=127.0.0.1 SPARK_LOCAL_DIRS=/spark-data/local
ENTRYPOINT ["tini", "--"]
CMD ["python", "-m", "spark_streaming.main"]
