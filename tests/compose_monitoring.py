"""Prometheus and Grafana assertions for the isolated Compose smoke suite."""
import base64
import json
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from compose_jetstream import POST_COUNT


class Monitoring:
    def __init__(self, compose, eventually, request):
        self.compose = compose
        self.eventually = eventually
        self.request = request
        self.prometheus = self.address("prometheus", "9090")
        self.grafana = self.address("grafana", "3000")

    def address(self, service, port):
        return "http://" + self.compose("port", service, port, capture=True).strip()

    def query(self, expression, grafana=False):
        args = urlencode({"query": expression})
        if grafana:
            return self.grafana_request(f"/api/datasources/proxy/uid/trendstream-prometheus/api/v1/query?{args}")
        return self.request(self.prometheus, f"/api/v1/query?{args}")

    def grafana_request(self, path):
        auth = base64.b64encode(b"admin:compose-test").decode()
        with urlopen(Request(self.grafana + path, headers={"Authorization": f"Basic {auth}"}), timeout=10) as response:
            return json.load(response)

    def expect(self, expression, values=None, grafana=False):
        def matches():
            result = self.query(expression, grafana)["data"]["result"]
            observed = sorted(float(series["value"][1]) for series in result)
            return observed == values if values is not None else bool(observed)

        self.eventually(expression, matches, seconds=120)
        print(f"Verified {expression} -> {values if values is not None else 'series present'}", flush=True)

    def initial_metrics(self, engine):
        writer = "processor" if engine == "python" else "spark"
        targets = {"prometheus", "grafana", "kafka-exporter", "postgres-exporter", "redis-exporter",
                   "ingestor", "archive", "dashboard", writer}
        for job in sorted(targets):
            self.expect(f'up{{job="{job}"}}', [1])
        self.expect("pg_up", [1])
        self.expect("redis_up", [1])
        self.expect("kafka_brokers", [1])
        self.expect('trendstream_ingestor_kafka_acks_total{destination="raw"}', [POST_COUNT])
        self.expect('trendstream_ingestor_kafka_acks_total{destination="dlq"}', [1])
        self.expect('trendstream_ingestor_frames_total{outcome="malformed"}', [1])
        self.expect('trendstream_archive_records_total', [POST_COUNT])
        self.expect(f'trendstream_processor_events_total{{engine="{engine}",outcome="processed"}}', [POST_COUNT])
        self.expect(f'trendstream_processing_latency_seconds_count{{engine="{engine}"}}', [POST_COUNT])
        if engine == "spark":
            self.expect('trendstream_processor_events_total{engine="spark",outcome="consumed"}', [POST_COUNT])
            self.expect("trendstream_spark_batch_seconds_count >= 1")
            self.expect("trendstream_spark_watermark_timestamp_seconds > 0")
            self.expect("trendstream_spark_state_rows > 0")
            self.expect("trendstream:spark_source_lag_offsets:sum", [0])
        for uid in ("pipeline", "streaming", "api-database", "ai"):
            path = f"/api/dashboards/uid/{uid}"
            self.eventually(f"Grafana dashboard {uid}", lambda: self.grafana_request(path)["dashboard"]["panels"])
            for panel in self.grafana_request(path)["dashboard"]["panels"]:
                for target in panel["targets"]:
                    assert self.query(target["expr"].replace("$__rate_interval", "1m"), grafana=True)["status"] == "success"
        self.expect('trendstream_ingestor_kafka_acks_total{destination="raw"}', [POST_COUNT], grafana=True)

    def failure_checks(self, api, snapshot_received):
        self.compose("stop", "redis")
        self.expect("redis_up", [0])
        self.expect("trendstream_redis_available", [0])
        assert self.request(api, "/health/ready")["status"] == "degraded"
        assert self.request(api, "/api/snapshot?minutes=15")["total_posts"] == POST_COUNT
        self.eventually("SSE fallback with Redis stopped", lambda: snapshot_received(api))
        self.compose("start", "redis")
        self.expect("redis_up", [1])
        self.expect("trendstream_redis_available", [1])
        self.expect('trendstream_http_request_seconds_count{route="/api/snapshot"} >= 1')

        lag = 'sum(kafka_consumergroup_lag{consumergroup="trendstream-processor",topic="bluesky.posts.raw"} >= 0)'
        self.expect(lag, [0])
        self.compose("stop", "processor", "kafka")
        # Reconnect the fixture while the broker is offline. Its replay must wait for Kafka.
        self.compose("restart", "fixture")
        self.expect("trendstream_ingestor_checkpoint_recoveries_total >= 2")
        self.expect('trendstream_ingestor_kafka_acks_total{destination="raw"}', [POST_COUNT])
        self.compose("start", "kafka")
        self.expect('trendstream_ingestor_kafka_acks_total{destination="raw"}', [2 * POST_COUNT])
        self.expect(lag, [POST_COUNT])
        self.compose("start", "processor")
        self.expect(lag, [0])
        self.expect('trendstream_processor_events_total{engine="python",outcome="duplicate"}', [POST_COUNT])
        self.compose("stats", "--no-stream")
