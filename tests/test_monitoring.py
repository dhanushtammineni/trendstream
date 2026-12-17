import json
import unittest
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
from fastapi import FastAPI
from prometheus_client import REGISTRY, generate_latest

from dashboard.metrics import RequestMetrics
from ingestor import metrics as ingestion
from ingestor.main import route_message
from rag.pipeline import Source, answer
from rag.provider import Completion, ProviderError, Usage
from spark_streaming.metrics import record_progress
from telemetry import record_commit


def sample(name, **labels):
    return REGISTRY.get_sample_value(f"trendstream_{name}", labels) or 0


class MetricsTests(unittest.IsolatedAsyncioTestCase):
    def test_ingestion_route_counter_excludes_payload(self):
        before = sample("ingestor_frames_total", outcome="malformed")
        route_message("unique-private-fixture", ingestion.IngestionMetrics())
        self.assertEqual(sample("ingestor_frames_total", outcome="malformed") - before, 1)
        self.assertNotIn(b"unique-private-fixture", generate_latest())

    def test_durable_commit_counts_only_accepted_latencies(self):
        counts = ("processed", "duplicate")
        before = [sample("processor_events_total", engine="python", outcome=status) for status in counts]
        before_latency = sample("processing_latency_seconds_count", engine="python")
        before_sum = sample("processing_latency_seconds_sum", engine="python")
        record_commit("python", [98.5, 99.5], 3, committed=100)
        after = [sample("processor_events_total", engine="python", outcome=status) for status in counts]
        self.assertEqual([end - start for start, end in zip(before, after)], [2, 3])
        self.assertEqual(sample("processing_latency_seconds_count", engine="python") - before_latency, 2)
        self.assertAlmostEqual(sample("processing_latency_seconds_sum", engine="python") - before_sum, 2)

    def test_spark_progress_uses_offsets_and_does_not_recount_on_poll(self):
        existing = sample("processor_events_total", engine="spark", outcome="consumed")
        late = sample("spark_late_events_total")
        progress = {
            "numInputRows": 99, "durationMs": {"triggerExecution": 600}, "inputRowsPerSecond": 2.5,
            "sources": [{"startOffset": {"topic": {"0": 30}}, "endOffset": {"topic": {"0": 35}},
                         "latestOffset": {"topic": {"0": 38}}}],
            "stateOperators": [{"numRowsTotal": 6, "memoryUsedBytes": 700, "numRowsDroppedByWatermark": 2}],
        }
        record_progress(progress, new_batch=True)
        record_progress(progress, new_batch=False)
        self.assertEqual(sample("spark_source_lag_offsets"), 3)
        self.assertEqual(sample("spark_state_rows"), 6)
        self.assertEqual(sample("spark_late_events_total") - late, 2)
        self.assertEqual(sample("processor_events_total", engine="spark", outcome="consumed") - existing, 5)

    async def test_http_histograms_and_errors_use_route_template(self):
        api = FastAPI()
        api.add_middleware(RequestMetrics)

        @api.get("/fixture/{value}")
        async def route(value: int):
            if value == 456789:
                raise RuntimeError("fixture error")
            return {"value": value}

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api, raise_app_exceptions=False),
                                     base_url="http://test") as client:
            self.assertEqual((await client.get("/fixture/123456?secret=unique-private-fixture")).status_code, 200)
            self.assertEqual((await client.get("/fixture/456789")).status_code, 500)
        self.assertEqual(sample("http_requests_total", route="/fixture/{value}", status="2xx"), 1)
        self.assertEqual(sample("http_requests_total", route="/fixture/{value}", status="5xx"), 1)
        self.assertEqual(sample("http_request_seconds_count", route="/fixture/{value}"), 2)
        self.assertNotIn(b"/fixture/123456", generate_latest())

    async def test_mock_tokens_failures_abstentions_and_validation(self):
        mode = {"provider": "mock"}
        labels = {**mode, "kind": "total"}
        tokens = sample("rag_tokens_total", **labels)
        failures = sample("rag_provider_failures_total", **mode)
        invalid = sample("rag_citation_validation_failures_total", **mode)
        abstentions = sample("rag_abstentions_total", **mode, reason="no_context")
        generation = sample("rag_generation_seconds_count", **mode)
        provider = SimpleNamespace(model="deterministic", generate=AsyncMock(side_effect=[
            Completion('{"status":"answered","claims":[{"text":"Fixture","source_ids":["S2"]}]}',
                       Usage(prompt_tokens=8, total_tokens=12), 2),
            ProviderError("fixture failure", 2),
        ]))
        sources = [Source(source_id="S1", post_text="Synthetic evidence", occurred_at=datetime.now(UTC),
                          similarity=None, url=None)]
        self.assertEqual((await answer("q", sources, [], provider)).status, "invalid_generation")
        self.assertEqual((await answer("q", sources, [], provider)).status, "unavailable")
        self.assertEqual((await answer("q", [], [], provider)).status, "insufficient_evidence")
        self.assertEqual(sample("rag_tokens_total", **labels) - tokens, 12)
        self.assertEqual(sample("rag_citation_validation_failures_total", **mode) - invalid, 1)
        self.assertEqual(sample("rag_provider_failures_total", **mode) - failures, 1)
        self.assertEqual(sample("rag_abstentions_total", **mode, reason="no_context") - abstentions, 1)
        self.assertEqual(sample("rag_generation_seconds_count", **mode) - generation, 2)
        self.assertEqual(sample("rag_tokens_total", provider="real", kind="total"), 0)

    def test_provisioned_dashboard_json(self):
        directory = Path(__file__).resolve().parents[1] / "monitoring/grafana/dashboards"
        dashboards = [json.loads(path.read_text(encoding="utf-8")) for path in directory.glob("*.json")]
        self.assertEqual({item["uid"] for item in dashboards},
                         {"pipeline", "streaming", "api-database", "ai", "trendstream-intelligence"})
        for dashboard in dashboards:
            panels = dashboard["panels"]
            self.assertEqual(len({panel["id"] for panel in panels}), len(panels))
            for panel in panels:
                self.assertEqual(panel["datasource"]["uid"], "trendstream-prometheus")
                self.assertTrue(all(target["expr"] for target in panel["targets"]))
