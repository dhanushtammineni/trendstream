"""Reconcile rounded streaming measurements without starting any services."""
import csv
from collections import Counter
from math import isclose
from pathlib import Path


def main():
    path = Path(__file__).parent / "results/live-dec23/stream.csv"
    with path.open(encoding="utf-8-sig") as source:
        rows = list(csv.DictReader(source))
    expected = Counter((engine, rate, 60) for engine in ("python", "spark")
                       for rate in (100, 500, 1000, 2000) for _ in range(3))
    expected.update((engine, 1000, 600) for engine in ("python", "spark"))
    assert len({row["run"] for row in rows}) == len(rows) == 26
    total = 0
    for row in rows:
        def value(key):
            return float(row[key])
        n = int(row["events"])
        rate = value("target_events_per_sec")
        window = value("window_seconds")
        expected[row["engine"], rate, window] -= 1
        assert n == rate * window
        ack = value("last_ack_seconds")
        assert isclose(n / ack, value("acknowledged_events_per_sec"))
        assert isclose(n / max(ack, window), value("effective_offer_events_per_sec"))
        end = ack + value("drain_after_last_ack_seconds")
        # Drain is rounded to 10 ms and throughput to 0.1 events/s.
        throughput = value("durable_events_per_sec")
        assert n / (end + .005) - .05 <= throughput <= n / max(window, end - .005) + .05
        assert all(value(k) == 0 for k in ("missing_identities", "duplicate_aggregate_contributions",
                                           "final_sink_backlog", "last_sampled_progress_lag"))
        assert row["aggregate_reference_pass"] == "True"
        total += n
    assert not any(expected.values()) and total == 2496000
    print(len(rows), "trials,", total, "events reconciled")


if __name__ == "__main__":
    main()
