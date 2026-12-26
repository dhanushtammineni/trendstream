"""Recompute the public-safe aggregate payload from the original private archive."""
import argparse
import csv
import hashlib
import json
import re
from collections import Counter
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
RESULTS = ROOT / "m14/results/rw26b"
ARCHIVE = ROOT / "data/m14/rw26b/raw"
# Never export arbitrary strings, handles, free text, DIDs, URLs or tag values.
LANGS = dict(en="English", ja="Japanese", es="Spanish", pt="Portuguese", de="German",
             ko="Korean", fr="French", it="Italian", zh="Chinese", nl="Dutch", th="Thai")
ROUTES = ("activity", "workspace", "reports", "history", "snapshot", "search", "research")


def ensure(ok, reason):
    if not ok:
        raise ValueError(reason)


def payload():
    for line in (RESULTS.parent / "rw26b.sha256").read_text().splitlines():
        digest, name = line.split()
        ensure(hashlib.sha256((ROOT/name).read_bytes()).hexdigest() == digest, "Changed evidence")
    audit = json.loads((RESULTS/"audit.json").read_text())
    begin = int(datetime.fromisoformat(audit["start"]).timestamp()*1_000_000)
    files = sorted(ARCHIVE.rglob("*.parquet"))
    ensure(len(files) == audit["files"] and sum(p.stat().st_size for p in files) == audit["parquet"],
           "Unexpected archive")
    selected = {}
    offsets = set()
    cols = ["event_id","source","did","ingested_us","languages","hashtags","kafka_offset","kafka_partition"]
    for path in files:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=1024, columns=cols):
            for row in batch.to_pylist():
                offset = row["kafka_offset"]
                ensure(row["kafka_partition"] == 0 and offset not in offsets, "Offset mismatch")
                offsets.add(offset)
                if row["source"] != "bluesky":
                    continue
                key = row["event_id"]
                if key not in selected or offset < selected[key][0]:
                    languages = row["languages"]
                    if len(languages) == 1:
                        code = languages[0].split("-")[0]
                        label = "Unspecified" if code == "unknown" else LANGS.get(code,"Other")
                    else:
                        label = "Multiple" if languages else "Unspecified"
                    selected[key] = (offset, (row["ingested_us"]-begin)//60_000_000,
                                     row["did"], label, len(row["hashtags"]))
    ensure(offsets == set(range(audit["end_offset"])) and len(selected) == audit["unique"]["bluesky"],
           "Reconciliation failed")
    minutes = [Counter() for _ in range(60)]
    authors = [set() for _ in range(60)]
    languages = Counter()
    for _, minute, author, label, tag_count in selected.values():
        ensure(0 <= minute < 60, "Out of window")
        minutes[minute].update(posts=1, tagged=int(tag_count > 0), tags=tag_count)
        authors[minute].add(author)
        languages[label] += 1
    # Each post has exactly one group. Suppress small categories.
    for label, n in list(languages.items()):
        if n < 100 and label != "Other":
            languages["Other"] += languages.pop(label)
    data = dict(minutes=[[m["posts"],len(a),m["tagged"],m["tags"]] for m,a in zip(minutes,authors)],
                languages=dict(languages.most_common()), authors=len(set.union(*authors)),
                latency=audit["latency"]["bluesky_window"][1:],
                combined=[audit["end_offset"],audit["counts"]["processed"],audit["replay"][1]],
                api={key:{} for key in ROUTES})
    with (RESULTS/"performance.csv").open() as f:
        for r in csv.DictReader(f):
            key, clients = r["route"], int(r["clients"])
            ensure(key in ROUTES and clients in (1,10,25), "Unexpected test")
            data["api"][key][str(clients)] = [float(r[n]) for n in
                ("success_rps","p50_ms","p95_ms","p99_ms","success","429","timeout")]
    ensure(all(len(v)==3 for v in data["api"].values()), "Missing benchmarks")
    return json.dumps(data,ensure_ascii=True,sort_keys=True,separators=(",",":"),allow_nan=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--write",action="store_true",help="Refresh only the JSON block in index.html")
    args = parser.parse_args()
    result = payload()
    page = HERE/"index.html"
    old = page.read_text(encoding="utf8")
    updated, count = re.subn(r'(?<=<script id="snapshot" type="application/json">)[^<]*(?=</script>)',
                             lambda _:result,old,flags=re.S)
    ensure(count == 1, "Missing data slot")
    if args.write:
        page.write_text(updated,encoding="utf8")
    else:
        ensure(old == updated,"Snapshot mismatch")
    print("Verified aggregate payload", hashlib.sha256(result.encode()).hexdigest())
