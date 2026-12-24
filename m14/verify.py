"""Check independent invariants against a completed offline run."""
import csv
import json
import sys
from collections import Counter
from math import isclose
from pathlib import Path
from statistics import mean

from m14.stream import matrix


def verify(root):
    def read(name):
        return json.loads((root/f"{name}.json").read_text())

    with (root/"runs.csv").open() as f:
        runs = list(csv.DictReader(f))
    assert len(runs)==12 and all(row["exit"]=="0" and int(row["peak_rss"])>0 for row in runs)
    sentiment = read("sentiment")
    cm = sentiment["confusion"]
    assert [sum(row) for row in cm]==[50]*3
    assert sum(row[-1] for row in cm)==sentiment["unavailable"]
    assert isclose(sum(row[i] for i,row in enumerate(cm))/150,sentiment["accuracy"])
    f1 = [2*row[i]/(sum(row)+sum(r[i] for r in cm)) for i,row in enumerate(cm)]
    assert isclose(mean(f1),sentiment["macro"][2])
    ranking = read("rankings")
    retrieval = read("retrieval")
    assert len({r["query"] for r in ranking})==retrieval["queries"]
    relevant = [r for r in ranking if r["expected"]]
    assert len(relevant)==retrieval["answerable"]
    for k,item in retrieval["scores"].items():
        overlap = [len(set(r["expected"]).intersection(r["top"][:int(k)])) for r in relevant]
        assert isclose(mean(bool(n) for n in overlap),item["hit"])
        assert isclose(mean(overlap)/int(k),item["precision"])
        assert isclose(mean(n/len(r["expected"]) for n,r in zip(overlap,relevant)),item["recall"])
    cases = read("evaluation")["cases"]
    assert len({c["case"] for c in cases})==53
    assert sum(c["status"] in ("complete","partial") for c in cases)==read("research")["completed"][0]
    api = read("api")
    assert len({(r["path"],r["cache"],r["users"]) for r in api["rows"]})==36
    assert all(r["n"]==100 and 0<=r["p50"]<=r["p95"]<=r["p99"] for r in api["rows"])
    assert api["stream_closed"] and api["revoked_reconnect"]==401
    assert set(read("inventory").values())=={401}
    assert all(c["equal"] for c in read("schedule")["cases"])
    assert Counter((rate,seconds,engine) for _,rate,seconds,engine in matrix())==Counter({
        (rate,duration,engine):n for engine in ("python","spark")
        for rate,duration,n in [(100,60,3),(500,60,3),(1000,60,3),(2000,60,3),(1000,600,1)]})
    print("Offline invariants and 26-case matrix verified")


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    verify(Path("data/m14")/sys.argv[1])
