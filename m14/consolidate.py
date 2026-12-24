"""Consolidate successful M14 live runs and reject incomplete or suspended trials."""
import csv,json,statistics
from pathlib import Path
from m14.stream import matrix

def main():
    rows={}
    for path in Path("data/spark").glob("m14-*/trial/results.jsonl"):
        root=path.parents[1]
        env=json.loads((root/"environment.json").read_text())
        end=json.loads((root/"end.json").read_text())
        r=json.loads(path.read_text())
        key=(env["rep"],env["rate"],env["seconds"],env["engine"])
        assert key not in rows and end["exit"]==0
        assert r["events"]==key[1]*key[2] and r["aggregate_reference_pass"]
        assert r["final_sink_backlog"]==0
        assert end["seconds"] < r["events"]/r["durable_events_per_sec"]+r["startup_to_first_commit_seconds"]+60
        rows[key]=dict(run=root.name,rep=key[0],c_free=end["free"]["C:/"],k_free=end["free"]["K:/"],**r)
    assert set(rows)==set(matrix()),len(rows)
    output=Path("m14/results/live-dec23")
    output.mkdir(exist_ok=True)
    with (output/"stream.csv").open("x",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=next(iter(rows.values())))
        writer.writeheader()
        writer.writerows(rows[key] for key in matrix())
    for rate in (100,500,1000,2000):
        for engine in ("python","spark"):
            group=[rows[i,rate,60,engine] for i in (1,2,3)]
            print(rate,engine,*[round(statistics.median(r[key] for r in group),1) for key in
                  ("effective_offer_events_per_sec","durable_events_per_sec","p95_commit_visible_ms","backlog_at_end_of_offer","drain_after_last_ack_seconds")])
    print("total",sum(r["events"] for r in rows.values()),"max lag at end",max(r["last_sampled_progress_lag"] for r in rows.values()))
if __name__=="__main__":
    main()
