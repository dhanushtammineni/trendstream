"""Replay synthetic archive batches across an hour and month boundary."""
from datetime import datetime,UTC,timedelta
from types import SimpleNamespace
from pathlib import Path
from archive.writer import write_batch
from spark_streaming.fixtures import event

def main():
    root=Path("data/m14/dec23-dbt")
    root.mkdir()
    start=datetime(2026,1,31,23,57,30,tzinfo=UTC)
    batch=[SimpleNamespace(value=event(i,start+timedelta(seconds=i)),partition=0,offset=i) for i in range(300)]
    assert write_batch(batch,root/"raw")==300
    assert write_batch(batch,root/"raw")==300
    history=root/"history"
    history.mkdir()
    (history/"fixture.csv").write_text("bucket,source,metric,revision,dimension,n,positive,neutral,negative\n"
        "2026-01-31T00:00:00Z,bluesky,events,0,all,150,0,0,0\n"
        "2026-02-01T00:00:00Z,bluesky,events,0,all,150,0,0,0\n")
if __name__=="__main__":
    main()
