"""Explicit opt-in for an already running isolated local Compose project."""
import argparse
import json
import os
import platform
import re
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from m14.run import git, space, memory


def matrix():
    for rep in range(3):
        for rate in (100,500,1000,2000):
            for engine in (("python","spark") if rep!=1 else ("spark","python")):
                yield rep+1,rate,60,engine
    for engine in ("python","spark"):
        yield 1,1000,600,engine


def check():
    if min(space().values()) < 5*2**30:
        raise RuntimeError("Drive reserve reached")


def output(*cmd):
    return subprocess.check_output(cmd,text=True,stderr=subprocess.DEVNULL,timeout=20).strip()


def execute(project, stage="all"):
    if not re.fullmatch("m14-[a-z0-9-]+",project):
        raise ValueError("Use a dedicated m14-* project")
    check()
    if os.getenv("DOCKER_HOST") or not output("docker","context","inspect","--format",
            '{{(index .Endpoints "docker").Host}}').startswith("npipe://"):
        raise RuntimeError("Requires local Docker Desktop")
    compose = ["docker","compose","-p",project,"--profile","spark"]
    if project == "m14-dec23":
        compose.extend(["--env-file","data/m14/dec23.env"])
    services = output(*compose,"ps","--services","--status","running").splitlines()
    if not {"postgres","kafka"} <= set(services):
        raise RuntimeError("Start isolated Kafka and PostgreSQL before testing")
    version = output("docker","version","--format","{{.Server.Version}}")
    info = output("docker","info","--format","{{.NCPU}} {{.MemTotal}}")
    containers = output(*compose,"ps","-q").splitlines()
    versions = output("docker","inspect","--format",
                      "{{.Config.Image}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}",*containers)
    for rep,rate,seconds,engine in matrix():
        part = "long" if seconds==600 else "initial" if rate==1000 and rep==1 else "remaining"
        if stage not in ("all",part,part+"-"+engine):
            continue
        check()
        name = "m14-"+uuid4().hex
        root = Path("data/spark")/name
        root.mkdir(parents=True)
        print(root,rep,rate,seconds,engine,flush=True)
        meta = dict(commit=git("rev-parse","HEAD"),status=git("status","--short"),
                    host=platform.platform(),cpu=platform.processor(),ram=memory(),
                    docker=version,vm_cpu_bytes=info,images_nano_cpus_bytes=versions,
                    services=services,partitions=2,database="isolated schema, Compose defaults",
                    engine=engine,rep=rep,rate=rate,seconds=seconds,free=space(),
                    utc=datetime.now(UTC).isoformat())
        (root/"environment.json").write_text(json.dumps(meta,indent=2))
        source = Path("spark_streaming").resolve().as_posix()
        cmd = compose+["run","--no-deps","--pull","never","--rm","-T","--name",name,
                       "-e",f"BENCHMARK_DRAIN_SECONDS={max(120,rate*seconds//240)}",
                       "-e","ANALYTICS_DB_HOST=postgres","-e","ANALYTICS_DB_PORT=5432",
                       "-e","KAFKA_BOOTSTRAP_SERVERS=kafka:29092","-v",source+":/app/spark_streaming:ro","-e","SPARK_MASTER=local[2]",
                       "-e","SPARK_TRIGGER_MS=2000","-e","SPARK_MAX_OFFSETS_PER_TRIGGER=10000",
                       "-e",f"SPARK_LOCAL_DIRS=/spark-data/{name}/local",
                       "spark","python","-m","spark_streaming.benchmark","--rates",str(rate),
                       "--seconds",str(seconds),"--engines",engine,"--output",f"/spark-data/{name}/trial"]
        t = time.monotonic()
        with (root/"run.log").open("xb") as log:
            p = subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT)
            try:
                while p.poll() is None:
                    check()
                    time.sleep(1)
                if p.returncode:
                    raise RuntimeError(f"Trial failed in {root}")
            finally:
                if p.poll() is None:
                    subprocess.run(["docker","stop",name],timeout=60,check=False)
                (root/"end.json").write_text(json.dumps(dict(exit=p.poll(),free=space(),
                                                           seconds=time.monotonic()-t)))


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--isolated-project")
    parser.add_argument("--stage",default="all")
    args = parser.parse_args()
    if args.isolated_project:
        execute(args.isolated_project,args.stage)
    else:
        print(json.dumps(list(matrix())))
