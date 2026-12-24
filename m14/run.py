"""Run offline from repo root with python -B -m m14.run."""
import csv
import hashlib
import importlib.metadata as packages
from m14.resources import memory, sample
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4


def space():
    return {d: shutil.disk_usage(d).free for d in ("C:/", "K:/")}


def git(*args):
    return subprocess.check_output(["git", "-c", f"safe.directory={Path.cwd().as_posix()}",
                                    "--no-optional-locks", *args], text=True).strip()


def main():
    root = Path("data/m14").resolve() / uuid4().hex
    root.mkdir(parents=True)
    print(root, flush=True)
    env = dict(os.environ, PYTHONPATH=str(Path("data/m14/accounts/lib").resolve()), TEMP=str(root), TMP=str(root), TMPDIR=str(root),
               HF_HOME=str(Path("data/ml-cache").resolve()), HF_HUB_OFFLINE="1",
               HF_HUB_DISABLE_TELEMETRY="1", TRANSFORMERS_OFFLINE="1",
               EMBEDDING_CACHE_PATH=str(Path("data/ml-cache/hub").resolve()),
               RUN_SPARK_INTEGRATION="0", RUN_SEMANTIC_INTEGRATION="0",
               INTELLIGENCE_TEST_DATABASE_URL="", PYTHONUTF8="1")
    meta = dict(ram=memory(),commit=git("rev-parse", "HEAD"), status=git("status", "--short"),
                platform=platform.platform(), cpu=platform.processor(), threads=os.cpu_count(),
                python=platform.python_version(), limits="host defaults", services="offline only",
                database=None, kafka_partitions=None, docker=None, offered_load="sequential",
                free=space(), dependencies={p.metadata["Name"]:p.version for p in packages.distributions()
                     if p.metadata["Name"] in {"torch","numpy","pyarrow","fastapi","langgraph","transformers"}},
                scripts={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in Path("m14").glob("*.py")})
    (root/"environment.json").write_text(json.dumps(meta, indent=2))
    py = [sys.executable, "-B", "-m"]
    jobs = dict(regression=py+["unittest","discover","-s","tests","-v"],
                frontend=["node","--test",*map(str, sorted(Path("tests").glob("test*.cjs")))],
                rag=py+["evaluation.rag_eval"])
    prom = next(Path("data/monitoring-tools").glob("*/promtool.exe"), None)
    if prom:
        jobs["config"] = [str(prom),"check","config","monitoring/prometheus/prometheus.yml"]
        jobs["rules"] = [str(prom),"test","rules","monitoring/prometheus/alerts.test.yml"]
    for name in ("research","archive","sentiment","retrieval","routes","api","schedule"):
        jobs[name] = py+["m14.offline", name, str(root)]
    if set(sys.argv[1:])-set(jobs):
        raise SystemExit("Unknown or unavailable jobs")
    failed = False
    with (root/"runs.csv").open("x", newline="") as f:
        for name, command in jobs.items():
            if sys.argv[1:] and name not in sys.argv[1:]:
                continue
            stats = root/f"{name}.resources.json"
            python_job = command[:3]==py
            if python_job:
                command = py+["m14.resources",str(stats)]+command[3:]
            before = space()
            if min(before.values()) < 5*2**30:
                raise SystemExit("Drive reserve reached")
            started = datetime.now(UTC).isoformat()
            t = time.perf_counter()
            stopped = False
            rss = []
            print(name, flush=True)
            with (root/f"{name}.log").open("xb") as log:
                proc = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
                while proc.poll() is None:
                    rss.append(sample(proc)[0])
                    if min(space().values()) < 5*2**30:
                        proc.kill()
                        stopped = True
                        break
                    time.sleep(.1)
                code = proc.wait()
            _,peak,cpu = sample(proc)
            if python_job:
                if stats.exists():
                    rss,peak,cpu = json.loads(stats.read_text())
                else:
                    rss,peak,cpu = [],None,None
                    code = code or 1
            row = dict(peak_rss=peak,mean_rss=sum(rss)/max(len(rss),1),cpu_seconds=cpu,job=name, utc=started, seconds=time.perf_counter()-t, exit=code,
                       reserve_stop=stopped, before=before, after=space())
            (root/f"{name}.run.json").write_text(json.dumps(row))
            if not f.tell():
                csv.writer(f).writerow(row.keys())
            csv.writer(f).writerow(row.values())
            f.flush()
            failed |= code != 0
            if stopped or code==75:
                break
    raise SystemExit(int(failed))


if __name__ == "__main__":
    main()
