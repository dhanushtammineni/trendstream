"""Record access checks without starting services or printing configuration."""
import csv
import json
import os
import shutil
import subprocess
from datetime import datetime, UTC
from pathlib import Path
from uuid import uuid4

from m14.run import git, space


def probe(*args):
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=20,
                                env=dict(os.environ, GH_PROMPT_DISABLED="1"))
    except (OSError, subprocess.TimeoutExpired):
        return "unavailable", None
    if not result.returncode:
        return "available", result.stdout.strip()
    reason = result.stderr.lower()
    if "permission denied" in reason or "forbidden by its access permissions" in reason:
        return "permission_denied", None
    return "unavailable", None


def main():
    root = Path("data/m14")/uuid4().hex
    root.mkdir(parents=True)
    record = dict(utc=datetime.now(UTC).isoformat(), commit=git("rev-parse","HEAD"),
                  status=git("status","--short"), free=space())
    docker, version = probe("docker","version","--format","{{.Server.Version}}")
    ci, run = probe("gh","run","list","-L","1","--json","headSha,status,conclusion")
    record.update(docker=docker, server_version=version, ci=ci, latest=json.loads(run) if run else None,
                  database_test_url_set=bool(os.getenv("INTELLIGENCE_TEST_DATABASE_URL")),
                  pip_audit_installed=bool(shutil.which("pip-audit")))
    (root/"preflight.json").write_text(json.dumps(record,indent=2))
    with (root/"preflight.csv").open("x",newline="") as f:
        writer = csv.DictWriter(f,fieldnames=record)
        writer.writeheader()
        writer.writerow(record)
    print(root, docker, ci)
    if docker!="available" or ci!="available" or not record["latest"]:
        raise SystemExit(1)


if __name__=="__main__":
    main()
