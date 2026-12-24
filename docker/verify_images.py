"""Check unmodified local images and scan the same image IDs before delivery."""
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

MANIFESTS = {
    "app": ("app",),
    "archive": ("app", "archive"),
    "ml": ("app", "ml", "research", "accounts"),
    "dbt": ("dbt",),
    "spark": ("spark",),
}
SCANNER = "aquasec/trivy:0.77.0"


def normalize(name):
    return re.sub(r"[-_.]+", "-", name.lower())


def expected(target):
    pins = {}
    for group in ("runtime", *MANIFESTS[target]):
        path = Path("spark_streaming/requirements.txt" if group == "spark" else f"docker/{group}.txt")
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                name, version = line.split("==")
                pins[normalize(name.split("[")[0])] = version
    if target == "ml":
        pins["torch"] = next(line.split("==")[1] for line in Path("requirements.txt").read_text().splitlines()
                             if line.startswith("torch=="))
    return pins


def verify(target, ref, work):
    image = subprocess.check_output(["docker", "image", "inspect", "--format", "{{.Id}}", ref],
                                    text=True).strip()
    print(f"Checking {ref} ({image})", flush=True)
    python = ["docker", "run", "--rm", "--network", "none", "--entrypoint", "python", image]
    suite = "bookworm" if target == "spark" else "trixie"
    subprocess.run([*python, "-c", "import platform, sys; "
                    "assert platform.python_version() == '3.11.18'; "
                    "assert platform.freedesktop_os_release()['VERSION_CODENAME'] == sys.argv[1]",
                    suite], check=True)
    subprocess.run([*python, "-m", "pip", "check"], check=True)
    packages = json.loads(subprocess.check_output([*python, "-m", "pip", "list",
                                                  "--disable-pip-version-check", "--format=json"]))
    installed = {normalize(p["name"]): p["version"] for p in packages}
    for name, version in expected(target).items():
        if installed.get(name) != version:
            raise ValueError(f"{ref}: expected {name}=={version}, found {installed.get(name)}")
    if target == "spark":
        subprocess.run([*python, "-c", "import pathlib, pyspark, psycopg; "
                        "jar = f'spark-sql-kafka-0-10_2.12-{pyspark.__version__}.jar'; "
                        "assert (pathlib.Path('/opt/spark-kafka') / jar).is_file()"], check=True)
    elif target == "archive":
        subprocess.run([*python, "-c", "import pyarrow.parquet"], check=True)
    elif target == "dbt":
        subprocess.run([*python, "-c", "import duckdb, dbt.adapters.duckdb"], check=True)
    elif target == "ml":
        subprocess.run([*python, "-c", "import torch, sentence_transformers, transformers, langchain, langgraph; "
                        "assert torch.version.cuda is None; print(torch.__version__)"], check=True)
    # Stream one image at a time to a runner-local file. No Docker socket in the scanner.
    archive = work / "image.tar"
    with archive.open("wb") as output:
        subprocess.run(["docker", "image", "save", image], stdout=output, check=True)
    return subprocess.run([
        "docker", "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/cache",
        "-v", f"{archive}:/image.tar:ro", "-v", f"{work}/cache:/cache",
        SCANNER, "image", "--input", "/image.tar", "--cache-dir", "/cache", "--timeout", "10m",
        "--scanners", "vuln", "--pkg-types", "os,library", "--severity", "HIGH,CRITICAL",
        "--exit-code", "1", "--format", "table",
    ]).returncode


def main(candidates):
    if not candidates:
        raise SystemExit("Expected target=image arguments")
    failed = []
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        (work / "cache").mkdir()
        for candidate in candidates:
            target, ref = candidate.split("=", 1)
            if verify(target, ref, work):
                failed.append(ref)
    if failed:
        raise SystemExit("High/critical vulnerabilities or scan errors in " + ", ".join(failed))


if __name__ == "__main__":
    main(sys.argv[1:])
