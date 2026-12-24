"""Scan public manifest pins or installed versions of those packages via OSV."""
import argparse
import json
import re
import urllib.request
from importlib.metadata import distributions
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="New JSON path, never overwritten")
    parser.add_argument("--installed", action="store_true")
    args = parser.parse_args()
    pins = {}
    for path in [Path("requirements.txt"), Path("spark_streaming/requirements.txt"),
                 *sorted(Path("docker").glob("*.txt"))]:
        for line in path.read_text(encoding="utf8").splitlines():
            if not line.strip() or line.startswith(("#", "-")):
                continue
            match = re.fullmatch(r"([\w.-]+)(?:\[[\w,-]+\])?==([\w.+-]+)", line.strip())
            if not match:
                raise ValueError(path)
            name, version = match.groups()
            key = (re.sub(r"[._-]+", "-", name.lower()), version.split("+")[0])
            pins.setdefault(key, []).append(str(path))
    if args.installed:
        public = {name for name, _ in pins} | {"pip", "wheel", "pillow"}
        pins = {}
        for dist in distributions():
            name = re.sub(r"[._-]+", "-", dist.name.lower())
            if name not in public:
                raise ValueError("Review unexpected distribution before external lookup")
            pins[name, dist.version.split("+")[0]] = [".venv"]
    queries = [{"package": {"ecosystem": "PyPI", "name": n}, "version": v} for n, v in pins]
    request = urllib.request.Request("https://api.osv.dev/v1/querybatch",
                                     json.dumps({"queries": queries}).encode(),
                                     {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=50) as response:
        results = json.load(response)["results"]
    rows = []
    for (name, version), result in zip(pins, results, strict=True):
        if result.get("next_page_token"):
            raise ValueError("Incomplete OSV result")
        rows.append(dict(package=name, version=version, files=pins[name, version],
                         ids=[item["id"] for item in result.get("vulns", [])]))
    with args.output.open("x", encoding="utf8") as out:
        json.dump(rows, out, indent=2)
    print(len(rows), [(r["package"], r["ids"]) for r in rows if r["ids"]])


if __name__ == "__main__":
    main()
