"""Read-only evidence checks. Outputs aggregate counts and public artifact names."""
import hashlib
import json
from pathlib import Path
import zipfile


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(obj):
    return sha(json.dumps(obj, sort_keys=True, separators=(',', ':')).encode())


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def check(flag, name):
    if not flag:
        raise ValueError(name)


def verify():
    base = Path("m14/results")
    saved = Path("data/m14")
    result = {}
    entries = (base/"rw26b.sha256").read_text().splitlines()
    check(len(entries) == 13, "Manifest count")
    for line in entries:
        digest, filename = line.split()
        check(sha(Path(filename).read_bytes()) == digest, filename)
    result["original_checksums"] = len(entries)
    fixture = Path("evaluation/rag.json").read_bytes().replace(b"\r\n",b"\n")
    check(sha(fixture) == "d31233d2e64ad7930da4dcfe9746e98d1d3a364c88d3c24b3a356ad6e830a498","RAG fixture")
    result["synthetic_rag_fixture"] = sha(fixture)
    summary = read(base/"summary.json")
    raw = saved/summary["run"]
    hashes = {}
    for name in ("retrieval","sentiment","research","api","routes","schedule"):
        expected = canonical(summary[name])
        check(expected == canonical(read(raw/(name+".json"))), name)
        hashes[name] = expected
    comparison = read(base/"compatibility-dec24.json")
    for name in ("release24","quiet24"):
        expected = canonical(comparison[name])
        check(expected == canonical(read(saved/name/"compatibility.json")), name)
        hashes[name] = expected
    result["canonical_synthetic_matches"] = hashes
    scripts = read(raw/"environment.json")["scripts"]
    result["original_script_matches"] = {Path(k).name: sha(Path(k.replace(chr(92),"/")).read_bytes()) == v
                                          for k,v in scripts.items()}
    with zipfile.ZipFile(saved/"hardened-51820779692-1.zip") as z:
        files = z.read("SHA256SUMS").decode().splitlines()
        for line in files:
            expected, name = line.split(maxsplit=1)
            check(sha(z.read(name.removeprefix("./"))) == expected, name)
        result["combined_trial_checksums"] = len(files)
    return result


if __name__ == "__main__":
    print(json.dumps(verify(),indent=2))
