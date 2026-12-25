"""Require intact Python package records for the combined release candidate."""
import json
from pathlib import Path

from verify_images import expected


def check(target, read):
    version = expected(target)["setuptools"]
    inventory = json.loads(read(f"{target}.inventory.json"))
    report = json.loads(read(f"{target}.trivy.json"))
    bom = json.loads(read(f"{target}.cdx.json"))
    if inventory["walk_errors"] or not inventory["packages"]:
        raise ValueError(f"{target}: incomplete filesystem or OS package inventory")
    installed = [v for name, v in inventory["python"] if name.lower() == "setuptools"]
    packages = [
        p for result in report["Results"] for p in result.get("Packages", [])
        if p["Name"].lower() == "setuptools"
    ]
    metadata = f"/setuptools-{version}.dist-info/METADATA"
    if installed != [version] or not any((p.get("FilePath") or "").endswith(metadata) for p in packages):
        raise ValueError(f"{target}: missing setuptools {version} installation metadata")
    versions = {p["Version"] for p in packages}
    sbom = {p["version"] for p in bom["components"] if p["name"].lower() == "setuptools"}
    if versions != {version} or sbom != {version}:
        raise ValueError(f"{target}: unexpected setuptools versions: report={sorted(versions)}, SBOM={sorted(sbom)}")
    print(f"{target}: setuptools {version} verified in inventory, package metadata and SBOM")


if __name__ == "__main__":
    for image in ("app", "archive", "ml", "dbt"):
        check(image, lambda filename: (Path("evidence") / filename).read_bytes())
