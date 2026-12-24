"""Stage only pinned accounts wheels from local pip HTTP cache."""
from pathlib import Path
from zipfile import ZipFile, is_zipfile
import shutil
import subprocess
import sys
import os

root = Path("data/m14/accounts").resolve()
root.mkdir(parents=True)
pins = Path("docker/accounts.txt").read_text().splitlines()
names = {pin.replace("-", "_").replace("==", "-") for pin in pins}
for base in ("data/pip-cache", "data/ml-cache"):
    for path in Path(base).rglob("*.body"):
        if not is_zipfile(path):
            continue
        with ZipFile(path) as z:
            for name in z.namelist():
                stem = name.split(".dist-info/")[0]
                if stem in names and name == stem+".dist-info/WHEEL":
                    tag = z.read(name).decode().split("Tag:")[-1].strip()
                    target = root/f"{stem}-{tag}.whl"
                    if target.parent == root and not target.exists():
                        shutil.copyfile(path, target)
subprocess.run([sys.executable,"-B","-m","pip","--isolated","install","--no-index",
                "--no-cache-dir","--no-compile","--find-links",str(root),
                "--target",str(root/"lib"),"-r","docker/accounts.txt"],
               env=dict(os.environ,TEMP=str(root),TMP=str(root)),check=True)
