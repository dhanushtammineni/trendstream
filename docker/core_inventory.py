"""Read-only offline evidence from a disposable image with no host mounts."""
import ctypes
import importlib.metadata
import json
import os
import re
import sqlite3
import stat
import subprocess

files = dict(executables=[], libraries=[], components=[], links=[], setid=[])
errors = []
for root, dirs, names in os.walk("/", onerror=lambda exc: errors.append(str(exc))):
    if root == "/":
        dirs[:] = [d for d in dirs if d not in {"proc", "sys", "dev"}]
    for name in names + dirs:
        path = os.path.join(root, name)
        mode = os.lstat(path).st_mode
        if stat.S_ISLNK(mode):
            files["links"].append([path, os.readlink(path)])
        elif stat.S_ISREG(mode):
            if mode & 0o111:
                files["executables"].append(path)
            if mode & 0o6000:
                files["setid"].append([path, oct(mode)])
            if re.search(r"\.so($|\.)", name):
                files["libraries"].append(path)
        if (name in {"sqlite3", "systemd-homed", "homectl", "infocmp", "nsenter", "dpkg-source",
                     "mount", "CP1255.so", "fstab", "Tar.pm"} or name.startswith("_sqlite3")
                or "/Archive/Tar/" in path):
            files["components"].append(path)

simulations = {}
for package in ("mount", "util-linux", "ncurses-bin", "perl-base"):
    run = subprocess.run(["apt-get", "-s", "remove", package], text=True,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    simulations[package] = [run.returncode, run.stdout]
fields = "binary:Package Version source:Package Essential Priority db:Status-Status Pre-Depends Depends"
fmt = "\\t".join("$" + "{" + key + "}" for key in fields.split()) + "\\n"
packages = subprocess.check_output(["dpkg-query", "-W", "-f=" + fmt], text=True)
db = sqlite3.connect(":memory:")
options = [row[0] for row in db.execute("pragma compile_options")]
paths = files["executables"] + files["libraries"] + files["components"] + [p for p, _ in files["links"]]
def matches(pattern):
    return sorted({p for p in paths if re.fullmatch(pattern, os.path.basename(p)) and os.path.isfile(p)})


checks = {}
def record(numbers, **evidence):
    for number in numbers:
        year = 2025 if number == 69720 else 2026
        checks[f"CVE-{year}-{number}"] = evidence


record([76642, 78409, 78410], mount=matches("mount"), libmount=matches(r"libmount\.so.*"))
record([78408], nsenter=matches("nsenter"))
record([91094], source=matches("dpkg-source"))
record([54369], acl=matches(r"libacl\.so.*"))
record([146838], libc=matches(r"libc\.so.*"), converter=matches(r"CP1255\.so"))
record([69720], infocmp=matches("infocmp"))
sqlite = matches(r".*sqlite3.*\.so.*")
record([119373, 119374, 154739, 154740], libraries=sqlite, python_fts5="ENABLE_FTS5" in options)
record([119379], libraries=sqlite, system_changeset_api=hasattr(ctypes.CDLL("libsqlite3.so.0"),
                                                             "sqlite3changeset_apply"))
record([119586], shell=matches("sqlite3"))
record([16742], homed=matches("systemd-homed"))
record([9538], archive_tar=[p for p in matches(r"Tar\.pm") if p.endswith("/Archive/Tar.pm")])
assert len(checks) == 16
print(json.dumps(dict(component_checks=checks, fields=fields, packages=packages.splitlines(), files=files, walk_errors=errors,
                      python=sorted((d.name, d.version) for d in importlib.metadata.distributions()),
                      sqlite=sqlite3.sqlite_version, options=options,
                      locales=subprocess.check_output(["locale", "-a"], text=True).splitlines(),
                      removal_simulations=simulations)))
raise SystemExit(bool(errors))
