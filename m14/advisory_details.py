"""Summarize OSV advisory metadata without downloading packages."""
import json,urllib.request
from pathlib import Path
root=Path("m14/results/live-dec23")
def main():
    results=[]
    for row in json.loads((root/"osv.json").read_text()):
        if not row["ids"]: continue
        query=dict(package=dict(name=row["package"],ecosystem="PyPI"),version=row["version"])
        req=urllib.request.Request("https://api.osv.dev/v1/query",json.dumps(query).encode(),{"Content-Type":"application/json"})
        data=json.load(urllib.request.urlopen(req,timeout=40))
        assert not data.get("next_page_token")
        for v in data["vulns"]:
            assert v["id"] in row["ids"]
            results.append(dict(package=row["package"],version=row["version"],id=v["id"],aliases=v.get("aliases",[]),
                severity=v.get("database_specific",{}).get("severity"),withdrawn=v.get("withdrawn")))
    with (root/"advisories.json").open("x") as f:
        json.dump(results,f,indent=2)
    print(len(results))
if __name__=="__main__":
    main()
