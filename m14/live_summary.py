"""Append a dated, blocked preflight to a new version of the offline report."""
import csv
import json
import sys
from pathlib import Path
from uuid import UUID


def artifact(run, name):
    return json.loads((Path("data/m14")/UUID(run).hex/name).read_text(encoding="utf8"))


def main(check_id, proposal_id):
    check = artifact(check_id,"preflight.json")
    plan = artifact(proposal_id,"proposal.json")
    if check["docker"] != "permission_denied" or check["ci"] != "permission_denied":
        raise ValueError("This report is specific to the blocked Docker and CI checks")
    if plan["status"]!="proposal_only" or plan["calls_made"] or len(plan["requests"])!=11:
        raise ValueError("Unexpected proposal")
    root = Path("m14/results")
    out = root/("preflight-"+check_id[:8])
    out.mkdir(exist_ok=False)
    summary = json.loads((root/"summary.json").read_text())
    summary["live_preflight"] = {k:v for k,v in check.items() if k!="status"}
    summary["live_preflight"]["artifact"] = check_id
    summary["external_proposal"] = {k:v for k,v in plan.items() if k not in ("requests","local")}
    summary["external_proposal"]["model"] = plan["requests"][0]["payload"]["model"]
    summary["external_proposal"]["artifact"] = proposal_id
    summary["m14_live_measurements"] = {k:None for k in (
        "synthetic_stream","archive_replay","authenticated_http","database_isolation",
        "scheduler_race","fault_recovery","intelligence_overhead","pgvector","dbt","monitoring")}
    (out/"summary.json").write_text(json.dumps(summary,indent=2),encoding="utf8")
    with (root/"values.csv").open(encoding="utf8",newline="") as old, (out/"values.csv").open(
            "x",encoding="utf8",newline="") as new:
        writer = csv.writer(new)
        writer.writerows(csv.reader(old))
        writer.writerows([["Preflight free bytes",drive,value] for drive,value in check["free"].items()])
        writer.writerow(["Proposed external requests","Unsent",plan["max_calls"]])
        writer.writerow(["Actual external requests","Sent",plan["calls_made"]])
    svg = (root/"charts.svg").read_text(encoding="utf8").replace("0 0 1020 1460","0 0 1020 1620")
    svg = svg.replace("</svg>", """<g font-family="Segoe UI, sans-serif" fill="#173247">
<rect x="20" y="1440" width="980" height="152" rx="10" fill="#fff4dc"/>
<text x="40" y="1475" font-size="20">M14 live checks blocked · Docker and GitHub access denied</text>
<text x="40" y="1506" font-size="16">No live measurements. Historical M8 and offline figures above remain unchanged.</text>
<text x="40" y="1540" font-size="16">External evaluation proposal</text>
<rect x="260" y="1526" width="275" height="15" fill="#48649c"/>
<text x="545" y="1540" font-size="16">11 requests prepared</text>
<text x="545" y="1569" font-size="16">0 requests sent</text></g></svg>""")
    (out/"charts.svg").write_text(svg,encoding="utf8")


if __name__=="__main__":
    main(*sys.argv[1:])
