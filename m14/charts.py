"""Generate a sanitized SVG and numerical table from one complete run."""
import csv
import json
import sys
from pathlib import Path
from xml.sax.saxutils import escape

root = Path("data/m14")/sys.argv[1]
out = Path(sys.argv[2])
out.mkdir(parents=True,exist_ok=False)


def read(name):
    return json.loads((root/(name+".json")).read_text())


runs = list(csv.DictReader((root/"runs.csv").open()))
if any(r["exit"]!="0" for r in runs):
    raise ValueError("Review failed jobs before summarizing")
svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1020 1460">',
       '<rect width="100%" height="100%" fill="#f2f5f7"/>']
data = []


def text(x,y,label,size=14,color="#173247"):
    svg.append(f'<text x="{x}" y="{y}" font-family="Segoe UI, sans-serif" font-size="{size}" fill="{color}">{escape(str(label))}</text>')


def panel(x,y,title,rows):
    svg.append(f'<rect x="{x}" y="{y}" width="480" height="292" rx="9" fill="white"/>')
    text(x+18,y+32,title,18)
    scale = 214/max(v for _,v in rows)
    for i,(name,value) in enumerate(rows):
        data.append([title,name,value])
        h = y+62+i*220/len(rows)
        text(x+18,h,name)
        color = "#177b74" if i%2==0 else "#48649c"
        svg.append(f'<rect x="{x+158}" y="{h-11}" width="{scale*value}" height="12" fill="{color}"/>')
        text(x+385,h,f"{value:,.2f}")


text(20,40,"TrendStream   /   M14 offline evaluation",27)
text(20,68,"Synthetic fixtures and local process measurements   •   API uses in-memory dependencies")
api = read("api")["rows"]
panel(20,90,"Snapshot p95 by concurrent tasks · ms",[
    (str(r["users"])+" / "+r["cache"],r["p95"]) for r in sorted(api,key=lambda r:r["users"]) if r["path"]=="snapshot"])
ret = read("retrieval")
panel(520,90,"Exact retrieval · 92 answerable queries (%)",[
    (metric+"@"+k,100*m[metric]) for k,m in ret["scores"].items() for metric in ("hit","recall")])
panel(20,400,"Mean process CPU · % of one core",[(r["job"],100*float(r["cpu_seconds"])/float(r["seconds"])) for r in runs[-7:]])
panel(520,400,"Peak process working set · MiB",[(r["job"],float(r["peak_rss"])/2**20) for r in runs[-7:]])
research = read("research")
panel(20,710,"Research checks · passed / total",[(k+" / "+str(research[k][1]),research[k][0])
    for k in ("tool_selection","status","numbers","citations","coverage","mock_replay")])
text(540,744,"Sentiment · predicted class →",19)
labels = ["Negative","Neutral","Positive"]
for i,(label,row) in enumerate(zip(labels,read("sentiment")["confusion"])):
    text(545,830+i*57,label)
    text(650+i*98,785,label)
    for j,v in enumerate(row[:3]):
        data.append(["True "+label,"Predicted "+labels[j],v])
        svg.append(f'<rect x="{645+j*98}" y="{799+i*57}" width="94" height="52" fill="#19796f" opacity="{.08+v/65}"/>')
        text(680+j*98,830+i*57,v,17,"white" if v>30 else "#173247")
text(20,1050,"Historical M8 only   /   20 s synthetic offers, shared Docker host",22)
# README M8 table. No M14 streaming trial ran.
historical = [(100,"Python",100,.95,130),(100,"Spark",75.7,10.95,1190),
              (500,"Python",454.3,3.62,1975),(500,"Spark",251.4,25.28,8700),
              (1000,"Python",409.9,28.47,11650),(1000,"Spark",787.2,12.43,13300)]
for i,title in enumerate(["Durable events/s","Commit-visible p95 · s","Peak backlog · events"]):
    x = 20+i*333
    text(x,1095,title,19)
    scale = 136/max(row[i+2] for row in historical)
    for j,row in enumerate(historical):
        y = 1140+j*49
        v = row[i+2]
        name = f"{row[0]} {row[1]}"
        data.append(["M8 "+title,name,v])
        text(x,y,name)
        color = "#177b74" if j%2==0 else "#48649c"
        svg.append(f'<rect x="{x+100}" y="{y-12}" width="{scale*v}" height="14" fill="{color}"/>')
        text(x+242,y,v)
svg.append("</svg>")
(out/"charts.svg").write_text("\n".join(svg),encoding="utf8")
with (out/"values.csv").open("x",newline="",encoding="utf8") as f:
    csv.writer(f).writerows([["panel","series","value"],*data])
(out/"summary.json").write_text(json.dumps(dict(run=root.name,commit=read("environment")["commit"],
    mode="offline, synthetic API dependencies, exact local retrieval",
    **{k:read(k) for k in ("research","routes","schedule","sentiment","retrieval","api")}),indent=2))
