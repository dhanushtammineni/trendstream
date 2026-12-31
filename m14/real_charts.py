"""Render aggregate evidence only. Run from repository root."""
import csv,json,sys
from pathlib import Path
from datetime import datetime
import duckdb
from m14.real_audit import root,out,setup,stamp
setup()
def read(name):
    return json.loads((out/(name+'.json')).read_text())
audit=read('audit')
api=read('api')
verify=read('verification')
ml=read('semantic')
tests=api['tests']+ml['tests']
sql=Path('analytics/models/staging/stg_posts.sql').read_text().split('{% else %}')[1].split('{% endif %}')[0]
sql=sql.replace('../data/raw', (root/'raw').as_posix())
con=duckdb.connect(config={'threads':2,'memory_limit':'384MB','temp_directory':str(root/'temp')})
stage=dict(con.execute('select source,count(*) from ('+sql+') group by source').fetchall())
assert stage==audit['unique']==api['filters']
assert audit['ledger_diff']==audit['offset_diff']==verify['evidence_diff']==0
assert all(verify[k] for k in ('post_counts','language','hashtag','active_users'))
assert sum(verify['intake_minutes'].values())==sum(audit['rows'].values())==audit['end_offset']
assert audit['before']==audit['after'] and audit['replay']==[0,500]
assert len(tests)==21 and all(sum(r['codes'].values())==50 for r in tests)
assert sum(verify['effective_by_source'].values())==api['effective_matches']
assert sum(read('sentiment')['predictions'].values())==200
(out/'stage.json').write_text(json.dumps(dict(utc=stamp(),duckdb=duckdb.__version__,unique=stage),indent=2))
with (out/'performance.csv').open('w',newline='') as f:
    w=csv.writer(f)
    w.writerow(['route','clients','rps','success_rps','p50_ms','p95_ms','p99_ms','success','429','timeout','peak_pool'])
    for row in tests:
        n,*q=row['success_us']
        w.writerow([row['label'],row['clients'],row['rps'],round(row['rps']*n/50,2),*[x/1000 for x in q],n,row['codes'].get('429',0),row['codes'].get('timeout',0),row['peak_used']])
samples=list(csv.DictReader((out/'samples.csv').open()))
start=datetime.fromisoformat(audit['start'])
time=[(datetime.fromisoformat(r['utc'])-start).total_seconds()/60 for r in samples]
svg=['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 960 700" font-family="Arial,sans-serif" fill="#193750"><rect width="960" height="700" fill="#f7fafc"/>']
def label(x,y,value,size=15):
    svg.append(f'<text x="{x}" y="{y}" font-size="{size}">{value}</text>')
label(38,40,'TrendStream   /   26 Dec 2026   ·   60 minutes of live intake',24)
for i,(title,values,color) in enumerate([
        ('Intake per minute',list(verify['intake_minutes'].values()),'#04776b'),
        ('Processor lag',[int(r['processor_lag']) for r in samples],'#aa4a24'),
        ('Archive lag',[int(r['archive_lag']) for r in samples],'#285da8')]):
    y=97+i*143
    label(38,y,title,18)
    label(770,y,'Peak '+str(max(values)))
    x=[j+.5 for j in range(60)] if not i else time
    pts=' '.join(f'{40+14.5*t:.1f},{y+103-v/max(values)*88:.1f}' for t,v in zip(x,values))
    svg.append(f'<path d="M40 {y+103}h870" stroke="#bccedc"/><polyline points="{pts}" stroke="{color}" stroke-width="2" fill="none"/>')
for m in range(0,61,10): label(36+14.5*m,506,str(m)+'m',13)
label(38,550,'Successful requests at 25 clients   /   p95 in milliseconds',19)
for i,r in enumerate(tests[2::3]):
    x=38+i%4*226
    y=590+i//4*62
    v=r['success_us'][2]/1000
    label(x,y,f"{r['label']}   {v:.1f} ms")
    svg.append(f'<rect x="{x}" y="{y+9}" width="{v/2}" height="10" fill="#285da8"/>')
label(716,652,'Research had 4 successes',13)
(out/'charts.svg').write_text(''.join(svg)+'</svg>',encoding='utf8')
