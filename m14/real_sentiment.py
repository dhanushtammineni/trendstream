"""Run inside the existing offline ML image."""
import json,time
from collections import Counter
from datetime import UTC,datetime
from pathlib import Path
from intelligence.sentiment import Classifier,preprocess,LABELS,PROFILE

start=datetime.now(UTC)
model=Classifier()
rows=json.loads(Path('/review.json').read_text())
predictions=[]
t=time.perf_counter()
for i in range(0,len(rows),8):
    scores=model([preprocess(r['text']) for r in rows[i:i+8]])
    predictions.extend(LABELS[s.index(max(s))] for s in scores)
seconds=time.perf_counter()-t
Path('/results/predictions.json').write_text(json.dumps(predictions))
Path('/results/sentiment.json').write_text(json.dumps(dict(start=start,end=datetime.now(UTC),profile=PROFILE,
    inference_seconds=seconds,predictions=Counter(predictions)),default=str,indent=2))
