"""Offline blind review. Prediction and ranking files are read only during scoring."""
import argparse
import hashlib
import json
import os
import shutil
from pathlib import Path

ROOT = Path("data/m14/rw26b")
LABELS = ["negative", "neutral", "positive"]


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def require(ok, message):
    if not ok:
        raise ValueError(message)


def dataset(task):
    path = ROOT / ("review.json" if task == "sentiment" else "pool-v1.json")
    raw = read(path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if task == "sentiment":
        require(len(raw) == 200 and len({x["index"] for x in raw}) == 200, "Unexpected sample")
        return digest, [("", r["text"]) for r in raw], LABELS + ["exclude"]
    queries = Path("m14/queries.txt").read_text().splitlines()
    require([q["query"] for q in raw] == queries and len(queries) == 50, "Query mismatch")
    require(all(10 <= len(q["candidates"]) <= 15 for q in raw), "Candidate count")
    items = [(q["query"], text) for q in raw for text in q["candidates"]]
    return digest, items, ["irrelevant", "relevant"]


def answers(path, digest, size, choices):
    form = read(path)
    values = form["answers"]
    require(form["dataset"] == digest and len(values) == size and
            all(v in choices + [None] for v in values), "Invalid review file")
    return values


def save(path, digest, values):
    require(shutil.disk_usage("C:/").free >= 5_500_000_000, "Insufficient disk headroom")
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(dict(dataset=digest, answers=values)), encoding="utf8")
    os.replace(temp, path)


def classify(truth, predictions):
    require(len(truth) == len(predictions) and all(p in LABELS for p in predictions), "Predictions mismatch")
    matrix = [[0]*3 for _ in LABELS]
    for t, p in zip(truth, predictions):
        if t != "exclude":
            matrix[LABELS.index(t)][LABELS.index(p)] += 1
    n = sum(map(sum, matrix))
    require(n > 0, "No eligible items")
    metrics = {}
    for i, label in enumerate(LABELS):
        tp = matrix[i][i]
        actual, predicted = sum(matrix[i]), sum(row[i] for row in matrix)
        metrics[label] = dict(support=actual, precision=tp/predicted if predicted else 0,
                              recall=tp/actual if actual else 0,
                              f1=2*tp/(actual+predicted) if actual+predicted else 0)
    acc = sum(matrix[i][i] for i in range(3))/n
    macro = sum(x["f1"] for x in metrics.values())/3
    return dict(n=n, excluded=len(truth)-n, order=LABELS, matrix=matrix, classes=metrics,
                accuracy=acc, macro_f1=macro, accuracy_delta_pp=100*(acc-.88),
                macro_f1_delta=macro-.87925)


def retrieval(truth, order, ranks):
    require(len(order) == len(ranks) == 50 and len(truth) == sum(map(len,order)), "Pool size")
    require(all(t in ("relevant","irrelevant") for t in truth), "Unjudged item")
    scores = []
    start = 0
    for i, ids in enumerate(order):
        require(len(ids) == len(set(ids)), "Repeated pool candidate")
        relevant = {doc for j,doc in enumerate(ids) if truth[start+j] == "relevant"}
        start += len(ids)
        ranking = ranks[str(i)]
        require(len(ranking) == len(set(ranking)) == 10 and set(ranking) <= set(ids), "Bad ranking")
        if relevant:
            hits = [j for j, doc in enumerate(ranking, 1) if doc in relevant]
            scores.append((int(bool(hits) and hits[0] <= 5), len(hits)/len(relevant),
                           1/hits[0] if hits else 0))
    require(scores, "No answerable queries")
    hit, recall, mrr = (sum(x)/len(scores) for x in zip(*scores))
    return dict(answerable=len(scores), empty=50-len(scores), hit_at_5=hit, pooled_recall_at_10=recall,
                mrr_at_10=mrr, full_mrr=mrr if all(x[2] for x in scores) else None,
                hit_delta_pp=100*(hit-91/92), single_client_p95_ms=33.07)


def run(task, mode, validated=False):
    digest, items, choices = dataset(task)
    n = len(items)
    folder = ROOT / "human"
    if task == "retrieval":
        folder = folder / "pool-v1"
    paths = {name: folder / f"{task}-{name}.json" for name in ("A", "B", "resolve")}
    def load(name):
        return answers(paths[name], digest, n, choices) if paths[name].exists() else [None]*n
    if mode == "status":
        print(task, n, "decisions per reviewer", {k:n-load(k).count(None) for k in paths})
        return
    targets = list(range(n))
    if mode in ("resolve", "score"):
        left, right = load("A"), load("B")
        require(None not in left + right, "HOLD: two complete independent reviews required")
        targets = [i for i in targets if left[i] != right[i]]
        if mode == "score":
            require(validated, "HOLD: human validation required")
            final = left.copy()
            resolved = load("resolve")
            conflict_hash = hashlib.sha256(json.dumps([left,right]).encode()).hexdigest()
            if targets:
                require(read(paths["resolve"])["dataset"] == digest, "Invalid adjudication")
                require((folder/f"{task}-source.txt").read_text() == conflict_hash, "Reviews changed")
            for i in targets:
                final[i] = resolved[i]
            require(None not in final, "HOLD: adjudication incomplete")
            if task == "sentiment":
                result = classify(final, read(ROOT/"inference/predictions.json"))
            else:
                from m14.review_pool import pool
                ranks = read(ROOT/"ranking.json")
                forms, order = pool(read(ROOT/"relevance.json"), ranks)
                require(forms == read(ROOT/"pool-v1.json"), "Pool or corpus changed")
                result = retrieval(final, order, ranks)
            print(json.dumps(dict(disagreements=len(targets), **result), indent=2))
            return
        if not targets:
            print("No disagreements")
            return
        source = folder/f"{task}-source.txt"
        value = hashlib.sha256(json.dumps([left,right]).encode()).hexdigest()
        if source.exists():
            require(source.read_text() == value, "Reviews changed after adjudication started")
        else:
            source.write_text(value)
    folder.mkdir(parents=True, exist_ok=True)
    display(task, items, choices, targets, load(mode), paths[mode], digest)


def display(task, items, choices, targets, values, path, digest):
    import tkinter as tk
    from tkinter import ttk
    from tkinter.scrolledtext import ScrolledText
    window = tk.Tk()
    window.title("TrendStream   /   Private review   /   "+path.stem)
    window.geometry("860x620")
    frame = ttk.Frame(window, padding=24)
    frame.pack(fill="both", expand=True)
    info = ttk.Label(frame, font=("Segoe UI", 11))
    info.pack(anchor="w")
    prompt = ttk.Label(frame, wraplength=770, font=("Segoe UI", 15, "bold"))
    prompt.pack(anchor="w", pady=14)
    hint = ("Judge the author's overall tone. Use neutral for balanced or factual text. "
            "Exclude unclear, non-English or unreadable items." if task == "sentiment" else
            "Relevant means the document substantively addresses the query. A keyword alone is insufficient.")
    ttk.Label(frame, text=hint, wraplength=760).pack(anchor="w")
    body = ScrolledText(frame, wrap="word", height=10, font=("Segoe UI", 13), padx=16, pady=16)
    body.pack(fill="both", expand=True, pady=18)
    nav = ttk.Frame(frame)
    nav.pack(fill="x")
    pos = next((k for k,i in enumerate(targets) if values[i] is None), 0)
    progress = []
    if task == "retrieval":
        for number, row in enumerate(read(ROOT/"pool-v1.json"), 1):
            size = len(row["candidates"])
            progress.extend(f"Query {number}/50   Document {j+1}/{size}" for j in range(size))
    def show(step=0):
        nonlocal pos
        pos = max(0, min(len(targets)-1, pos+step))
        i = targets[pos]
        q, text = items[i]
        sub = progress[i] if q else f"Example {i+1}/200"
        pending = sum(values[k] is None for k in targets)
        info.configure(text=f"{sub}    |    {pending} left    |    Saved choice: {values[i] or 'pending'}")
        prompt.configure(text=q or "What sentiment does this express?")
        body.configure(state="normal")
        body.delete("1.0", "end")
        body.insert("1.0", text.replace("\0", " "))
        body.configure(state="disabled")
        body.yview_moveto(0)
    def mark(choice):
        values[targets[pos]] = choice
        save(path, digest, values)
        show(1)
    def pending():
        show(next((j-pos for j,k in enumerate(targets) if values[k] is None),0))
    for title, command in [("Back",lambda:show(-1)),("Skip",lambda:show(1)),("First pending",pending)]:
        ttk.Button(nav,text=title,command=command).pack(side="left", padx=3)
    for option in choices:
        ttk.Button(nav,text=option.title(),command=lambda v=option:mark(v)).pack(side="right", padx=3)
    show()
    window.mainloop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("task",choices=["sentiment","retrieval"])
    parser.add_argument("mode",choices=["A","B","resolve","score","status"])
    parser.add_argument("--human-validated",action="store_true")
    args = parser.parse_args()
    run(args.task,args.mode,args.human_validated)
