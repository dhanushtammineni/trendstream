"""Create a blinded pool locally from saved rankings and BM25. No model calls."""
from collections import Counter
import json
import math
import random
import re
import shutil

from m14.human_review import ROOT, read, require

STOP = set("a an the and or in of for to with on at from by is about how".split())


def terms(text):
    return Counter(t for t in re.findall(r"\w+", text.casefold()) if t not in STOP)


def pool(raw, ranks):
    docs = {d["index"]:d["text"] for d in raw["documents"]}
    require(len(raw["documents"]) == 410 and set(docs) == set(range(410)), "Document mismatch")
    queries = [q["query"] for q in raw["queries"]]
    require(len(set(queries)) == len(queries) == len(ranks) == 50, "Query mismatch")
    words = {i:terms(text) for i,text in docs.items()}
    df = Counter(t for counts in words.values() for t in counts)
    mean = sum(c.total() for c in words.values()) / len(words)
    rng = random.Random(26)
    order, forms = [], []
    for i, q in enumerate(queries):
        query = terms(q)
        def score(index):
            c = words[index]
            norm = 1.2 * (.25 + .75*c.total()/mean)
            return sum(math.log(1+(len(words)-df[t]+.5)/(df[t]+.5))*c[t]*2.2/(c[t]+norm)
                       for t in query if c[t])
        lexical = sorted(((score(j),j) for j in docs), key=lambda x:(-x[0], x[1]))[:5]
        semantic = ranks[str(i)]
        require(len(semantic) == len(set(semantic)) == 10 and set(semantic) <= docs.keys(), "Ranking mismatch")
        ids = sorted(set(semantic) | {j for s,j in lexical if s > 0})
        rng.shuffle(ids)
        order.append(ids)
        forms.append(dict(query=q, candidates=[docs[j] for j in ids]))
    return forms, order


def main():
    require(shutil.disk_usage("C:/").free > 5_500_000_000, "Disk headroom")
    forms, _ = pool(read(ROOT/"relevance.json"), read(ROOT/"ranking.json"))
    dest = ROOT/"pool-v1.json"
    if dest.exists():
        require(read(dest) == forms, "Existing pool differs. Preserve it for review.")
    else:
        with dest.open("x", encoding="utf8") as f:
            json.dump(forms, f)
    sizes = [len(row["candidates"]) for row in forms]
    print(dict(queries=len(forms), decisions=sum(sizes), extra=sum(sizes)-500,
               smallest=min(sizes), largest=max(sizes), sizes=Counter(sizes)))


if __name__ == "__main__":
    main()
