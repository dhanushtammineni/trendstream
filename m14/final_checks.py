"""Read-only follow-up for the isolated rw26b stack. No network providers."""
import asyncio
import json
import re
from collections import Counter
from datetime import datetime, UTC, timedelta
from pathlib import Path
from types import SimpleNamespace

import asyncpg
from dotenv import dotenv_values
from intelligence.scope import Principal, principal
from research.schemas import Report, Question
from research.evidence import statement
from research.graph import investigate
from research.config import Settings
from research.data import ResearchData
from rag.pipeline import ContextSettings, answer, select_context
from semantic.embedding import preprocess

ROOT = Path("data/m14/rw26b")


class Fixture:
    model = "local-fixture"

    def __init__(self, citation):
        self.citation = citation

    async def generate(self, messages):
        return SimpleNamespace(content=json.dumps(dict(status="answered", claims=[
            dict(text="This item mentions Python.", source_ids=[self.citation])
        ])), usage=None, latency_ms=0)


async def main():
    stats = Counter()
    results = dict(start=datetime.now(UTC), checks=stats)
    async with asyncpg.create_pool(host="127.0.0.1", port=15433, user="trendstream",
            database="trendstream", password=dotenv_values()["POSTGRES_PASSWORD"],
            min_size=1, max_size=2, server_settings={"default_transaction_read_only":"on"}) as pool:
        assert await pool.fetchval("select count(*) from processed_events") == 111174
        rows = await pool.fetch("""select r.*,m.role from ts_reports r
            join ts_members m on (m.uid,m.space)=(r.creator,r.space) order by r.id""")
        assert len(rows) == 62
        totals = {}
        for row in rows:
            assert row["generation"] == "deterministic"
            q = Question.model_validate_json(row["query"])
            report = Report.model_validate_json(row["report"])
            scope = report.scope
            assert q.question == report.question == "How many mentions were observed?"
            assert scope.query == q and q.source == "all"
            records = {e.id:e for e in report.evidence}
            assert len(records) == len(report.evidence)
            for finding in report.findings:
                e = records[finding.citation]
                assert e.tool == finding.section == "activity" and e.revision_id == q.revision_id
                assert set(e.entities) == set(q.entities) and e.source == q.source
                assert q.start <= e.start < e.end <= q.end
                assert finding.statement == statement(e, scope)
                n = await pool.fetchval("""select count(*) from bi_matches m join bi_revisions r
                    on m.revision_id=r.id where r.id=$1 and m.entity_key=any($2::text[])
                    and m.occurred_at>=greatest(r.effective_at,$3::timestamptz)
                    and m.occurred_at<$4""", e.revision_id, e.entities, e.start, e.end)
                assert n == e.values["mentions"]
                totals[str(e.start)] = n
                stats["verified_citations"] += 1
            stats[report.status] += 1
        results["period_totals"] = sorted(totals.values())
        token = principal.set(Principal(row["creator"],row["space"],row["role"]))
        try:
            for case, change in [
                ("revenue",dict(question="How much revenue was earned?")),
                ("unique",dict(question="How many unique authors contributed?")),
                ("before_revision",dict(end=scope.effective_at-timedelta(seconds=1)))]:
                query = Question.model_validate({**q.model_dump(),**change})
                res = await investigate(query, ResearchData(pool,None),Settings(enabled=True))
                results[case] = [res.status,len(res.findings),len(res.execution.failures)]
        finally:
            principal.reset(token)
        docs = json.loads((ROOT/"private.json").read_text())
        ranks = json.loads((ROOT/"ranking.json").read_text())
        stored = {r["event_id"]:r for r in await pool.fetch(
            "select event_id,post_text,occurred_at,source_url from semantic_embeddings")}
        assert len(stored) == len(docs) == 410
        for rank in ranks.values():
            for index in rank:
                d = docs[index]
                item = stored[d["event_id"]]
                assert item["post_text"] == preprocess(d["text"])
                assert item["occurred_at"] == datetime.fromisoformat(d["event_time"])
                assert item["source_url"] == d["source_url"]
                stats["verified_rank_links"] += 1
        probe = [stored[docs[i]["event_id"]] for i in ranks["6"]
                 if re.search(r"\bpython\b",docs[i]["text"],re.I)]
        stats["python_term_hits_in_top_ten"] = len(probe)
        sources, evidence = select_context(probe,ContextSettings(),ranked=False)
        assert sources and re.search(r"\bpython\b",evidence[0]["post_text"],re.I)
        for case, provider, context in [
            ("term_fixture",Fixture("S1"),True),("bad_reference",Fixture("S999"),True),
            ("no_context",Fixture("S1"),False),("disabled",None,True)]:
            response = await answer("Does the item mention Python?",sources if context else [],
                                    evidence if context else [],provider)
            results[case] = response.status
    results["end"] = datetime.now(UTC)
    print(json.dumps(results,default=str,indent=2))


if __name__ == "__main__":
    asyncio.run(main())
