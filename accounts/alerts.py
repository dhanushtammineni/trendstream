"""Business alerts on completed UTC hours. A missing observation is never a zero."""
from datetime import UTC, datetime, timedelta
import asyncio
import json
import os

from intelligence import analytics
from intelligence.scope import Principal, principal
from research.data import ResearchData
from research.schemas import Question
from . import metrics
from .models import Alert
from .storage import can_edit, notify

HOUR = timedelta(hours=1)
COMPARISONS = {"growth","deterioration","mention_change","share_change"}


def stats(points,subject):
    rows = [r for r in points if r[2]==subject]
    return dict(mentions=sum(r[3] for r in rows),total=sum(r[3] for r in points),
                positive=sum(r[4] for r in rows),neutral=sum(r[5] for r in rows),negative=sum(r[6] for r in rows))


def measure(rule,now,prior,alerts):
    key = rule.metric
    n, old = now["mentions"],prior["mentions"]
    if n < rule.minimum or key in COMPARISONS and old < rule.minimum:
        return None
    if key=="volume":
        return n
    if key=="anomaly":
        return alerts if alerts else None
    if key=="growth":
        return 100*(n-old)/old if old else None
    if key=="mention_change":
        return n-old
    if key=="share_change":
        if not now["total"] or not prior["total"]:
            return None
        return 100*(n/now["total"]-old/prior["total"])
    scores = []
    for item in ([now] if key=="negative" else [now,prior]):
        classified = sum(item[k] for k in ("positive","neutral","negative"))
        if not classified or classified < rule.minimum or classified < item["mentions"]*rule.coverage:
            return None
        if key=="negative":
            return 100*item["negative"]/classified
        scores.append(100*(item["positive"]-item["negative"])/classified)
    return scores[1]-scores[0]


async def observed(c,scope,revision,lo,end,minimum):
    live, archive = await analytics.sources(c,revision,lo,end)
    # Require the intersection of recorded partition watermarks for alerting.
    bounds = await c.fetchrow("""SELECT max(observed_from),min(observed_through),
        bool_and(observed_from IS NOT NULL AND observed_through IS NOT NULL) FROM bi_live_progress""")
    live.update(observed_from=bounds[0] if bounds[2] else None, observed_through=bounds[1])
    coverage = analytics.coverage(archive,lo,end,scope.recent_from,lo,live)
    if coverage["source_status"]=="incomplete" or lo<scope.effective_at or (
        scope.superseded_at and end>scope.superseded_at
    ):
        return None
    # Check independent source activity, including hours with no matching posts.
    rows = await c.fetch("""
        WITH active AS (
          SELECT p.window_start,
            CASE WHEN $3='all' THEN p.post_count
                 WHEN $3='bluesky' THEN p.post_count-coalesce(sum(s.n),0)
                 ELSE coalesce(sum(s.n) FILTER(WHERE s.source=$3),0) END AS n
          FROM post_counts p LEFT JOIN ts_source_minutes s USING(window_start)
          WHERE p.window_start>=greatest($1::timestamptz,$4) AND p.window_start<$2
          GROUP BY p.window_start,p.post_count
        ), minutes AS (
          SELECT date_trunc('hour',window_start,'UTC') h,count(*) n FROM active WHERE n>0 GROUP BY 1
          UNION ALL SELECT bucket,max(n) FROM ts_history
          WHERE revision=0 AND grain='hour' AND metric='coverage' AND dimension='active_minutes'
            AND bucket>=$1 AND bucket<least($2::timestamptz,$5) AND ($3='all' OR source=$3)
        GROUP BY bucket
        ) SELECT h,max(n) FROM minutes GROUP BY 1
    """,lo,end,scope.query.source,scope.recent_from,scope.sealed_before or lo)
    if len(rows) != (end-lo)//HOUR:
        return None
    fraction = min(r[1] for r in rows)/60
    return fraction if fraction>=minimum else None


async def evaluate(c,pool,rule,end):
    q = Question(**rule.model_dump(include={"project_id","watchlist_id","revision_id","entities","source"}),
                 start=end-rule.hours*HOUR,end=end,question="Evaluate observed mentions")
    data = ResearchData(pool,None)
    scope = await data.resolve(q)
    lo = scope.previous_start if rule.metric in COMPARISONS else q.start
    coverage = await observed(c,scope,data.revision,lo,end,rule.coverage)
    if coverage is None:
        return None
    if lo<scope.recent_from and (not scope.sealed_before or scope.sealed_before<min(scope.recent_from,end)):
        return None
    # Do not interpret expired hourly history as zero.
    if lo < end - timedelta(days=int(os.getenv("HISTORY_DAYS","90"))):
        return None
    current,_ = await data.period(scope,q.start,end,q.source)
    prior = (await data.period(scope,lo,q.start,q.source))[0] if lo<q.start else []
    subject = rule.entities[0]
    n,p = stats(current,subject),stats(prior,subject)
    refs = []
    if rule.metric=="anomaly":
        matches = await c.fetch("""SELECT hour_start,kind FROM bi_anomalies WHERE revision_id=$1
            AND entity_key=$2 AND profile=$3 AND hour_start>=$4 AND hour_start<$5 LIMIT 101""",
            rule.revision_id,subject,analytics.PROFILE+("/"+q.source if q.source!="all" else ""),q.start,end)
        archived = await c.fetch("""SELECT bucket,dimension,n FROM ts_history WHERE revision=$1
            AND grain='hour' AND metric='anomaly' AND split_part(dimension,':',1)=$2
            AND source=$3 AND bucket>=$4 AND bucket<$5 LIMIT 101""",rule.revision_id,subject,q.source,
            q.start,min(scope.sealed_before or q.start,end))
        if len(matches)+len(archived)>100:
            return None
        refs = [dict(hour=r[0].isoformat(),kind=r[1],count=1) for r in matches
                if not scope.sealed_before or r[0]>=scope.sealed_before]
        refs.extend(dict(hour=r[0].isoformat(),kind=r[1],count=r[2]) for r in archived)
    value = measure(rule,n,p,sum(r["count"] for r in refs))
    if value is None:
        return None
    return dict(rule=rule.model_dump(),start=q.start.isoformat(),end=end.isoformat(),observed_from=lo.isoformat(),
                measurement=value,current=n,previous=p,coverage=coverage,alerts=refs,
                evidence={"revision":rule.revision_id,"subject":subject,"source":q.source,"grain":"hour"})


async def process_alert(pool,interval=300,now=None):
    now = now or datetime.now(UTC)
    end = analytics.floor_hour(now-timedelta(minutes=2))
    notices = 0
    async with pool.acquire() as c, c.transaction():
        item = await c.fetchrow("""SELECT * FROM ts_rules WHERE kind='alert' AND enabled AND due<=$1
            ORDER BY due,id FOR UPDATE SKIP LOCKED LIMIT 1""",now)
        if not item:
            return False
        role = await can_edit(c,item["space"],item["creator"])
        outcome = "revoked"
        if role:
            rule = Alert.model_validate_json(item["config"])
            marker = principal.set(Principal(item["creator"],item["space"],role))
            try:
                async with asyncio.timeout(18), c.transaction():
                    data = await evaluate(c,pool,rule,end)
                outcome = "insufficient" if data is None else "normal"
            except Exception:
                data, outcome = None, "error"
            finally:
                principal.reset(marker)
            if data is not None and (data["measurement"]>rule.threshold if rule.operator=="gt"
                                     else data["measurement"]<rule.threshold):
                outcome = "cooldown"
                if not item["cooldown_until"] or now>=item["cooldown_until"]:
                    event = await c.fetchval("""INSERT INTO ts_occurrences(space,rule_id,version,window_end,data)
                        VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING RETURNING id""",
                        item["space"],item["id"],item["version"],end,json.dumps(data))
                    if event:
                        outcome = "triggered"
                        notices = await notify(c,item["space"],occurrence=event)
                        await c.execute("UPDATE ts_rules SET cooldown_until=$1 WHERE id=$2",
                                        now+timedelta(minutes=rule.cooldown),item["id"])
                    else:
                        outcome = "duplicate"
        await c.execute("UPDATE ts_rules SET last_at=$1,last_status=$2,due=$3 WHERE id=$4",
                        now,outcome,now+timedelta(seconds=interval),item["id"])
    metrics.ALERTS.labels(outcome).inc()
    if outcome=="triggered":
        metrics.OCCURRENCES.inc()
        metrics.NOTICES.labels("alert").inc(notices)
    return True
