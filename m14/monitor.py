"""Check live provisioned dashboards and a synthetic processor counter."""
import asyncio,json,os,secrets,subprocess,time
from pathlib import Path
from datetime import datetime,UTC
import httpx
from spark_streaming.fixtures import namespace,event
from m14.stream import check

async def main():
    check()
    assert os.environ["KAFKA_BOOTSTRAP_SERVERS"]=="127.0.0.1:9092"
    assert "@127.0.0.1:5433/trendstream" in os.environ["DATABASE_URL"]
    password=secrets.token_hex(24)
    folder=Path("data/monitoring/m14-dec23-"+secrets.token_hex(4))
    folder.mkdir()
    env=dict(os.environ,MONITORING_DATA_DIR=folder.resolve().as_posix(),GRAFANA_ADMIN_PASSWORD=password,
        GRAFANA_PORT="13000",PROMETHEUS_PORT="19090",KAFKA_METRICS_TOPIC_PATTERN="^m14mon_.*",
        KAFKA_METRICS_GROUP_PATTERN="^m14mon_.*")
    def compose(*args):
        subprocess.run(["docker","compose","--env-file","data/m14/dec23.env","-p","m14-dec23","--profile","monitoring",*args],
                       env=env,check=True,timeout=100)
    async with namespace("m14mon") as (name,db,producer):
        env.update(ANALYTICS_SCHEMA=name,KAFKA_RAW_TOPIC=name,KAFKA_CONSUMER_GROUP=name)
        try:
            await asyncio.to_thread(compose,"up","-d","--pull","never","--no-build","--no-deps",
                "prometheus","grafana","kafka-exporter","redis-exporter","postgres-exporter","processor")
            for i in range(40):
                await producer.send_and_wait(name,json.dumps(event(i,datetime.now(UTC))).encode())
            async with httpx.AsyncClient(base_url="http://127.0.0.1:13000",auth=("admin",password),trust_env=False) as graf:
                async def query(q):
                    resp=await graf.get("/api/datasources/proxy/uid/trendstream-prometheus/api/v1/query",params={"query":q})
                    return resp.raise_for_status().json()["data"]["result"]
                async with asyncio.timeout(130):
                    while True:
                        check()
                        await asyncio.sleep(5)
                        try:
                            boards=(await graf.get("/api/search?type=dash-db")).raise_for_status().json()
                            up=sorted(r["metric"]["job"] for r in await query("up == 1"))
                            metrics={}
                            for q in ['trendstream_processor_events_total{outcome="processed"}','pg_up','redis_up','kafka_brokers','kafka_consumergroup_lag']:
                                metrics[q]=[float(x["value"][1]) for x in await query(q)]
                            count=await db.fetchval("select count(*) from processed_events")
                            print(len(boards),up,metrics,count,flush=True)
                            if len(boards)==5 and len(up)>=6 and count==40 and list(metrics.values())==[[40],[1],[1],[1],[0]]:
                                break
                        except httpx.HTTPError:
                            continue
                panels=0
                for board in boards:
                    detail=(await graf.get("/api/dashboards/uid/"+board["uid"])).raise_for_status().json()
                    panels+=len(detail["dashboard"]["panels"])
                result=dict(dashboards=len(boards),panels=panels,healthy=up,metrics=metrics,ledger=count)
                with Path("m14/results/live-dec23/monitoring.json").open("x") as f:
                    json.dump(result,f,indent=2)
        finally:
            await asyncio.to_thread(compose,"stop","processor","prometheus","grafana","postgres-exporter","redis-exporter","kafka-exporter")
if __name__=="__main__":
    asyncio.run(main())
