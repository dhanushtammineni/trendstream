"""Guard isolated replay and restrict host mounts to read-only inputs."""
from pathlib import Path
import os,subprocess,time
from m14.stream import check

def main():
    check()
    name="m14-dec23-replay"
    args=["docker","run","--network","m14-dec23_default","--pull","never","--rm","--name",name,
          "-e","M14_GUARDED=dec23","-e","KAFKA_BOOTSTRAP_SERVERS=kafka:29092",
          "-e","DATABASE_URL"]
    for path in ("m14","processor","spark_streaming","intelligence","data/raw"):
        args+=["-v",Path(path).resolve().as_posix()+":/app/"+path+":ro"]
    args+=["trendstream-archive:local","python","-B","-m","m14.replay"]
    proc=subprocess.Popen(args, env=dict(os.environ, DATABASE_URL=os.environ["M14_CONTAINER_DATABASE_URL"]))
    try:
        while proc.poll() is None:
            check()
            time.sleep(1)
        raise SystemExit(proc.returncode)
    finally:
        if proc.poll() is None:
            subprocess.run(["docker","stop",name],check=True)

if __name__=="__main__":
    main()
