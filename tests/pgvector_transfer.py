"""Verify a logical PostgreSQL 16 transfer with throwaway synthetic databases."""
import os
import secrets
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

SOURCE = "pgvector/pgvector:0.8.7-pg16-trixie@sha256:c28c0b700f3f1b5eec14082b31ad6e7c8a566d14386323609c615315e7c0ffc8"
TARGET = "dhi.io/pgvector:0.8.7-pg16-debian13@sha256:a7211c2fa0b0a902e8f57c74b615588f9e5ebccc3612145a6a4796cc1a59a777"


def docker(*args, data=None):
    return subprocess.check_output(["docker", *args], input=data, timeout=150)


def database(stack, ref, mount):
    cid = subprocess.check_output(
        ["docker", "run", "--rm", "--network", "none", "-d", "--tmpfs", mount,
         "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_USER=trendstream", ref],
        env={**os.environ, "POSTGRES_PASSWORD": secrets.token_hex(32)}, text=True, timeout=150,
    ).strip()
    stack.callback(docker, "stop", cid)
    for _ in range(60):
        ready = docker("exec", cid, "sh", "-c", "pg_isready -h 127.0.0.1 -U trendstream || true")
        if b"accepting connections" in ready:
            return cid
        time.sleep(1)
    raise RuntimeError("PostgreSQL readiness timed out")


def sql(cid, query):
    return docker("exec", "-i", cid, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                  "-U", "trendstream", data=query.encode()).decode().strip()


def main():
    # Fail on pin drift instead of testing a different database from the trial.
    for ref, filename in ((SOURCE, "docker/compose.candidates.yml"), (TARGET, "docker/compose.hardened.yml")):
        assert f"    image: {ref}" in Path(filename).read_text().splitlines()
    with ExitStack() as stack:
        source = database(stack, SOURCE, "/var/lib/postgresql/data:rw,size=384m")
        target = database(stack, TARGET, "/var/lib/postgresql/16/data:rw,size=384m,uid=70,gid=70,mode=0700")
        for cid in (source, target):
            print(sql(cid, "SELECT version(), datcollate, datctype FROM pg_database WHERE datname=current_database()"))
        for path in ("sql/init.sql", "sql/migrations/001_semantic.sql"):
            sql(source, Path(path).read_text(encoding="utf-8"))
        sql(source, """
            INSERT INTO processed_events(event_id,event_minute) VALUES ('test:fixture',date_trunc('minute',now()));
            INSERT INTO active_users VALUES (now(),'fixture');
            INSERT INTO post_counts VALUES (now(),1);
            INSERT INTO semantic_embeddings(model_key,event_id,post_text,occurred_at,model_name,
                model_revision,model_config,embedding) VALUES
                ('test','fixture','synthetic',now(),'test','1','{}',array_fill(1::real,ARRAY[384])::vector);
        """)
        dump = docker("exec", source, "pg_dump", "-U", "trendstream", "-Fc", "trendstream")
        docker("exec", "-i", target, "pg_restore", "--exit-on-error", "--single-transaction",
               "-U", "trendstream", "-d", "trendstream", data=dump)
        query = """
            SELECT current_setting('server_version_num')::int / 10000, extversion,
                (SELECT count(*) FROM processed_events), (SELECT count(*) FROM active_users),
                (SELECT sum(post_count) FROM post_counts),
                (SELECT event_id FROM semantic_embeddings ORDER BY
                    embedding <=> array_fill(1::real,ARRAY[384])::vector LIMIT 1),
                (SELECT indisvalid AND indisready FROM pg_index
                    WHERE indexrelid='semantic_embeddings_cosine'::regclass)
            FROM pg_extension WHERE extname='vector';
        """
        assert sql(source, query) == sql(target, query) == "16|0.8.7|1|1|1|fixture|t"
        print("Synthetic logical restore and vector lookup passed")


if __name__ == "__main__":
    main()
