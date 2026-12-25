"""Validate the Azure Compose contract with synthetic values, without starting services."""
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMMAND = ["docker", "compose", "--env-file", "docker/azure.env.example",
           "-f", "docker-compose.yml", "-f", "docker/compose.azure.yml", "config"]
TARGETS = {
    "app": ["migrate", "processor", "ingestor"], "ml": ["dashboard"],
    "archive": ["archive"], "postgres": ["postgres"], "redis": ["redis"],
    "kafka": ["kafka", "kafka-init"],
}


def main():
    env = {k: os.environ[k] for k in ("PATH", "HOME", "USERPROFILE", "SYSTEMROOT", "TEMP", "TMP")
           if k in os.environ}
    env.update(POSTGRES_PASSWORD="synthetic", AUTH_ORIGIN="https://trends.example.org")
    pins = {target.upper() + "_SHA256": str(i) * 64 for i, target in enumerate(TARGETS, 1)}
    env.update(pins)
    config = json.loads(subprocess.check_output([*COMMAND, "--format", "json"], cwd=ROOT, env=env))
    services = config["services"]
    assert set(services) == {s for group in TARGETS.values() for s in group}
    for target, names in TARGETS.items():
        for name in names:
            s = services[name]
            assert not s.get("build") and s["image"].endswith(
                f"-{target}@sha256:" + pins[target.upper() + "_SHA256"]), name
            if name != "dashboard":
                assert not s.get("ports"), name
            if target in {"app", "ml", "archive"}:
                assert s["read_only"] and "ALL" in s["cap_drop"]
                assert "no-new-privileges:true" in s["security_opt"]
    for network, members in {
        "database": {"postgres", "migrate", "processor", "dashboard"},
        "cache": {"redis", "dashboard"},
        "stream": {"kafka", "kafka-init", "archive", "processor", "ingestor"},
        "edge": {"dashboard"}, "intake": {"ingestor"},
    }.items():
        assert {n for n, s in services.items() if network in s["networks"]} == members
        if network in {"database", "cache", "stream"}:
            assert config["networks"][network]["internal"]
    assert len(config["networks"]) == 5
    dashboard = services["dashboard"]
    assert len(dashboard["ports"]) == 1
    port = dashboard["ports"][0]
    assert port["host_ip"] == "127.0.0.1" and str(port["published"]) == "8000"
    settings = dashboard["environment"]
    assert settings["AUTH_MODE"] == "production" and settings["AUTH_ORIGIN"] == env["AUTH_ORIGIN"]
    assert settings["FORWARDED_ALLOW_IPS"] == config["networks"]["edge"]["ipam"]["config"][0]["gateway"]
    assert settings["PUBLIC_REGISTRATION"] == settings["RESEARCH_PROVIDER"] == "0"
    assert not settings["RAG_LLM_API_KEY"] and not settings["RAG_LLM_BASE_URL"]
    assert services["processor"]["environment"]["ANALYTICS_PROCESSOR"] == "python"
    for name, target in (("postgres", "/var/lib/postgresql/data"), ("kafka", "/var/lib/kafka/data")):
        volume = name + "_data"
        assert config["volumes"][volume]["name"] == "trendstream_" + volume
        assert any(v["target"] == target and v["source"] == volume and v["type"] == "volume"
                   for v in services[name]["volumes"])
    for name, target in (("archive", "/app/data/raw"), ("ingestor", "/app/checkpoints"),
                         ("dashboard", "/app/model-cache/hub")):
        assert any(v["target"] == target and v["type"] == "bind" and "/srv/trendstream/" in
                   v["source"].replace(chr(92), "/") for v in services[name]["volumes"])
    for key in (*pins, "AUTH_ORIGIN", "POSTGRES_PASSWORD"):
        result = subprocess.run([*COMMAND, "--quiet"], env={**env, key: ""}, cwd=ROOT,
                                capture_output=True)
        assert result.returncode and key.encode() in result.stderr, key
    print("Azure configuration checks passed")


if __name__ == "__main__":
    main()
