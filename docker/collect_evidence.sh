#!/usr/bin/env bash
# Hosted runner only. Never pass the Docker socket or repository to the scanner.
set -euo pipefail
group=$1
failed=0
if [[ $group == core ]]; then
  for target in app archive ml dbt; do
    printf '%s\ttrendstream-%s:local\n' "$target" "$target"
  done > evidence/images.tsv
else
  docker compose --env-file docker/ci.env --profile monitoring --profile semantic \
    --profile intelligence --profile dbt config --format json |
    jq -r '.services | to_entries[] | select(.value.build == null) | [.key,.value.image] | @tsv' > evidence/images.tsv
fi
test -s evidence/images.tsv
scanner=$(PYTHONPATH=docker python -c 'from verify_images import SCANNER; print(SCANNER)')
flags=(--rm --read-only --cap-drop ALL --security-opt no-new-privileges --entrypoint python)
offline=("${flags[@]}" --network none --tmpfs /tmp:rw,nosuid,nodev,size=256m)
while read -r name ref; do
  if [[ $group == infrastructure ]] && ! docker image inspect "$ref" >/dev/null 2>&1; then
    docker pull "$ref" || { failed=1; continue; }
  fi
  id=$(docker image inspect --format '{{.Id}}' "$ref") || { failed=1; continue; }
  echo "$id" > "evidence/$name.id"
  docker image inspect "$id" | jq '.[0] | {Id,RepoDigests,Created,Os,Architecture,Size,RootFS,user:.Config.User}' > "evidence/$name.build.json"
  if [[ $group == infrastructure ]]; then
    if [[ $ref == *@sha256:* ]]; then
      jq -e --arg digest "${ref##*@}" '.Os == "linux" and .Architecture == "amd64" and
        any(.RepoDigests[]; endswith("@" + $digest))' "evidence/$name.build.json" >/dev/null || failed=1
    fi
    jq -e '.RepoDigests | length > 0' "evidence/$name.build.json" >/dev/null || failed=1
    continue
  fi
  docker run "${offline[@]}" -i --user 0 "$id" -B - < docker/core_inventory.py > "evidence/$name.inventory.json" || failed=1
  case "$name" in
    app) module=fastapi ;;
    archive) module=pyarrow.parquet ;;
    ml) module=torch ;;
    dbt) module=dbt.adapters.duckdb ;;
  esac
  if docker run "${offline[@]}" "$id" -B -c '
import os, sys
assert os.getuid() == 10001 and os.statvfs("/").f_flag & os.ST_RDONLY
status = dict(line.split(":", 1) for line in open("/proc/self/status"))
assert int(status["NoNewPrivs"]) == 1 and int(status["CapEff"], 16) == 0
__import__(sys.argv[1])' "$module"; then
    echo passed > "evidence/$name.hardening"
  else
    echo failed > "evidence/$name.hardening"
    failed=1
  fi
done < evidence/images.tsv

if [[ $group == core && -s evidence/ml.id ]]; then
  id=$(cat evidence/ml.id)
  weights=$(mktemp -d)
  sudo chown 10001:10001 "$weights"
  # Download only the application's pinned public revision on the temporary hosted runner.
  if timeout 8m docker run "${flags[@]}" --tmpfs /tmp -v "$weights:/weights" \
      -e HF_HOME=/weights -e EMBEDDING_CACHE_PATH=/weights "$id" -B -c \
      'from intelligence.sentiment import Classifier; Classifier(download=True)'; then
    if docker run "${offline[@]}" -v "$weights:/weights:ro" -e HF_HOME=/weights \
        -e EMBEDDING_CACHE_PATH=/weights -e HF_HUB_OFFLINE=1 "$id" -B -c '
import asyncio, json
from intelligence.sentiment import Classifier, PROFILE, classify
posts = [{"body": text, "language": "en"} for text in ("I loved this!", "I hated this!", "It is Tuesday.")]
rows = asyncio.run(classify(posts, Classifier(), {}))
assert len(rows) == 3 and all(row[1] == "classified" for row in rows)
print(json.dumps({"profile": PROFILE, "results": [r[1:] for r in rows]}))' > evidence/sentiment.json; then
      echo passed > evidence/inference
    else
      echo failed > evidence/inference
      failed=1
    fi
  else
    echo "model preparation failed or timed out" > evidence/inference
    failed=1
  fi
fi

docker pull "$scanner"
docker image inspect --format '{{json .RepoDigests}}' "$scanner" > evidence/scanner.json
while read -r name ref; do
  [[ -s evidence/$name.id ]] || { failed=1; continue; }
  docker image save "$(cat "evidence/$name.id")" > image.tar || { failed=1; continue; }
  scan=(docker run --rm --user "$(id -u):$(id -g)" -e HOME=/cache
    -v "$PWD/image.tar:/image.tar:ro" -v "$PWD/cache:/cache" "$scanner" image
    --input /image.tar --cache-dir /cache --timeout 10m --scanners vuln --pkg-types os,library)
  "${scan[@]}" --list-all-pkgs --format json > "evidence/$name.trivy.json" || failed=1
  "${scan[@]}" --format cyclonedx > "evidence/$name.cdx.json" || failed=1
  jq -e '.Results != null and ([.Results[]?.Vulnerabilities[]? |
    select(.Severity == "HIGH" or .Severity == "CRITICAL")] | length == 0)' \
    "evidence/$name.trivy.json" >/dev/null || failed=1
  jq -e '.bomFormat == "CycloneDX" and (.components | length > 0)' "evidence/$name.cdx.json" >/dev/null || failed=1
  if [[ $name == monitoring-init ]]; then
    jq -e --arg id "$(cat evidence/monitoring-init.id)" '
      .ArtifactID == $id and .Metadata.OS.Family == "alpine" and
      any(.Results[]?; .Class == "os-pkgs" and .Type == "alpine" and
        any(.Packages[]?; .Name == "busybox" and (.Version | length > 0)))' \
      evidence/monitoring-init.trivy.json >/dev/null || failed=1
    jq -e 'any(.components[]?; .name == "busybox" and (.version | length > 0))' \
      evidence/monitoring-init.cdx.json >/dev/null || failed=1
  fi
done < evidence/images.tsv
exit "$failed"
