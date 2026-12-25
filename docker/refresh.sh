#!/usr/bin/env bash
# Disposable GitHub runner only. Never publish these images to an external registry.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
registry=127.0.0.1:5050
docker run -d --name m14-registry -p "$registry:5000" \
  registry:3@sha256:b16f50434f3fc0f545c4b340b166b0d80f229c027859729bff1407396d006586
wait_for_registry() {
  local attempt status rc
  # Docker can accept the TCP connection before the registry can serve /v2/.
  for ((attempt = 1; attempt <= 15; attempt++)); do
    rc=0
    status=$(curl --silent --show-error --noproxy '*' --connect-timeout 1 --max-time 2 \
      --output /dev/null --write-out '%{http_code}' "http://$registry/v2/") || rc=$?
    if [[ $rc == 0 && $status == 200 ]]; then
      return 0
    fi
    echo "Registry probe $attempt/15 failed (curl $rc, HTTP $status)" >&2
    if ((attempt < 15)); then sleep 1; fi
  done

  echo "Registry did not become ready" >&2
  timeout -k 1s 5s docker inspect --format '{{json .State}}' m14-registry >&2 || true
  timeout -k 1s 5s docker logs --tail 100 m14-registry >&2 || true
  return 1
}
wait_for_registry
overrides=()
services=(postgres redis kafka grafana monitoring-init)
if [[ ${1:-} == --hardened ]]; then
  overrides=(-f docker/compose.hardened.yml)
  # The trial pulls the pinned pgvector and Grafana images directly.
  services=(redis kafka monitoring-init)
fi
docker compose --env-file docker/ci.env -f docker-compose.yml -f docker/compose.candidates.yml \
  "${overrides[@]}" --profile monitoring config --format json | jq '.services | map_values(.image)' > evidence/bases.json
echo '{"services":{}}' > refreshed.tmp
for service in "${services[@]}"; do
  base=$(jq -er --arg s "$service" '.[$s]' evidence/bases.json)
  [[ $base =~ @sha256:[a-f0-9]{64}$ ]]
  docker pull "$base"
  user=$(docker image inspect --format '{{.Config.User}}' "$base")
  tag="$registry/$service:review"
  if [[ $service == postgres ]]; then
    docker build --pull --no-cache --build-arg BASE="$base" -t "$tag" - < docker/postgres.Dockerfile
  else
    printf 'FROM %s\nUSER root\nRUN apk upgrade --no-cache\nUSER %s\n' "$base" "${user:-root}" |
      docker build --pull --no-cache -t "$tag" -
  fi
  docker push "$tag"
  digest=$(curl -fsSI -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' \
    "http://$registry/v2/$service/manifests/review" | awk 'tolower($1) == "docker-content-digest:" {print $2}' | tr -d '\r')
  ref="$registry/$service@$digest"
  [[ $ref == "$registry/$service@"* && $ref =~ @sha256:[a-f0-9]{64}$ ]]
  docker pull "$ref"
  jq --arg s "$service" --arg ref "$ref" '.services[$s].image = $ref |
    if $s == "kafka" then .services["kafka-init"].image = $ref else . end' refreshed.tmp > next.tmp
  mv next.tmp refreshed.tmp
done
mv refreshed.tmp evidence/refreshed.json
