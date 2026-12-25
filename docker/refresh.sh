#!/usr/bin/env bash
# Disposable GitHub runner only. Never publish these images to an external registry.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
registry=127.0.0.1:5050
docker run -d --name m14-registry -p "$registry:5000" \
  registry:3@sha256:b16f50434f3fc0f545c4b340b166b0d80f229c027859729bff1407396d006586
curl --fail --retry 8 --retry-connrefused "http://$registry/v2/"
docker compose --env-file docker/ci.env -f docker-compose.yml -f docker/compose.candidates.yml \
  --profile monitoring config --format json | jq '.services | map_values(.image)' > evidence/bases.json
echo '{"services":{}}' > refreshed.tmp
for service in postgres redis kafka grafana monitoring-init; do
  base=$(jq -er --arg s "$service" '.[$s]' evidence/bases.json)
  [[ $base =~ @sha256:[a-f0-9]{64}$ ]]
  docker pull "$base"
  user=$(docker image inspect --format '{{.Config.User}}' "$base")
  case "$service" in
    postgres) update='apt-get update && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends && rm -rf /var/lib/apt/lists/*' ;;
    *) update='apk upgrade --no-cache' ;;
  esac
  tag="$registry/$service:review"
  printf 'FROM %s\nUSER root\nRUN %s\nUSER %s\n' "$base" "$update" "${user:-root}" |
    docker build --pull --no-cache -t "$tag" -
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
