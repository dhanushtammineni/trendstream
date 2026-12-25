#!/usr/bin/env bash
# Run the real startup path in a subshell with no Docker, network or delays.
set -euo pipefail
helper=$PWD/docker/refresh.sh
bash -n "$helper"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
mkdir evidence
export GITHUB_ACTIONS=true RUNNER_ENVIRONMENT=github-hosted

docker() {
  echo "$*" >>calls
  case "$1" in
    run) return 0 ;;
    compose) return 42 ;; # Stop at the first operation after readiness.
    inspect|logs) echo "diagnostic $1"; return "$diagnostic_rc" ;;
    *) exit 91 ;;
  esac
}
jq() { cat; }
timeout() {
  [[ "$1 $2 $3" == "-k 1s 5s" ]] || exit 92
  shift 3
  "$@"
}
sleep() { echo "$*" >>delays; }
curl() {
  echo "$*" >>probes
  local n reply
  n=$(wc -l <probes)
  reply=$(sed -n "${n}p" replies)
  case "$reply" in
    reset) echo 000; return 56 ;;
    refused) echo 000; return 7 ;;
    timeout) echo 000; return 28 ;;
    *) echo "$reply" ;;
  esac
}

check() {
  local name=$1 expected=$2 count=$3 diagnostic_rc=$4 result=0
  shift 4
  printf '%s\n' "$@" >replies
  : >calls; : >probes; : >delays
  echo "Testing $name"
  set +e
  ( source "$helper" ) >log 2>&1
  result=$?
  set -e
  [[ $result == "$expected" && $(wc -l <probes) -eq $count ]]
  [[ $(wc -l <delays) -eq $((count - 1)) ]]
  if grep -vx 1 delays; then exit 93; fi
  grep -q '^run -d --name m14-registry -p 127.0.0.1:5050:5000 registry:3@sha256:' calls
  while read -r probe; do
    [[ $probe == *"--connect-timeout 1 --max-time 2 "* && $probe == *" http://127.0.0.1:5050/v2/" ]]
  done <probes
  if [[ $expected == 42 ]]; then
    [[ $(wc -l <calls) -eq 2 ]]
    grep -q '^compose ' calls
  else
    [[ $(wc -l <calls) -eq 3 ]]
    grep -Fxq 'inspect --format {{json .State}} m14-registry' calls
    grep -Fxq 'logs --tail 100 m14-registry' calls
    grep -q 'diagnostic inspect' log
    grep -q 'diagnostic logs' log
  fi
}
check immediate 42 1 0 200
check recovery 42 5 0 reset refused timeout 503 200
resets=(); redirects=()
for i in {1..15}; do resets+=(reset); redirects+=(302); done
check final-attempt 42 15 0 "${resets[@]:0:14}" 200
check exhausted 1 15 0 "${resets[@]}"
check redirect-and-diagnostic-errors 1 15 1 "${redirects[@]}"
