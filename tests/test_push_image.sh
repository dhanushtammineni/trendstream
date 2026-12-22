#!/usr/bin/env bash
# No daemon or registry required. Exercise the same per-tag invocation as CI.
set -euo pipefail
helper=$PWD/docker/push-image.sh
bash -n "$helper"
grep -Fq 'timeout -k 10s 13m bash docker/push-image.sh "$image:$tag" || exit "$?"' .github/workflows/ci.yml
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
real_timeout=$(command -v timeout)
export real_timeout PATH="$work:$PATH"

cat >docker <<'EOF'
#!/usr/bin/env bash
set -eu
[[ $# == 2 && $1 == push ]] || exit 91
echo "$2" >>calls
n=$(wc -l <calls)
reply=$(sed -n "${n}p" replies)
case "$reply" in
    ok) exit 0 ;;
    hang) exec /bin/sleep 30 ;;
    '') exit 92 ;;
    *) echo "$reply" >&2; exit 42 ;;
esac
EOF
cat >sleep <<'EOF'
#!/usr/bin/env bash
echo "$1" >>delays
EOF
cat >timeout <<'EOF'
#!/usr/bin/env bash
# Keep the real signal and exit semantics with a short test deadline.
[[ "$*" == '--foreground --verbose -k 10s 4m docker push '* ]] || exit 93
shift 5
exec "$real_timeout" --foreground --verbose -k 1s 1s "$@"
EOF
chmod +x docker sleep timeout

publish() {
    local ref
    for ref in "$@"; do
        "$real_timeout" -k 10s 13m bash "$helper" "$ref" || return "$?"
    done
}

check() {
    local name=$1 expected_status=$2 expected_delays=$3 status=0
    shift 3
    : >calls
    : >delays
    publish "$@" >log 2>&1 || status=$?
    if [[ $status != "$expected_status" || $(paste -sd, delays) != "$expected_delays" ]] ||
       ! diff -u expected calls; then
        echo "FAIL $name (exit $status)" >&2
        cat log delays >&2
        exit 1
    fi
    echo "PASS $name (exit $status)"
}

ref=ghcr.io/example/trendstream-app:sha-abc
single() {
    local name=$1 status=$2 waits=$3
    shift 3
    printf '%s\n' "$@" >replies
    : >expected
    for _ in "$@"; do echo "$ref" >>expected; done
    check "$name" "$status" "$waits" "$ref"
}

single immediate 0 '' ok
single unknown-blob 0 15 'unknown blob' ok
single persistent-blob 42 15,30 'unknown blob' 'unknown blob' 'unknown blob'
for code in 429 500 502 503 504; do
    single "http-$code" 0 15 "unexpected status from PUT request: HTTP/1.1 $code" ok
done
single reset 0 15 'read: connection reset by peer' ok
single network-timeout 0 15 'dial tcp: i/o timeout' ok
single deadline 0 15 hang ok
single exhaustion 42 15,30 'temporary failure in name resolution' 'blob unknown' 'context deadline exceeded'
single credentials 42 '' 'unauthorized: authentication required'
single permission 42 '' 'denied: permission_denied: write_package'
single forbidden 42 '' 'unexpected status: 403 Forbidden'
single invalid 42 '' 'invalid reference format'
single certificate 42 '' 'x509: certificate signed by unknown authority'
single mixed 42 '' 'unknown blob: denied: permission denied'
single unclassified 42 '' 'unexpected docker failure'

refs=()
for image in app archive ml dbt spark; do
    refs+=("ghcr.io/example/trendstream-$image:sha-abc" "ghcr.io/example/trendstream-$image:v1.2.3")
done
printf '%s\n' ok 'unknown blob' ok ok ok ok ok ok ok ok ok >replies
printf '%s\n' "${refs[0]}" "${refs[1]}" "${refs[@]:1}" >expected
check multiple-tags 0 15 "${refs[@]}"

printf '%s\n' ok 'unknown blob' 'unknown blob' 'unknown blob' >replies
printf '%s\n' "${refs[0]}" "${refs[1]}" "${refs[1]}" "${refs[1]}" >expected
check stop-on-failure 42 15,30 "${refs[@]}"
