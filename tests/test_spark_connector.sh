#!/bin/sh
# Exercise the real resolver without network access, Maven or actual backoff.
set -eu
resolver="$PWD/spark_streaming/resolve-connector.sh"
grep -Fq 'timeout -k 10s 300s sh resolve-connector.sh' spark_streaming/Dockerfile
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
export PATH="$work:$PATH"

cat >mvn <<'EOF'
#!/bin/sh
set -eu
echo "$*" >>calls
case " $* " in
    *" -C -U "*" -Daether.connector.http.retryHandler.count=0 "*" org.apache.maven.plugins:maven-dependency-plugin:3.9.0:copy-dependencies "*" -DoutputDirectory=/connector "*) ;;
    *) exit 90 ;;
esac
case "$scenario" in
    success) exit 0 ;;
    recovered) [ "$(wc -l <calls)" -lt 2 ] || exit 0 ;;
    third)
        [ "$(wc -l <calls)" -lt 3 ] || exit 0
        echo 'Could not transfer artifact: HTTP 503 Service Unavailable' >&2
        exit 42 ;;
    checksum) echo 'Checksum validation failed' >&2 ;;
    tls) echo 'PKIX path building failed' >&2 ;;
    missing) echo 'status code: 404, Not Found' >&2; exit 42 ;;
    hung) exec /bin/sleep 30 ;;
    persistent) ;;
    *) exit 91 ;;
esac
echo 'Plugin resolution failed: status code: 429, reason phrase: Too Many Requests (429)' >&2
exit 42
EOF
cat >sleep <<'EOF'
#!/bin/sh
echo "$1" >>delays
EOF
chmod +x mvn sleep

check() {
    export scenario="$1"
    : >calls
    : >delays
    status=0
    timeout -k 1s 2s sh "$resolver" >output 2>&1 || status=$?
    if [ "$status" -ne "$2" ] || [ "$(wc -l <calls)" -ne "$3" ] ||
        [ "$(paste -sd, delays)" != "$4" ]; then
        echo "Unexpected $scenario result (exit $status)" >&2
        cat calls delays output >&2
        exit 1
    fi
    echo "PASS $scenario (exit $status, $3 attempts)"
}

check success    0   1 ''
check recovered  0   2 '15'
check third      0   3 '15,30'
check persistent 42  3 '15,30'
check missing    42  1 ''
check checksum   42  1 ''
check tls        42  1 ''
check hung       124 1 ''
