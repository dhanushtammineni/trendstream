#!/bin/sh
# Docker bounds the whole process group, including Maven and backoff sleeps.
set -eu

attempt=1
delay=15
while :; do
    echo "Resolving Spark Kafka connector (attempt $attempt/3)"
    # -U rechecks cached transfer failures. -C requires valid repository checksums.
    # Let this loop own retries instead of multiplying them inside Resolver.
    # Keep the fully qualified goal in sync with pom.xml.
    if mvn -B -ntp -e -C -U -Dstyle.color=never \
        -Daether.connector.http.retryHandler.count=0 -Daether.connector.requestTimeout=60000 \
        org.apache.maven.plugins:maven-dependency-plugin:3.9.0:copy-dependencies \
        -DincludeScope=runtime -DoutputDirectory=/connector >maven.log 2>&1; then
        cat maven.log
        exit 0
    else
        status=$?
    fi
    cat maven.log >&2
    # Never retry integrity or certificate failures, even if another transfer timed out.
    if [ "$attempt" -ge 3 ] ||
        grep -Eiq 'checksum|PKIX|SSLHandshakeException|certificate validation' maven.log ||
        ! grep -Eiq '(status code[: ]+|HTTP(/[0-9.]+)?[ :]+)(408|429|500|502|503|504)([^0-9]|$)|too many requests|timed out|SocketTimeoutException|connection (reset|refused)|temporary failure in name resolution|network is unreachable' maven.log; then
        exit "$status"
    fi
    echo "Transient Maven transfer failure. Retrying in ${delay}s." >&2
    sleep "$delay"
    delay=$((delay * 2))
    attempt=$((attempt + 1))
done
