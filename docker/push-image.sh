#!/usr/bin/env bash
# Publish a single already-built tag. CI bounds this whole process group at 13m.
set -euo pipefail
export LC_ALL=C
ref=${1:?Expected an image reference including its tag}
log=$(mktemp)
trap 'rm -f -- "$log"' EXIT

# A permanent diagnostic takes precedence over other messages in the same attempt.
auth='unauthorized|unauthenticated|authentication (required|failed)|authorization failed|invalid (credentials|token)|incorrect username or password|denied|forbidden|insufficient.scope'
invalid='invalid (image |repository )?(reference|tag|name)|x509:|certificate (verification|verify|validation)|unknown authority'
registry='unknown[ _-]blob|blob[ _-]unknown|too many requests|toomanyrequests|rate limit exceeded|internal server error|bad gateway|service unavailable|gateway timeout'
network='timed out|timeout|deadline exceeded|connection (reset|refused|aborted)|broken pipe|temporary failure|temporarily unavailable|network is unreachable|no route to host|unexpected EOF|: EOF$'

delay=15
for attempt in 1 2 3; do
    echo "Pushing $ref (attempt $attempt/3)"
    # Keep progress visible and preserve Docker's status even when tee succeeds.
    if timeout --foreground --verbose -k 10s 4m docker push "$ref" 2>&1 | tee "$log"; then
        exit 0
    else
        codes=("${PIPESTATUS[@]}")
    fi
    status=${codes[0]}
    if (( codes[1] != 0 )); then
        exit "${codes[1]}"
    fi
    if (( attempt == 3 )) || grep -Eiq -e "$auth" -e "$invalid" -e '(^|[ :])(401|403)([[:space:],.:]|$)' "$log"; then
        exit "$status"
    fi
    # GNU timeout returns 124 when an attempt exceeds its deadline.
    if (( status != 124 )) && ! grep -Eiq -e "$registry" -e "$network" \
        -e '(^|[ :])(408|429|500|502|503|504)([[:space:],.:]|$)' "$log"; then
        exit "$status"
    fi
    echo "Transient push failure (exit $status). Retrying $ref in ${delay}s." >&2
    sleep "$delay"
    delay=$((delay * 2))
done
