# Build only on the hosted refresh runner. Keep the pgvector parent and entrypoint.
ARG BASE
FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS helper
# Upstream gosu 1.20. Pin source and compiler separately from Debian packages.
ADD https://github.com/tianon/gosu.git#29b939aa5bd4dc588af765b8248f6e39150d2565 /src
WORKDIR /src
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -mod=readonly -trimpath -o /gosu .

FROM ${BASE}
USER root
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*
COPY --from=helper --chmod=0755 /gosu /usr/local/bin/gosu
RUN test "$(gosu postgres id -un)" = postgres && postgres --version | grep -F ' 16.'
