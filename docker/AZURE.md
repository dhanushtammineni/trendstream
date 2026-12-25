# Azure Python release and recovery

**HOLD.** This is the first-deployment runbook. Use only the nine default services in the Azure override. Keep optional profiles off. The VM is a single point of failure.

## Evidence and approval

### Verified baseline and candidate trial

[Run 51765479309](https://github.com/dhanushtammineni/trendstream/actions/runs/51765479309) at `98c129f5b94af61948aacb811f45cc1c2cd40d7f` failed the security gates. The three archive digests, 132 checksums, recorded inputs and 24 build IDs matched. Integration, source filtering, restore, four hardening probes, inventory walks and CPU sentiment inference passed. High / critical rows follow.

| Image | Original M14 | Run 51765479309 |
|---|---:|---:|
| App, archive, ML and dbt, each | 53 / 0 | 53 / 0 |
| PostgreSQL | 185 / 2 | 85 / 1 |
| Kafka including initializer | 89 / 10 | 0 / 0 |
| Redis | 13 / 0 | 0 / 0 |
| Monitoring initializer | unknown | 0 / 0 |
| Grafana | 175 / 12 | 2 / 0 |
| Prometheus | 120 / 5 | 12 / 0 |
| Kafka exporter | 53 / 1 | 13 / 0 |
| PostgreSQL exporter | 53 / 1 | 6 / 0 |
| Redis exporter | 31 / 1 | 0 / 0 |

The PostgreSQL helper rebuild removed the previous Go findings. Trivy provided no fixed versions for the remaining 27 distinct PostgreSQL advisories, including [CVE-2026-6653](https://security-tracker.debian.org/tracker/CVE-2026-6653) in libxml2, or the 16 distinct core advisories. Bookworm previously produced 87 high and two critical OS rows and Debian also lists its libxml2 as vulnerable. Alpine changes libc, wheel support and database collation behavior. Keep PostgreSQL 16, pgvector 0.8.7, CPython 3.11.18, the CPU wheel and pinned dependencies.

### Combined candidate pending verification

[Run 51817043856](https://github.com/dhanushtammineni/trendstream/actions/runs/51817043856) passed transfer, stack integration, hardening and CPU inference. All 79 checksums and 14 image IDs matched. High / critical rows follow.

| Image | Run 51765479309 | Run 51817043856 |
|---|---:|---:|
| Each of four Python targets | 53 / 0 | 136 / 4 |
| PostgreSQL 16.16 with pgvector 0.8.7 | 85 / 1 | 29 / 1 |
| Grafana 12.4.18 | 2 / 0 | 1 / 0 |
| Prometheus 3.17.0 | 12 / 0 | 0 / 0 |
| Kafka exporter 1.12.0 | 13 / 0 | 0 / 0 |
| PostgreSQL exporter 0.21.1 | 6 / 0 | 0 / 0 |
| Kafka, Redis, initializers and Redis exporter | 0 / 0 | 0 / 0 |

Retain the infrastructure pins for testing. The trial reports no fixed versions for PostgreSQL's 18 distinct advisories including the same critical libxml2 issue, or Grafana's [libc6 finding](https://security-tracker.debian.org/tracker/CVE-2026-146838). Keep monitoring and Spark off Azure.

Reject the DHI Python development variant. linux-libc-dev alone accounts for 81 high and all four critical rows per image. The [minimal DHI runtime](https://docs.docker.com/dhi/how-to/use/) lacks apt-get, dpkg-query and locale required by current checks. Both variants include pip 26.3.1 vendor metadata for setuptools 70.3.0. The [setuptools patch](https://github.com/pypa/setuptools/security/advisories/GHSA-5rjg-fvgr-3xxf) landed in 78.1.1. The installed pin is already 84.2.1. Updating that pin cannot fix pip's embedded record. Preserve the complete SBOM and require matching installed and reported versions.

After review dispatch hardened-trial.yml once at the reviewed revision on the default branch. Combine the digest-locked slim Trixie Dockerfile with the tested infrastructure overlay. The hosted job has a 90-minute limit and no publication. Previous runner-local images expired. Verify fresh checksums, IDs, inventory coverage, transfer, integration, inference, hardening and severity results before promotion. Historical counts cannot establish this combination's status. Stop on any failed gate and wait for changed inputs or a corrected test before retrying.

The [pgvector variant](https://github.com/docker-hardened-images/catalog/blob/main/image/pgvector/guides.md) uses UID 70 and /var/lib/postgresql/16/data. Its entrypoint did not execute mounted initialization scripts in the local test. The isolated trial uses its own volume and applies the schema explicitly. The synthetic logical transfer passed with a rebuilt HNSW index, but never point this image at existing data. A production switch requires a separate disk, explicit schema and role migration, comparison of collations and indexes, a verified rollback and a reviewed production override. The deployment override has deliberately not been switched.

Run 51765479309 produced temporary digests for Kafka `sha256:3da892e8fec45ad36608920422b05199bcab37afffcb3d7aee03638f44059080`, Redis `sha256:e1ff59f52133a48b77e36169863b1fef9b9befce11796824ff6ca37605e035dc` and PostgreSQL `sha256:4a140b69e30cf0339037306b6647917fe99fbf8525eb14193f5684b7f1672dce`. These are historical, not pullable release references. Six durable approved manifests remain mandatory.

### Earlier evidence from run 51744337305

[Run 51744337305](https://github.com/dhanushtammineni/trendstream/actions/runs/51744337305) failed at revision `954d0cd150a56733ef80e0e7115b3f83389a992c`. The two relevant archive hashes and all 85 manifest entries matched. The reported high / critical rows were 53 / 0 per app, archive and ML image, 114 / 2 for PostgreSQL and 0 / 0 for Kafka, its initializer and Redis. The original M14 baseline was 185 / 2 for PostgreSQL, 89 / 10 for Kafka and 13 / 0 for Redis. There are no fresh results for this change.

The following runner-local manifest hashes are historical evidence only. The registry at 127.0.0.1:5050 expired with the job. Never use these as VM pull addresses or promote Docker configuration IDs.

| Target | Historical digest |
|---|---|
| Kafka 4.3.2 and initializer | `sha256:5c4f0294959d7c5923566339a62f879ef25db41780ebda9a98afa962fe4979b3` |
| Redis 7.4 | `sha256:9f9bdda7b4489c50dc73a67c565ed2d4f2b01ee0df75af8e8ed0c41a57ce2317` |
| PostgreSQL 16, pgvector 0.8.7 | `sha256:d73c6dd4cd9f7cc58956b5199ea927d092e831e9bfe5a17d47f7b2b126b6af2e` |

- Preserve the pinned Kafka and Redis parents and Alpine refresh. Re-run the manual evidence workflow and PR checks for the reviewed SHA. Require fresh integration, restart, replay, restore, hardening, inventory, SBOM, identity and severity checks. Check both Kafka services resolve to the same digest. The mandatory gates still apply.
- PostgreSQL retains the same [supported major](https://www.postgresql.org/support/versioning/), Trixie libc, extension and data directory. Thirty rows concern Go 1.24.6 in gosu, including critical CVE-2025-68121. The hosted candidate builds [gosu 1.20](https://github.com/tianon/gosu/tree/29b939aa5bd4dc588af765b8248f6e39150d2565) with [Go 1.27.5](https://go.dev/doc/devel/release#go1.27.5) and checks privilege dropping. Confirm the compiler and scan results on the final binary. No improvement is assumed. The other 86 rows lacked a reported fix, including critical [libxml2 CVE-2026-6653](https://security-tracker.debian.org/tracker/CVE-2026-6653). Track Debian fixes. Do not switch the live data directory to musl or pgvector 1.x.
- The official Python 3.11 slim Trixie tag still matches the pinned parent. [CPython 3.11](https://devguide.python.org/versions/) receives security maintenance through October 2027. All 53 rows are OS findings without reported fixed versions. Follow [util-linux](https://security-tracker.debian.org/tracker/source-package/util-linux) and [SQLite](https://security-tracker.debian.org/tracker/source-package/sqlite3). Bookworm regresses the tested distribution and fails the suite check. Alpine requires new musl wheels, including CPU torch. Distroless conflicts with the required package and pip checks. Keep the pinned dependencies and package upgrade step pending a verified replacement.
### Publication requirements

- Require six approved, durable Linux amd64 manifests with matching release evidence. Core CI uses GHCR names ending in -app, -archive and -ml. Existing evidence jobs do not publish the refreshed -postgres, -kafka or -redis artifacts. Arrange authorized publication of the tested bytes and verify the remote manifests against evidence. A rebuild needs a new verification cycle. Stop if any image is unavailable or has unresolved findings.

## Prepare the host after approval

1. Use a patched x86-64 Linux host, Docker Engine, recent Compose with gw_priority and !reset support, Nginx and a trusted certificate. Limit SSH to the admin network. Allow public TCP 443 and HTTP redirect on 80 only. Deny direct dashboard, database, Kafka and Redis access. Ensure the edge subnet 172.30.255.0/28 is unused and does not overlap Azure, VPN or Docker routes. If changed, update the trusted gateway and tests together.
2. Mount the [managed data disk](https://learn.microsoft.com/en-us/azure/virtual-machines/linux/disks-format-mount-data-disks-linux) by UUID at /srv/trendstream before starting Docker. Never format existing storage. Configure persistent Docker volume storage before first use. Make Docker startup depend on the mount. Verify mount identity with `findmnt --mountpoint /srv/trendstream` and `docker info --format '{{.DockerRootDir}}'`. Check space for Kafka, raw archives, WAL, indexes, logs, backups and rollback. Require rotation and capacity alerts. Redis holds disposable snapshots.
3. On a new disk only, create raw, checkpoints and models/hub below that mount with owner 10001:10001 and mode 0750. Preserve existing ownership and files on upgrades. Stage the matching model cache if required. Keep the existing project name and both named volumes. Missing mounts can silently initialize empty state. Check volume mountpoints with `docker volume inspect trendstream_postgres_data trendstream_kafka_data` before an upgrade. Rehearse Kafka upgrades on a clone including KRaft identity, metadata version, topics, group offsets and replay.
4. Check out the approved source and SQL revision. Install docker/azure.env.example outside Git as /etc/trendstream/azure.env with mode 0600 owned by the deployment operator. Set the exact HTTPS origin without a trailing slash or path. Use a new random URL-safe database password of at least 32 random bytes on first boot. On restore use the existing role password. Changing the environment alone does not rotate initialized PostgreSQL credentials. Leave providers, registration and optional profiles disabled. Use a clean shell with no inherited Compose or application overrides, especially CONTAINER_DATABASE_URL.
5. Install docker/azure.nginx.conf in the host Nginx http context, replace every example hostname, install the full certificate chain and protected key at the referenced paths and remove conflicting default servers. Run `sudo nginx -t` before reload. Configure renewal and test reload. This assumes a direct host proxy. [Forwarded headers](https://nginx.org/en/docs/http/ngx_http_proxy_module.html) are overwritten. Uvicorn trusts only the edge bridge gateway. Verify the actual peer before allowing login. Never trust wildcard forwarding. Private stream, database and cache networks are internal. Only the ingestor and dashboard have separate outward-facing bridges.

## Authenticate and pin

Use a dedicated account with package read access, a credential helper and a [GHCR classic token with read:packages](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry). Authorize organization SSO if required. Do not put a token in Compose, shell history, logs or the repository. Run in Bash with tracing off.

```bash
set -euo pipefail
read -rp 'GitHub username: ' user
read -rsp 'GHCR read token: ' token
printf '\n'
printf '%s' "$token" | docker login ghcr.io -u "$user" --password-stdin
unset token
```

Use the approved release manifest to fill the six *_SHA256 entries with lowercase hex only. RELEASE_REPOSITORY is the prefix before the hyphen, e.g. ghcr.io/dhanushtammineni/trendstream. A version tag can locate a manifest but cannot authorize it. Confirm each digest with `docker buildx imagetools inspect`. From the checkout root run the following with no live intake.

```bash
dc() { docker compose --env-file /etc/trendstream/azure.env -f docker-compose.yml -f docker/compose.azure.yml "$@"; }
dc config --quiet
dc config --services
images=$(dc config --images | sort -u)
test "$(wc -l <<<"$images")" -eq 6
while read -r image; do
  [[ $image =~ ^ghcr\.io/.+-(app|archive|ml|postgres|kafka|redis)@sha256:[a-f0-9]{64}$ ]] || exit 1
  docker pull --platform linux/amd64 "$image"
  test "$(docker image inspect -f '{{.Os}}/{{.Architecture}}' "$image")" = linux/amd64
done <<<"$images"
docker logout ghcr.io
```

Compare the six references to the approved record before starting. Expect exactly nine services. Never print the full rendered configuration with credentials.

## Backup, start and rollback

Before upgrading, stop the ingestor gracefully, allow consumers to catch up and stop archive, processor and dashboard. Record committed offsets and the last durable checkpoint privately. Keep the matching image lock, SQL revision and protected environment in the recovery set. With PostgreSQL running, use a private encrypted backup destination outside the application disk.

```bash
umask 077
: "${BACKUP_DIR:?set a new protected directory on mounted backup storage}"
test ! -e "$BACKUP_DIR"
mkdir -m 700 "$BACKUP_DIR"
dc exec -T postgres pg_dump -U trendstream -Fc trendstream > "$BACKUP_DIR/database.dump"
dc exec -T postgres pg_restore --list < "$BACKUP_DIR/database.dump" >/dev/null
(cd "$BACKUP_DIR" && sha256sum database.dump > SHA256SUMS)
```

Stop Kafka, PostgreSQL and Redis cleanly before coordinated disk snapshots. Include both named volumes, archive, checkpoints and required configuration. Copy encrypted backups off-host, verify checksums and restrict access. On a disposable isolated clone with the same role and extension available, verify checksums then restore into a fresh database using [pg_restore](https://www.postgresql.org/docs/16/backup-dump.html). Never run the restore against the serving database.

```bash
# In the isolated recovery project only, with dc bound to its own project and disks.
dc exec -T postgres createdb -U trendstream -T template0 recovery_check
dc exec -T postgres pg_restore -U trendstream --exit-on-error --single-transaction -d recovery_check < "$BACKUP_DIR/database.dump"
```

Compare ledger, membership, aggregates, accounts, roles and vector counts with the source. Verify extension version, HNSW index validity, nearest-neighbor results, existing-user login, archive access and checkpoint alignment. Verify actual restore time and available space. A logical dump alone does not restore Kafka or files.

On the approved host, with backups verified and the correct dc function, start in stages.

```bash
dc up -d --no-build --pull never --wait postgres kafka redis
dc run --rm --no-deps kafka-init
dc run --rm --no-deps migrate
dc up -d --no-build --pull never --no-deps --wait processor archive dashboard
curl -fsS http://127.0.0.1:8000/health/ready
dc ps
```

On a fresh database only, use `dc exec dashboard python -m accounts.admin bootstrap LOGIN` interactively. Keep registration off. Check the certificate and redirect from another host, login, logout, CSRF rejection, Secure/HttpOnly session cookie, SSE heartbeats, and that only the proxy is reachable. Confirm data survives a controlled restart on the rehearsal stack. Then start intake last with `dc up -d --no-build --pull never --no-deps ingestor`. Check health, checkpoint progress, lag and archive writes without exposing post content.

On failure stop intake first, drain consumers and isolate the failed state. Revert to the previous digest set only when storage and schema are compatible. Otherwise restore the coordinated backup to separate storage before switching over. Never remove volumes or reset offsets. Keep the previous deployment recoverable until reconciliation succeeds.
