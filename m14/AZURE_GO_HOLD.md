# M14 Azure GO/HOLD checklist · 26 December 2026

**HOLD for both private Azure trials and public release.** No publishing, provisioning, candidate rebuild or deployment occurred. This is a preparation record. Deployment requires a new release decision and explicit spending and publishing approval.

## Blocking evidence

- [ ] Clear every existing security and publication gate for the exact release SHA. The latest combined trial documented in the [existing runbook](../docker/AZURE.md), [run 51820779692](https://github.com/dhanushtammineni/trendstream/actions/runs/51820779692), covers 65d91f9d506cdd46e9ce35b199c920fc0900f62f. The local evaluation base is 1c89686. Historical success in integration, logical restore, vector lookup, CPU inference and hardening cannot certify a different release.
- [ ] Remediate the recorded 53 high rows per Python target, 29 high and one critical PostgreSQL row and one high Grafana row. Kafka and Redis had zero high/critical rows in that trial. Counts are image rows, not distinct issues. The hardened PostgreSQL trial has a different UID, data path and initialization behavior. Its results cannot authorize the unchanged production database override.
- [ ] Obtain a supported fix or a compatible, provenance-verified replacement. The recorded app and PostgreSQL reports in the combined archive cover 16 and 18 distinct advisories respectively. All 26 unique IDs still showed vulnerable Trixie entries on Debian's tracker. The [recorded critical libxml2 issue](https://security-tracker.debian.org/tracker/CVE-2026-6653) also remained open for Trixie. The tracker lists fixes on other branches. No compatible fix set was demonstrated. The [glibc entry](https://security-tracker.debian.org/tracker/CVE-2026-146838) showed a different Trixie revision from the local CSV, so exact installed-version clearance remains unresolved. This was a vendor check of the recorded IDs only. No new scan was performed.
- [ ] On a relevant change, require the existing CI, immutable image identity and SBOM checks, full package inventory, severity gates, CPU inference, hardening, integration, archive replay, Kafka upgrade rehearsal, restore and vector verification. No exemptions, suppressed rows, substituted tags or reuse of runner-local manifests.
- [ ] Obtain three approved GHCR and three direct vendor Linux amd64 manifests. No approved digest set was available.
- [ ] Complete independent AI review before making real-world quality claims. Keep providers, public registration, research and optional profiles disabled for the minimum release.

## Minimum configuration reviewed

[Base Compose](../docker-compose.yml), [Azure override](../docker/compose.azure.yml), [template](../docker/azure.env.example), [Nginx](../docker/azure.nginx.conf) and the existing runbook were reviewed for the six-image release contract. A local Compose render with dummy inputs returned exactly nine services with no build sections. Only dashboard published 127.0.0.1:8000. The render confirmed production authentication, registration off, research off and forwarded gateway 172.30.255.1. No real digest, TLS handshake, remote firewall, boot or cloud recovery was tested.

| Image suffix or vendor repository | Required template field | Services |
|---|---|---|
| -app | APP_SHA256 | migrate, processor, ingestor |
| -archive | ARCHIVE_SHA256 | archive |
| -ml | ML_SHA256 | dashboard |
| docker.io/pgvector/pgvector | POSTGRES_SHA256 | postgres |
| docker.io/apache/kafka | KAFKA_SHA256 | kafka, kafka-init |
| docker.io/library/redis | REDIS_SHA256 | redis |

Each field takes 64 lowercase hex characters without the algorithm prefix. Set RELEASE_REPOSITORY to the approved GHCR prefix, expected ghcr.io/dhanushtammineni/trendstream. Use images.env from the independently confirmed release. The three infrastructure references use their direct vendor repositories. All six values are **missing**. Never use historical temporary digests, local configuration IDs or dummy values.

- [ ] Patched amd64 Linux VM with compatible Compose, one Python analytics writer, tested CPU runtime, PostgreSQL 16 and pgvector 0.8.7. No Spark, monitoring, cloud LLMs or optional pollers. Only Bluesky intake is in the minimum set. No dedicated semantic worker or automatic model population is included. VM sizing and continuous capacity remain unverified.
- [ ] Keep project trendstream. Mount the managed data disk by UUID at /srv/trendstream before Docker starts. Verify persistent Docker storage for trendstream_postgres_data and trendstream_kafka_data. Preserve existing ownership. On a fresh disk prepare raw, checkpoints and models/hub for UID/GID 10001 with mode 0750. Stage the matching offline cache. Retention stays in preview. Require disk alarms and log rotation.
- [ ] Restrict SSH to administrators. Only HTTPS 443 and redirect 80 may be public. Verify no overlap with 172.30.255.0/28. Configure the direct Nginx proxy, overwrite forwarded headers, trust only the actual edge gateway, protect the certificate key and test renewal. Set one exact HTTPS origin without a path or trailing slash. Validate session cookies, CSRF rejection, logout and SSE.
- [ ] Require an approved monthly ceiling, owner, alerts, shutdown date, and cost estimate including VM, storage, snapshots, public IP, egress and backups. [Azure budget alerts](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/tutorial-acm-create-budgets) require an operational response. Budget alerts alone do not stop expenditure. Preserve data if compute is deallocated.
- [ ] Keep managed PostgreSQL deferred. No demonstrable combined improvement in security, compatibility and total cost exists. It would require a revised nine-service contract, private connectivity, verified TLS, [extension compatibility](https://learn.microsoft.com/en-us/azure/postgresql/extensions/concepts-extensions-versions), tested migration, recovery and an approved cost comparison. It leaves Python blockers unresolved.

## GHCR publication decision - HOLD

The deferred manual Azure release proposal verifies immutable candidates before an explicit protected approval. Pushes and version tags no longer publish. The existing trial registry stays runner-local. Direct vendor use requires review for each exact image. The local mock checks do not establish hosted approvals, registry permissions, redistribution rights or candidate clearance.

## VM and credit planning

Planning assumption for a bounded rehearsal on an existing approved subscription, East US, Linux pay-as-you-go in USD. [D4s v5](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/general-purpose/dsv5-series) offers 4 vCPUs and 16 GiB RAM, a starting point for Python only. The local test had comparable host RAM and one memory guard stop. Validate memory, storage latency and lag before accepting capacity. Require an approved quota and cost ceiling first.

| Microsoft retail meter | Basis | 730-hour estimate |
|---|---:|---:|
| Standard_D4s_v5 Linux | $0.192/hour | $140.16 |
| E6 Standard SSD LRS OS, 64 GiB | $4.80/month | $4.80 |
| E15 Standard SSD LRS data, 256 GiB | $19.20/month | $19.20 |
| Standard static IPv4 | $0.005/hour | $3.65 |
| Total before variable costs | | **$167.81** |

[Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices) queried 26 December 2026 using eastus, Consumption and these meter names. At 40 allocated VM hours with disks and IP retained all month, allow $35.33 before variable costs. At dollar-for-dollar eligible credit rates these totals consume approximately 168 or 36 USD credits rounded up. Check actual currency, offer eligibility, available credit and expiry. No subscription balance was accessed. Additional costs include [disk transactions](https://learn.microsoft.com/en-us/azure/virtual-machines/disks-types), snapshots, backup, DNS, outbound traffic, logging and tax. A guest shutdown can remain [billable](https://learn.microsoft.com/en-us/azure/virtual-machines/states-billing). Confirm deallocation after a rehearsal. Keep persistent data intact.

The observed database and archive growth extrapolates to about 47.6 GB per 30 days at the same traffic. This excludes broker storage, WAL, image layers, model cache, logs and backups. Reserve at least 25% free and measure actual growth daily. Keep independent encrypted backup storage. With retention in preview, stop intake before exhausting headroom. Set actual and forecast budget notifications at 50%, 80% and 100%, designate an owner and schedule review before credit expiry.

## Manual procedure after release approval only

Use an already approved host and source revision. Run Bash from the repository root, with a clean environment and no inherited application or Compose overrides. Install a protected credential helper before [GHCR read-only authentication](https://docs.github.com/en/packages/working-with-the-container-registry). The commands intentionally require separately approved files. Stop if any prerequisite is missing.

On a fresh supported Ubuntu amd64 VM only, limit SSH at the NSG and host firewall to the approved admin CIDR or use Bastion. Require SSH keys, disable password and root login after testing a second administrative session, and restrict inbound 80/443 to the approved audience. Keep inbound traffic closed until smoke checks. Confirm the persistent mount and Docker data-root configuration before installing Docker, since package installation can start the daemon. Do not overwrite an existing installation. Follow [Docker Ubuntu installation](https://docs.docker.com/engine/install/ubuntu/) for the selected supported release. Use approved package versions and the operator's approved Docker access.

~~~bash
set -euo pipefail
findmnt --mountpoint /srv/trendstream
sudo apt-get update
sudo apt-get install -y ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo test ! -e /etc/apt/keyrings/docker.asc
sudo test ! -e /etc/apt/sources.list.d/docker.sources
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
. /etc/os-release
test "$ID" = ubuntu
test "$(dpkg --print-architecture)" = amd64
printf '%s\n' 'Types: deb' 'URIs: https://download.docker.com/linux/ubuntu' "Suites: ${UBUNTU_CODENAME:-$VERSION_CODENAME}" 'Components: stable' 'Architectures: amd64' 'Signed-By: /etc/apt/keyrings/docker.asc' | sudo tee /etc/apt/sources.list.d/docker.sources >/dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin nginx
sudo docker version
sudo docker compose version
~~~

~~~bash
set -euo pipefail
set +x
umask 077
: "${APPROVED_SHA:?approved release revision required}"
test "$(git rev-parse HEAD)" = "$APPROVED_SHA"
test -z "$(git status --porcelain)"
findmnt --mountpoint /srv/trendstream
docker info --format '{{.DockerRootDir}}'
df -h /srv/trendstream
# On first installation only, after checking the disk and Docker storage
test ! -e /etc/trendstream/azure.env
sudo install -d -m 0750 -o root -g "$(id -gn)" /etc/trendstream
sudo install -m 0600 -o "$(id -un)" docker/azure.env.example /etc/trendstream/azure.env
sudo install -d -o 10001 -g 10001 -m 0750 /srv/trendstream/{raw,checkpoints,models/hub}
~~~

Populate the private template using a protected editor or secret manager. On first initialization use at least 32 random bytes encoded as hex for the database password. On restore preserve the existing role credential. For upgrades skip first-install steps and check both existing volume mountpoints. Install the reviewed Nginx configuration with every example hostname replaced, the trusted full chain and key staged in /etc/trendstream/tls, and conflicting defaults resolved. Keep ingress closed during rehearsal.

~~~bash
# First install only, on a host including /etc/nginx/conf.d/*.conf in http {}
: "${PUBLIC_HOST:?approved DNS hostname without scheme or port}"
[[ $PUBLIC_HOST =~ ^[a-z0-9][a-z0-9.-]+[a-z0-9]$ ]] || exit 1
sudo test ! -e /etc/nginx/conf.d/trendstream.conf
sed "s/trends[.]example[.]org/$PUBLIC_HOST/g" docker/azure.nginx.conf | sudo tee /etc/nginx/conf.d/trendstream.conf >/dev/null
sudo nginx -t
# All installations
dc() { docker compose --env-file /etc/trendstream/azure.env -f docker-compose.yml -f docker/compose.azure.yml "$@"; }
dc config --quiet
diff -u <(printf '%s\n' archive dashboard ingestor kafka kafka-init migrate postgres processor redis | sort) <(dc config --services | sort)
# Independently approved lock contains six full digest references, one per line
lock=/etc/trendstream/approved-images.txt
test -s "$lock"
images=$(dc config --images | sort -u)
test "$(wc -l <<<"$images")" -eq 6
diff -u <(sort "$lock") <(printf '%s\n' "$images")
read -rp 'GHCR account ' user
read -rsp 'Package read token ' token
printf '\n'
printf '%s' "$token" | docker login ghcr.io -u "$user" --password-stdin
unset token
trap 'docker logout ghcr.io' EXIT
while IFS= read -r ref; do
  [[ $ref =~ ^(ghcr\.io/dhanushtammineni/trendstream-(app|archive|ml)|docker\.io/(pgvector/pgvector|apache/kafka|library/redis))@sha256:[a-f0-9]{64}$ ]] || exit 1
  remote=$(docker buildx imagetools inspect "$ref" | awk '$1=="Digest:" {print $2}')
  test "$remote" = "${ref##*@}"
  docker pull --platform linux/amd64 "$ref"
  test "$(docker image inspect -f '{{.Os}}/{{.Architecture}}' "$ref")" = linux/amd64
done <<<"$images"
docker logout ghcr.io
trap - EXIT
~~~

Before upgrades, stop intake, verify lag has drained and capture committed offsets and checkpoints privately. Use the currently deployed configuration for shutdown and backup. Require fresh encrypted backup storage outside the application disk.

~~~bash
dc stop ingestor
# Continue only after both consumer groups have drained
dc stop processor archive dashboard
: "${BACKUP_DIR:?new directory on encrypted backup mount}"
test ! -e "$BACKUP_DIR"
mkdir -m 700 "$BACKUP_DIR"
dc exec -T postgres pg_dump -U trendstream -Fc trendstream > "$BACKUP_DIR/database.dump"
dc exec -T postgres pg_restore --list < "$BACKUP_DIR/database.dump" >/dev/null
(cd "$BACKUP_DIR" && sha256sum database.dump > SHA256SUMS)
dc stop kafka postgres redis
~~~

Capture coordinated snapshots of both volumes, archives, checkpoints, protected configuration and release lock. Verify off-host copies. Rehearse the [isolated restore](../docker/AZURE.md#backup-start-and-rollback) and compare ledger, aggregates, vector lookup, roles, login, Kafka identity and offsets. Record recovery time. Resume only with the approved new configuration and verified rollback point.

~~~bash
dc up -d --no-build --pull never --wait postgres kafka redis
dc run --rm --no-deps --pull never kafka-init
dc run --rm --no-deps --pull never migrate
dc up -d --no-build --pull never --no-deps --wait processor archive dashboard
curl -fsS http://127.0.0.1:8000/health/ready
dc ps
# Fresh database only
dc exec dashboard python -m accounts.admin bootstrap "${ADMIN_LOGIN:?admin login required}"
sudo nginx -t
sudo systemctl reload nginx
# After HTTPS, access control, recovery and explicit intake approval
dc up -d --no-build --pull never --no-deps ingestor
dc ps
~~~

### Acceptance and monitoring

- [ ] Confirm all seven long-running services are healthy or running and both one-shot tasks exited zero. Confirm only the dashboard has a host port and it is loopback-only. Check redirect and certificate from an authorized client with `curl -IsS "http://$PUBLIC_HOST/"` and `curl -fsS "https://$PUBLIC_HOST/health/ready"`. Verify HTTP 308, HTTPS readiness, unauthorized API denial, secure cookie attributes, authenticated analytics and SSE, logout, registration disabled and providers disabled.
- [ ] Verify the Python writer owns the ledger. After intake approval confirm new checkpoints, committed group offsets, bounded lag, matching aggregate growth and fresh Parquet files. Compare before and after a controlled restart on a rehearsal clone. Keep actual content and identifiers out of shared logs.
- [ ] Use host and private telemetry only. Alert on unhealthy services, sustained lag, stalled checkpoints, failed archive writes, disk use above 75%, memory pressure, certificate expiry and missed backups. Keep optional monitoring containers disabled until separately cleared. Verify alerts reach the designated owner. Record a successful isolated restore and accepted recovery time before GO.

**Rollback:** stop intake first, drain consumers and preserve failed state. Restore the previous approved environment, SQL checkout and six-image lock only if storage formats and schema remain compatible. Otherwise recover the coordinated snapshot on separate disks and verify it before switching traffic. Never delete volumes, reset offsets or point a replacement PostgreSQL image at the original data directory.

## Upstream status references

Trixie status on 26 December 2026 for the combined trial's Python and PostgreSQL advisory IDs. Vendor listings do not replace image-level clearance. The historical development runtime increased severity counts. The minimal variant lacks required package tooling, and the PostgreSQL variant changes ownership, initialization and storage. None has evidence of a compatible fix for the open gates. Stop unchanged rebuilds.

- [CVE-2026-76642](https://security-tracker.debian.org/tracker/CVE-2026-76642) — 2.41.5-0+deb13u1 · vulnerable
- [CVE-2026-78408](https://security-tracker.debian.org/tracker/CVE-2026-78408) — 2.41.5-0+deb13u1 · vulnerable
- [CVE-2026-78409](https://security-tracker.debian.org/tracker/CVE-2026-78409) — 2.41.5-0+deb13u1 · vulnerable
- [CVE-2026-78410](https://security-tracker.debian.org/tracker/CVE-2026-78410) — 2.41.5-0+deb13u1 · vulnerable
- [CVE-2026-91094](https://security-tracker.debian.org/tracker/CVE-2026-91094) — 1.22.22 · vulnerable
- [CVE-2026-54369](https://security-tracker.debian.org/tracker/CVE-2026-54369) — 2.3.2-2 · vulnerable
- [CVE-2026-146838](https://security-tracker.debian.org/tracker/CVE-2026-146838) — 2.41-12+deb13u5 · vulnerable
- [CVE-2025-69720](https://security-tracker.debian.org/tracker/CVE-2025-69720) — 6.5+20250216-2 · vulnerable
- [CVE-2026-119373](https://security-tracker.debian.org/tracker/CVE-2026-119373) — 3.46.1-7+deb13u2 · vulnerable
- [CVE-2026-119374](https://security-tracker.debian.org/tracker/CVE-2026-119374) — 3.46.1-7+deb13u2 · vulnerable
- [CVE-2026-119379](https://security-tracker.debian.org/tracker/CVE-2026-119379) — 3.46.1-7+deb13u2 · vulnerable
- [CVE-2026-119586](https://security-tracker.debian.org/tracker/CVE-2026-119586) — 3.46.1-7+deb13u2 · vulnerable
- [CVE-2026-154739](https://security-tracker.debian.org/tracker/CVE-2026-154739) — 3.46.1-7+deb13u2 · vulnerable
- [CVE-2026-154740](https://security-tracker.debian.org/tracker/CVE-2026-154740) — 3.46.1-7+deb13u2 · vulnerable
- [CVE-2026-16742](https://security-tracker.debian.org/tracker/CVE-2026-16742) — 257.13-1~deb13u1 · vulnerable
- [CVE-2026-9538](https://security-tracker.debian.org/tracker/CVE-2026-9538) — 5.40.1-6+deb13u1 · vulnerable
- [CVE-2026-6653](https://security-tracker.debian.org/tracker/CVE-2026-6653) — 2.12.7+dfsg+really2.9.14-2.1+deb13u3 · vulnerable
- [CVE-2026-137717](https://security-tracker.debian.org/tracker/CVE-2026-137717) — 1.21.3-5+deb13u1 · vulnerable
- [CVE-2026-144713](https://security-tracker.debian.org/tracker/CVE-2026-144713) — 1.21.3-5+deb13u1 · vulnerable
- [CVE-2026-144715](https://security-tracker.debian.org/tracker/CVE-2026-144715) — 1.21.3-5+deb13u1 · vulnerable
- [CVE-2026-74860](https://security-tracker.debian.org/tracker/CVE-2026-74860) — 2.12.7+dfsg+really2.9.14-2.1+deb13u3 · vulnerable
- [CVE-2026-86138](https://security-tracker.debian.org/tracker/CVE-2026-86138) — 2.12.7+dfsg+really2.9.14-2.1+deb13u3 · vulnerable
- [CVE-2026-86140](https://security-tracker.debian.org/tracker/CVE-2026-86140) — 2.12.7+dfsg+really2.9.14-2.1+deb13u3 · vulnerable
- [CVE-2026-86142](https://security-tracker.debian.org/tracker/CVE-2026-86142) — 2.12.7+dfsg+really2.9.14-2.1+deb13u3 · vulnerable
- [CVE-2026-86143](https://security-tracker.debian.org/tracker/CVE-2026-86143) — 2.12.7+dfsg+really2.9.14-2.1+deb13u3 · vulnerable
- [CVE-2026-86144](https://security-tracker.debian.org/tracker/CVE-2026-86144) — 2.12.7+dfsg+really2.9.14-2.1+deb13u3 · vulnerable
