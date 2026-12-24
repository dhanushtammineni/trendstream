# M14 container security review · December 24, 2026

**Both release groups are blocked.** No exception is active or requested. The candidate is local. Only the earlier commits below have hosted results. Re-run on GitHub Actions after approval to commit and push. Do not promote an older tag.

[Finding inventory](container-findings.csv) · [First scan](https://github.com/dhanushtammineni/trendstream/actions/runs/51514977844) · [Latest completed scan](https://github.com/dhanushtammineni/trendstream/actions/runs/51516009374) · [Core log](https://github.com/dhanushtammineni/trendstream/actions/runs/51516009374/job/159208373068) · [Spark retry log](https://github.com/dhanushtammineni/trendstream/actions/runs/51516009374/job/159211213788)

## Measured findings

Counts are critical / high. The first run used 433a0a0. The latest used d5ad7d4 with updated Bookworm packages, pinned Python packaging tools and corrected scanner cache ownership. Both blocked publication. The application job completed before the Spark retry.

| Image | First total | Latest Debian | Latest Java | Latest Python | Local candidate |
|---|---:|---:|---:|---:|---|
| app | 11 / 169 | 2 / 87 | — | 0 / 0 | Unscanned |
| archive | 11 / 169 | 2 / 87 | — | 0 / 0 | Unscanned |
| ml | 11 / 167 | 2 / 87 | — | 0 / 0 | Unscanned |
| dbt | 11 / 169 | 2 / 87 | — | 0 / 0 | Unscanned |
| spark | 20 / 298 | 3 / 96 | 8 / 120 | 0 / 0 | Unscanned |

The inventory covers the complete latest high and critical output of Trivy 0.77.0. Reviewers can sum occurrences to reproduce **583** matches. The 89 shared Debian rows occur in five images. Spark adds ten Debian rows and 128 Java matches. The two Hadoop client runtime copies contribute 28 findings each and the two LZ4 copies contribute three each. Matching filenames and versions establish repeat findings without proving byte identity. Counting one per containing JAR name leaves 97 Java rows plus 99 OS rows, **196 rows** with 10 critical and 186 high. Collapsing two more Guava matches across different JAR names gives **194 distinct package/version/advisory combinations** and **115 advisory IDs**. The inventory retains the JAR distinction for remediation.

Each row gives the reported package and version, affected images, severity, advisory, location, runtime role, path assessment, mitigation, fix and source. Scanner titles may be abbreviated. For Debian, origin is the source package. For Java, origin identifies the distribution path. JAR paths under pyspark are relative to Python site-packages. A scanner status of fixed means a fix is listed upstream. The installed version still matched. An empty upstream fix list is not evidence of safety.

Evidence comes from the job tables including merged cells and the per-file summary, the [Debian tracker feed](https://security-tracker.debian.org/tracker/data/json), [CVE Program records](https://github.com/CVEProject/cvelistV5), the [Netty advisory](https://github.com/advisories/GHSA-xpw8-rcwv-8f8p) and upstream POMs. No image was published for independent inspection. Package presence and JAR metadata are confirmed to the extent reported by Trivy. Runtime assessments use Compose commands, [Spark configuration](../spark_streaming/main.py) and the [JSON transforms](../spark_streaming/transforms.py). No exploit testing or runtime class tracing was performed. An unobserved path remains gated.

## Core platform candidate

Replace the pinned Python 3.11.9 slim Bookworm runtime with [official Python 3.11.18 slim Trixie](https://hub.docker.com/v2/repositories/library/python/tags/3.11.18-slim-trixie). Verified the [official tag mapping](https://github.com/docker-library/official-images/blob/master/library/python), Linux amd64 member and index digest 460ebf263e489b10d56154d7e3f4380623a3dbbb28c1c71d49a0a9766864801d. The four targets share the runtime. Keep Debian updates during build, no recommended extras, no compiler layer and separate archive, ML and dbt dependencies. No application package pins changed. Keep Windows and hosted regression Python 3.11.9 unchanged.

[Debian 13](https://www.debian.org/releases/trixie/) retains glibc. Metadata confirms amd64 CPython 3.11 wheels for [CPU Torch 2.13.0](https://download.pytorch.org/whl/cpu/torch/), [PyArrow 26.0.1](https://pypi.org/pypi/pyarrow/26.0.1/json), [DuckDB 2.0.1](https://pypi.org/pypi/duckdb/2.0.1/json), [asyncpg 0.30.0](https://pypi.org/pypi/asyncpg/0.30.0/json) and [psycopg-binary 3.2.13](https://pypi.org/pypi/psycopg-binary/3.2.13/json). dbt-core 1.11.17 and dbt-duckdb 1.9.6 accept 3.11. These checks establish packaging compatibility only. The hosted gate checks the OS, interpreter, pins, pip consistency and native imports. Require health checks, persistence, offline-compatible CPU inference, semantic retrieval, RAG, dbt and fresh scans. No change to vector dimensions, model revisions or data.

### Debian triage

Of 89 shared binary package findings, the tracker lists 61 resolved and 28 open for Trixie. This projection includes repeated source advisories across binaries. It cannot predict new findings or actual installed packages. All 99 Bookworm rows were open in the feed, including deferred and ignored entries.

| Finding | Evidence and disposition |
|---|---|
| [SQLite CVE-2025-7458](https://security-tracker.debian.org/tracker/CVE-2025-7458) | Affected shared library installed. Arbitrary attacker SQL is not an exposed service feature. Bookworm open, Trixie resolved from 3.42.0-1. Verify the new package. |
| [zlib CVE-2023-45853](https://security-tracker.debian.org/tracker/CVE-2023-45853) | Debian says the affected contrib/minizip code is not built by the Bookworm zlib source package. This is the sole distribution-specific mismatch proposed for review. Trixie resolves it. No suppression applied. |
| [GLib CVE-2026-58016](https://security-tracker.debian.org/tracker/CVE-2026-58016) | Spark-only GLib library present. No GDBus introspection endpoint observed. Bookworm postponed. Trixie fixed from 2.84.4-3~deb13u4. Keep Spark blocked. |
| Other open findings | Includes libc conversion, SQLite FTS and changeset operations, Kerberos, package management, ACL, terminal, systemd and Perl components. Do not expose SQL, untrusted package installation, Kerberos admin services or host sockets. Restrict runtime identities, writable paths and network peers. Native and transitive paths still require review. |

Kerberos client libraries can inherit findings from the source package's server programs. Similarly, libsystemd and libudev presence does not prove systemd-homed runs. Check binary ownership and affected symbols in the exact candidate before classifying these. Do not remove essential libc, dpkg or Java dependencies manually. Prefer supported patched packages. If still blocked, evaluate an upstream-maintained image with a smaller runtime closure and rerun integration tests separately.

**Exception proposal only.** If the Bookworm zlib match persists, limit any future review to CVE-2023-45853, Debian 12 zlib1g version 1:1.2.13.dfsg-1+deb12u1 and the exact verified image digest. Verify package contents and separate or vendored MiniZip providers first. Exclude no other provider. Require explicit approval and reassessment on every digest change. No risk acceptance is proposed for the other findings.

## Optional Spark candidate

The [3.5.10 release](https://spark.apache.org/releases/spark-release-3-5-10.html) is a maintenance update. Keep Scala 2.12, Java 17, local mode and broker 3.9.0. Move [PySpark](https://pypi.org/pypi/pyspark/3.5.10/json) and its [Kafka connector](https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.pom) together from 3.5.8 to 3.5.10. Use [Python 3.11.18 slim Bookworm](https://hub.docker.com/v2/repositories/library/python/tags/3.11.18-slim-bookworm), verified amd64 index 239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254. Retain the existing Java 17 package source. A Trixie JRE change needs a separately verified Java 17 supply path. [Spark 3.5](https://spark.apache.org/docs/3.5.10/) does not list Java 21. Maven remains isolated in the connector build stage.

Comparing [3.5.8](https://github.com/apache/spark/blob/v3.5.8/pom.xml) and [3.5.10](https://github.com/apache/spark/blob/v3.5.10/pom.xml) shows Ivy 2.5.1 → 2.5.3, above the 2.5.2 fix for CVE-2022-46751. Confirm the packaged JAR in CI. Major remaining families are unchanged. Of 97 Java rows, 93 have upstream fixes and four have no fix listed for that coordinate. None are attributed to the JVM itself. Java runtime OS dependencies are tracked separately.

| Component | Required review |
|---|---|
| Netty 4.1.96.Final | Spark transport is active. No SNI routing is configured. For CVE-2026-75595 the 4.1 fix is 4.1.137.Final. Test the full coordinated Netty set through a supported Spark build. |
| Hadoop 3.3.4 | Embedded Avro 1.7.7 metadata matches CVE-2024-47561, fixed in 1.11.4. Verify relocated classes. A standalone Avro override cannot replace shaded classes. Review Jackson, Guava, Jetty and other nested matches with Hadoop. |
| Kafka clients 3.4.1 | The connector consumes broker responses. CVE-2026-111108 and CVE-2026-111115 list 4.2.2 or 4.3.2. A client major override needs connector, wire protocol, offset, failure and recovery testing. Restrict broker access and message sizes. |
| Derby 10.14.2.0 and ZooKeeper 3.6.3 | No LDAP metastore or quorum service configured. Review removal only in a tested distribution. CVE-2022-46337 lists 10.14.2.1 as a same-line fix. CVE-2023-44981 lists 3.7.2 or later patched branches. |
| Jackson 1.x and LZ4 | No coordinate fix shown for two findings each. Check successor coordinates, native extraction, private temp storage, binary compatibility and checkpoint decompression. Do not replace JARs by filename. |
| Other transitive JARs | Mesos, Thrift, Kerberos, interactive shell and HTTP support have no configured public endpoints. Verify class dependencies before pruning. Kafka compression and Spark JSON decoding are active. Treat their inputs as untrusted. |

Do not publish Spark while findings remain. No manual JAR surgery or major Spark change is included. Existing source identities, state settings, checkpoints, ledger, offsets and transactional sink are unchanged. The hosted suite exercises replay, restart, handoff and rollback on synthetic state. It does not prove a cross-patch state upgrade. Before deployment, resume a copy of a synthetic 3.5.8 checkpoint with the same disposable source and sink, verify offsets, aggregates, late data and rollback, and preserve the original. Never test a migration on owner state.

## Release gates and verification

The shared test job remains mandatory. Core and Spark each have a separate integration prerequisite and push job. Pull requests cannot publish. Each eligible job rebuilds, verifies and scans its group before pushing anything. A failed integration, scanner error or high/critical match fails that group. The other group can still publish when all its own prerequisites pass. The overall workflow can therefore be red even if one group has published. Verify per-job summaries and registry digests.

Local review passed actionlint, Compose configuration, CPU dependency metadata checks, pip check, PyArrow and dbt/DuckDB imports, 76 offline Python tests with 31 service skips, 13 JavaScript tests, connector and push-helper simulations, six simulated group outcomes, and image-verifier mocks. These results do not establish fresh-image compatibility. No new hosted build, real scan, GHCR tag or deployment has occurred for this candidate. No change to the December 23 performance evidence.
