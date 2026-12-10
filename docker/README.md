# Container dependencies

The root Dockerfile targets Linux amd64 with CPython 3.11.9, pinned by image
digest. `app.txt` holds the shared dependency set, `archive.txt` adds PyArrow,
`ml.txt` adds scientific and model libraries, and `dbt.txt` is independent.
The manifests pin transitive dependencies. The ML build obtains
`torch==2.7.1+cpu` from PyTorch's CPU wheel index in a separate install.
The build installs wheels with dependency resolution disabled and checks
each completed environment with `pip check`. Model weights are downloaded
at runtime to the shared model cache bind mount.

For a dependency update, resolve and pin the affected set for Linux amd64
and CPython 3.11. Preserve any dependencies shared with `app.txt` and update
the host `requirements.txt` when its direct dependencies change. Rebuild the
affected targets, run the Python and JavaScript tests, then use the Compose
smoke suites. For host-only dbt work, the pinned direct dependencies are
`dbt-core==1.9.11`, `dbt-duckdb==1.9.6` and `duckdb==2.0.1`.

Spark uses its separate `spark_streaming/requirements.txt` and `pom.xml`.
Its Python and Maven bases are pinned. Debian supplies Java 17 and tini
through the base distribution's configured repositories.
