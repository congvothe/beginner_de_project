# Local / Docker review

Review date: **December 3, 2026**. The project was renamed from `beginner_de_project` to `retail-customer-analytics`.

## Scope and conclusion

This review covered the source code, profiling of every CSV in the archive, and limited container checks. The archive was already present in the workspace and is not tracked by Git. The original pipeline **does not yet run end to end locally**: its S3/EMR/Spectrum/Redshift tasks still require AWS. Those tasks, Terraform, cloud migrations, and Make targets that delete data were not run.

PostgreSQL seeding and extraction worked in an isolated test environment. The Airflow build was blocked by file permissions. A subsequent build using a temporary context with corrected permissions succeeded, but further checks exposed a dependency conflict. Successful Compose validation or an image build is not evidence that ETL works.

Repository changes are limited to the README and additional documentation. The Dockerfile, Compose configuration, DAG, SQL, Makefile, Terraform, and dataset remain unchanged for the project owner to implement. The original upstream README is preserved at [upstream/README.md](upstream/README.md).

## 1. Environment and verification method

- Host: macOS ARM64; Docker Engine runs Linux `aarch64`.
- Docker client 29.1.3; Compose v2.40.3-desktop.1.
- Docker Engine reported approximately **3.83 GiB of available RAM**. This describes the configuration at review time; it is not a benchmark demonstrating sufficient capacity for the full Spark/Airflow/BI stack.
- Docker Desktop was started for these checks.
- PostgreSQL used `postgres:16.2`; the Airflow base matched the current Dockerfile: `apache/airflow:2.7.0`.

PostgreSQL checks used a separate container and volume, with no published host port and networking disabled. Only the transaction CSV was extracted into a temporary directory; the original initialization SQL was mounted read-only. No `data/` directory was created in the repository, and `make up` was not run.

Airflow checks did not execute the DAG: `dags/` and `tests/` were mounted read-only, dummy BUCKET/EMR variables were supplied, and networking was disabled while running Python and tests. Test containers and volumes were removed afterward; Docker Desktop and the image cache remain available for subsequent work.

## 2. Executed checks

| Check | Result | Meaning / limitation |
|---|---|---|
| `docker compose --env-file env config --quiet` | PASS, with an obsolete `version` warning | Compose parses successfully; this does not verify runtime behavior |
| Validation without specifying an env file | PASS, with warnings about missing AWS/EMR/Redshift variables | The `env` file must be supplied explicitly when validating the existing configuration |
| PostgreSQL seed using the original `pgsetup/create_user_purchase.sql` | PASS: **541,908 rows** | The archive was prepared in a temporary directory, bypassing the Makefile |
| PostgreSQL `COPY ... TO` using the source query | PASS: **COPY 541908** | The exported CSV contains all 541,908 data rows |
| CSV permissions after COPY | `0644` | The hypothesis that the COPY output is readable only by PostgreSQL was not reproduced |
| Airflow user `50000:0` reading the CSV through the shared mount | PASS: **541,908 rows** | Verifies file access only, not the Airflow database connection |
| Build of the original Dockerfile with the current file metadata | **FAIL** | `/requirements.txt` was not readable |
| Build from a temporary context copy with only the requirements file mode changed to `0644` | PASS | Repository source was unchanged; this enabled further diagnosis |
| Version in the temporary image | Airflow **2.7.0**, `aarch64` | Forcing amd64 was unnecessary in this attempt |
| `python -m pip check` in the temporary image | **FAIL** | Flask/Werkzeug incompatibility |
| Pytest on the two DAG test files in the temporary image | **FAIL before tests ran** | Collection stopped because Flask could not import |
| AST parsing of the Python source | PASS: **6 files** | Verifies syntax only |

The Airflow scheduler/API/UI, Spark transformation, Metabase dashboard, warehouse load, backfill, and end-to-end recovery were not run. No passing result is claimed for these steps.

## 3. Issues to address first

### P0 — Docker COPY preserves permissions that prevent the build

Location: [Dockerfile:2–3](../containers/airflow/Dockerfile), [requirements.txt](../containers/airflow/requirements.txt).

The requirements file currently has host mode `0700`. The Dockerfile copies it to `/requirements.txt` with default ownership, then runs pip as the Airflow user. The original build returned:

```text
ERROR: Could not open requirements file: [Errno 13] Permission denied: '/requirements.txt'
```

In a temporary copy where the file was readable with mode `0644`, the same Dockerfile built successfully. When implementing the new image, set ownership and read permissions explicitly in COPY rather than relying on metadata inherited from a ZIP archive or iCloud. This failure applies to the checkout reviewed here; it does not establish that every upstream clone has the same file mode.

### P0 — The image builds, but its dependencies are incompatible

Location: [requirements.txt:5](../containers/airflow/requirements.txt).

`moto[all]==4.0.6` downgrades the preinstalled Werkzeug version from 2.2.3 to 2.1.2. Pip still finishes the build with exit code 0 while reporting a conflict. `pip check` confirmed:

```text
flask 2.2.5 has requirement Werkzeug>=2.2.2, but you have werkzeug 2.1.2.
```

The DAG tests subsequently failed during collection because importing Flask raised:

```text
TypeError: __init__() got an unexpected keyword argument 'unbound_message'
```

Local V1 does not need the `moto[all]` AWS mock suite in its runtime image. Minimize dependencies, separate test dependencies where needed, use constraints compatible with the selected Airflow/Python versions, and keep the server version pinned when installing additional packages. Include `pip check` and an import smoke check in the image acceptance criteria; build exit code 0 alone is insufficient.

### P0 — Invalid PostgreSQL connection URI

Location: [docker-compose.yaml:52](../docker-compose.yaml).

The host/port segment currently contains `postgres:5432:5432`. URI parsing fails because the port cannot be converted to an integer. Keep a single port: connections inside Docker use the service hostname, while clients on the host use the published address and port. Do not log the resolved connection string containing the password.

The PostgreSQL probe above used a separate connection; its success does not mean the existing URI was fixed.

### P0 — Many-to-many join produces incorrect metrics

Location: [generate_user_behavior_metric.sql:10–28](../dags/scripts/sql/generate_user_behavior_metric.sql).

The query joins invoice lines and reviews by customer before calculating SUM/COUNT. A customer with P purchase rows and R review rows produces P × R rows: purchase amounts are repeated R times, and review counts/scores are repeated P times.

Reconciliation used the Python standard library over the full archive, normalizing numeric customer IDs for matching and reproducing the join cardinality:

| Metric | Result |
|---|---:|
| Customer IDs matching across both sources | 908 |
| Customers with multiple rows in both sources | 895 |
| Reviews belonging to the matched customer group | 99,907 |
| Rows produced by the current join | 19,062,316 |
| Amount after the join / transaction amount counted once, within the same matched group | **108.90×** |

This is data reconciliation against the join logic; the query was not executed on Redshift. The design fix is to establish the grain, aggregate each fact independently, and then join the aggregates. Preserve unknown/unmatched customers according to the contract. The new retail-only V1 does not need a movie-review join.

## 4. Gaps in the existing local workflow

| Location | Finding | Implementation direction |
|---|---|---|
| `Makefile:3–12` | Bare make/up deletes `data/` and `data.zip*`, downloads data, and calls sudo chmod | Separate dataset bootstrap from startup; do not run this target during review |
| `docker-compose.yaml:79–83,142–143` | A named volume is declared but is not mounted at the PostgreSQL data directory | Mount an explicit persistent volume; verify restart/recreate behavior without relying on an anonymous volume |
| `docker-compose.yaml:136–140` | Metabase has no pinned image tag or application database persistence configuration | Pin the version and persist metadata/dashboard definitions in a database |
| `dags/user_behaviour.py:17–20` | Variables and EMR JSON are read at parse time; no local mode exists | Keep the local DAG focused on orchestration, with explicit runtime configuration and I/O; do not load the old AWS DAG |
| `dags/user_behaviour.py:28–41` | A 2021 start date and daily schedule are configured without an explicit catchup setting | Start with manual runs/bounded dates; define the catchup policy before unpausing |
| `unload_user_purchase.sql:10` | Every run performs a full extract | Extract by date window; document snapshot semantics if retaining full snapshots |
| `dags/user_behaviour.py:83–85` | The same review file is uploaded again for every `ds` | Do not treat processing date as review event time |
| `tests/dags/` | Tests cover only imports/cycles/counts | Add fixture data assertions, reconciliation, rerun, and recovery checks |
| `Makefile:25–37` | The CI formatter runs in write mode | Use check-only mode in CI; provide a separate formatting target |
| Spectrum purchase DDL | Uses a plain text delimiter, while the source CSV contains quoted commas | For local processing, use a CSV parser/typed staging or Parquet; do not copy the external DDL unchanged |

## 5. Conclusions the evidence does not support

- The `0700` permissions on `pgsetup/` are a portability risk, **but the original PostgreSQL initialization succeeded on Docker Desktop in this attempt**. Do not report this as a reproduced runtime failure.
- `/temp/user_purchase.csv` in PostgreSQL and `/opt/airflow/temp/user_purchase.csv` in Airflow both map to `./temp`; the original path topology is consistent.
- Legacy Airflow imports must not be declared removed in version 2.7 based solely on their paths. This test encountered the dependency conflict before all DAG imports could be checked.
- The DAG parameter `text_classifier_script` has a spelling mismatch but is currently unused; the EMR JSON hardcodes the correct filename. It is redundant configuration, not a confirmed blocker.
- `apache-airflow-client==2.8.0` is an API client; the temporary image still reported server version **2.7.0**.
- Compose `version: '2.7.0'` is an obsolete field. It does not select the Airflow version and did not cause the pip/import failure.

## 6. Restart plan

Keep the retail problem and dataset; build a new local stack following the [README](../README.md). Prioritize:

1. A working image/dependency set and base Compose stack with health checks and persistence.
2. A two-day fixture with expected counts/totals and a contract for returns/nulls.
3. CLI extraction → Bronze → Spark Silver → transactional warehouse publication.
4. Data assertions and rerun/recovery checks, followed by Airflow integration.
5. Metabase queries/dashboard and a fixture-based end-to-end check.

The code improvements above are guidance for the project owner to implement, not patches already applied to the pipeline.

## Official references used for verification

- [Airflow Docker images and dependency constraints](https://airflow.apache.org/docs/docker-stack/build.html).
- [Airflow Docker Compose](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html): memory/process considerations and selection of the correct version.
- [Airflow 2.7 release notes](https://airflow.apache.org/docs/apache-airflow/2.7.0/release_notes.html): legacy module compatibility.
- [Docker Compose version field](https://docs.docker.com/reference/compose-file/version-and-name/): obsolete/informational.
- [Redshift external table formats/SerDe](https://docs.aws.amazon.com/redshift/latest/dg/r_CREATE_EXTERNAL_TABLE.html): CSV parsing versus delimited text.
