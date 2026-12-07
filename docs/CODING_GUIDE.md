# Coding Guide

This guide breaks the local redesign into small implementation tasks. It is a specification for code you will write, not a completed implementation or a working quickstart.

Use the [README](../README.md) for scope, [Data contracts](DATA_CONTRACTS.md) for exact schemas and fixture results, and [Test plan](TEST_PLAN.md) for assertions. The [local review](LOCAL_REVIEW.md) explains why the old setup should not be used as the new starting point.

## 1. How to work through the project

For each milestone:

1. Read its input/output contract.
2. Write down the expected result for the small fixture.
3. Implement the smallest callable or SQL boundary that produces that result.
4. Run the relevant test against the real boundary: files, Spark, or PostgreSQL.
5. Record the command, output, and remaining limitation in your implementation notes.
6. Commit a coherent milestone before adding the next stage.

Start with fixture data. A passing full-data run is difficult to interpret if the small example is not already correct. Add Airflow after the stages work independently.

## 2. File ownership and responsibilities

The following paths are proposed files to create; most do not exist yet.

| Path | Responsibility |
|---|---|
| `pyproject.toml` | Package metadata, supported Python version, dependency/test configuration |
| `compose.local.yaml` | New local services, volumes, health checks, dependency ordering |
| `containers/local/Dockerfile` | Reproducible Python/Java/Spark/Airflow runtime |
| `.env.local.example` | Configuration key names and safe example values |
| `src/retail_pipeline/config.py` | Load and validate runtime settings |
| `src/retail_pipeline/models.py` | Request/result types shared between stages |
| `src/retail_pipeline/bootstrap.py` | Verify archive/member and prepare source identity |
| `src/retail_pipeline/source.py` | Seed immutable raw records and read a source version |
| `src/retail_pipeline/bronze.py` | Export a complete raw snapshot and its manifest |
| `src/retail_pipeline/silver.py` | Spark parsing, validation, valid/rejected outputs |
| `src/retail_pipeline/warehouse.py` | Stage records and publish one business date |
| `src/retail_pipeline/cli.py` | Parse arguments, call stages, return meaningful exit codes |
| `src/retail_pipeline/__main__.py` | Thin package command entrypoint |
| `sql/source/` | Raw tables and source-version import metadata |
| `sql/warehouse/` | Staging, facts, marts, and publication ledger migrations |
| `dags/local_retail.py` | Airflow orchestration of already-tested callables |
| `tests/fixtures/` | Small source data and independently specified expected outputs |
| `tests/unit/`, `tests/integration/`, `tests/e2e/` | The checks described in the test plan |

Keep business rules out of the DAG and CLI. Keep connection management out of pure validation functions. Do not import a module just to have it download data, start Spark, or connect to a database.

## 3. Agree on interfaces before implementing stages

Define small request/result types in `models.py`. These names are suggested interfaces, not existing classes:

| Type | Required information |
|---|---|
| `Settings` | Source/warehouse connections, lake root, source timezone assumption, runtime options |
| `SourceSnapshot` | CSV content hash, input location, logical record count, import status |
| `ImportReport` | Source version, imported count, ready/reused status, and structural-error outcome |
| `BronzeManifest` | Source version, schema version, files/checksums, exported row count |
| `SilverManifest` | Source version, pipeline version, valid/rejected files and counts, validation status |
| `PublishRequest` | Business date, explicit source version, explicit pipeline version |
| `PublishReport` | Publication identity, committed row counts, exact totals, committed/reused status |

The CLI term `source_version` refers to `source_file_hash` in the data contracts. Separate stable identity from an execution attempt. Retrying a source/pipeline/date combination must not invent new business records. Use a separate attempt ID for temporary directories and logs.

Suggested callable boundaries:

```text
prepare_source(archive_path) -> SourceSnapshot
seed_source(source_connection, snapshot) -> ImportReport
export_bronze(source_connection, source_version, lake_root) -> BronzeManifest
transform_snapshot(spark, bronze_manifest, pipeline_version, lake_root) -> SilverManifest
publish_day(warehouse_connection, silver_manifest, request) -> PublishReport
```

Pass dependencies explicitly so a stage can run from a CLI or a test without importing Airflow. Create and close the SparkSession/database connections at a clear runtime boundary.

## 4. Milestone 0: establish the Docker foundation

Write `compose.local.yaml` separately from the old AWS Compose file.

### Build in this order

1. Start PostgreSQL with an explicit named data volume.
2. Create separate source, analytics, Airflow metadata, and Metabase application databases/roles.
3. Build the custom runtime and check its Python/Java/Spark versions and architecture.
4. Add Airflow initialization and the services required by the selected Airflow version.
5. Add Metabase with persistent application metadata.

Use one compatible, pinned Airflow 3.x stack. Its API server, scheduler, and DAG processor must agree on versions and configuration. Install only the runtime dependencies the local project needs; the unused legacy `moto[all]` dependency caused a verified conflict in the old image.

Set COPY ownership/read permissions explicitly, run `pip check`, and perform a minimal import check during image validation. A successful image build alone is insufficient.

Mount the lake at the same absolute container path in every process that accesses its artifacts. A host path and a container path are different namespaces. Keep paths configurable rather than embedding your Mac's absolute project path in code.

Database initialization scripts normally run only on a new data directory. Test later schema changes through explicit migrations, rather than expecting an edited init script to rerun against an existing volume. Do not resolve a migration issue by deleting a development volume containing useful work.

**Checkpoint:** infrastructure starts without downloading or processing a dataset; health checks pass; a restart retains database contents. Confirm schema readiness with a query, not only `pg_isready`.

## 5. Milestone 1: implement source preparation and repeatable seed

Start with the fixture in [Data contracts](DATA_CONTRACTS.md), then support the full archive.

### `bootstrap.py`

- Accept an explicit archive path. Fail clearly if it is missing.
- Select the expected CSV member explicitly; do not extract arbitrary archive members into the repository.
- Compute source identity from the CSV member's bytes. The archive checksum may be recorded separately; ZIP metadata must not silently redefine CSV record identity.
- Check the required header and parse records with a real CSV parser.
- Preserve CSV record ordinal. An ordinal counts parsed records, not physical lines.
- Implement the structural-error policy from the contracts before loading anything as a complete source version.

### `source.py` and source migrations

- Store original field values as text so malformed dates/prices are still available for validation.
- Attach source version and source record ID before Spark repartitioning or sorting.
- Import through staging and publish a complete source version only after counts/identity checks pass.
- Re-importing the same CSV version must not append a second copy.

Do not remove duplicate-looking rows using invoice/product fields. The fixture deliberately contains separate records with identical business values.

**Checkpoint:** source import counts match the fixture; seeding twice leaves the same source identities and row count. No malformed-date record disappears at this stage.

## 6. Milestone 2: export an immutable Bronze snapshot

Implement `export_bronze()` as a complete export of one explicitly selected source version. V1 does not push an event-date filter into raw extraction.

1. Read only a complete source version.
2. Export all its records with lineage and raw strings.
3. Write data into a unique temporary attempt directory.
4. Validate the output count and write a manifest listing the actual files/checksums.
5. Publish the completed artifact using a same-filesystem temporary-to-final rename with a destination policy you have tested.
6. If a complete matching artifact already exists, validate and reuse it. Do not overwrite it in place.

Example path convention to implement:

```text
lake/bronze/source_version=<csv_hash>/...
lake/silver/source_version=<csv_hash>/pipeline_version=<version>/...
lake/tmp/<attempt_id>/...
```

Readers consume only completed, explicitly referenced manifests. They must not glob a temporary directory or select whichever file has the newest modification time. Keep incomplete attempts distinguishable from valid empty outputs.

**Checkpoint:** a second export reuses the same complete snapshot; a failure before manifest publication leaves no consumable partial artifact.

## 7. Milestone 3: implement Spark validation independently

Write the Spark job before wiring Airflow. Use the supplied SparkSession and an explicit raw schema; do not infer financial types from a small sample.

### Transformation order

1. Read the complete Bronze snapshot.
2. Normalize fields without destroying their original values.
3. Parse timestamp, quantity, and price using the explicit contract.
4. Build rejection reason codes for invalid fields and arithmetic overflow.
5. Split valid and rejected records; a rejected record with several reasons still counts as one rejected record.
6. Compute typed amount and business date only for eligible records.
7. Write valid Silver data and snapshot-level rejected records into a temporary artifact.
8. Verify counts and publish its complete manifest.

Validate before filtering by business date. Otherwise an invalid date cannot be assigned to a daily window and may be lost. Rejected records belong to the prepared source/pipeline snapshot; daily publication must not append the same rejects again.

Use built-in Spark expressions where possible. With a compatible Spark version, `try_to_timestamp` can turn a malformed timestamp into null for explicit rejection instead of aborting the entire job. Invalid numeric casts require the same deliberate handling under the selected Spark version and ANSI settings. Test both parsing behavior and overflow.

Apply the exact decimal types and policies in the contracts. Keep negative quantities according to the returns rule. Use the currency explicitly declared in the source manifest; do not infer it from country or silently label unspecified amounts.

**Checkpoint:** complete-snapshot input equals valid plus rejected rows; the fixture's reasons, identities, and exact decimal values match. A repeat transform reuses or reproduces the same logical result.

## 8. Milestone 4: publish warehouse data safely

Keep the file boundary separate from the database transaction. Filesystem artifacts and PostgreSQL are not one atomic system.

### Stage and validate

- Read only a completed Silver manifest matching the requested source/pipeline version.
- Select the requested business date from valid Silver records.
- Load into request-scoped staging using a bounded/streaming client path. `COPY FROM STDIN` avoids requiring the database server to see a Python process's file path.
- Verify date membership, unique source identities, types, row counts, and expected totals before replacing published data.
- Distinguish a confirmed empty date from a missing or unreadable artifact. An I/O failure must not clear a previously published day.

### Publish one date in a database transaction

The following is a transaction plan, not executable SQL:

```text
BEGIN
  serialize publication for the requested date
  verify staged records and request identity
  replace that date's fact rows
  rebuild that date's daily and customer marts
  verify reconciliation and grain constraints
  write the successful publication record
COMMIT
```

The fact changes, mart changes, and publication ledger entry must use the same database transaction. Do not commit a DELETE and then perform an INSERT in a separate transaction.

V1 CLI publication should be serial, with overlapping requests for the same date prevented or serialized in PostgreSQL. Airflow's `max_active_runs=1` does not automatically protect a separate manual CLI invocation.

If the process loses its response after COMMIT, retry must inspect the committed publication identity and safely return/reconcile the existing result. Do not infer database failure solely from a missing success message in a file or task log.

Build daily/customer marts from the fact table at the declared grain. Include valid unknown-customer activity. Never join two raw fact tables and then SUM money; aggregate each fact first if a second source is added later.

**Checkpoint:** fixture totals are exact, each target grain is unique, rerunning a date is stable, and failure before COMMIT preserves the previous publication. Publishing the other fixture date does not change the first.

## 9. Milestone 5: add CLI orchestration, then Airflow

First make the pipeline callable from `python -m retail_pipeline`. Implement argument validation and meaningful nonzero exit codes. A failed stage should raise a clear error; printing an exception and returning normally is not failure handling.

Planned command shape, **not currently implemented**:

```text
python -m retail_pipeline seed --archive <archive_path>
python -m retail_pipeline prepare --source-version <csv_hash> --pipeline-version retail-silver-v1
python -m retail_pipeline publish --source-version <csv_hash> --pipeline-version retail-silver-v1 --business-date 2021-01-01
python -m retail_pipeline backfill --source-version <csv_hash> --pipeline-version retail-silver-v1 --start 2021-01-01 --end 2021-01-03
```

Use an end-exclusive backfill range. Preparation can be reused across daily publications. Log stable source/pipeline/date identities, attempt ID, counts, elapsed time, and the committed result; do not log credentials or whole connection strings.

### Airflow-specific rules

- Begin with a manually triggered DAG requiring an explicit `business_date`, source version, and pipeline version.
- Reuse the same callables as the CLI; do not duplicate parsing or metric logic inside tasks.
- Resolve credentials/configuration when a task runs. DAG parsing should not connect to PostgreSQL, start Spark, or query AWS.
- Send manifest paths and small metadata through XCom, not DataFrames or full datasets.
- Ensure artifact paths are shared by all task processes and retries.
- Add retries after idempotency has been demonstrated by the CLI tests.
- When adding a schedule, choose an explicit data-interval timetable and test the generated window. Airflow 3's bare `@daily` can use a zero-width trigger interval; do not assume it means the prior full business day.
- For manual runs, do not assume execution time, logical date, and data interval are interchangeable. Map the validated business-date request explicitly.

**Checkpoint:** CLI and Airflow publish the same fixture outputs. Manual replay and fail/retry do not change the committed business result.

## 10. Milestone 6: add BI and end-to-end evidence

Connect Metabase to the analytics database. Build a small dashboard using warehouse queries for gross sales, returns, net sales, and unknown-customer activity.

Every chart should name its date field, grain, and metric definition. A distinct invoice count at customer/day grain cannot always be summed to a global distinct count; compute global distinct counts at the global grain.

Verify dashboard numbers against direct SQL, then restart Metabase and verify saved questions/dashboard metadata persist. Keep fixture-based source-to-Gold automation separate from any manual visual dashboard check and state which checks actually ran.

## 11. Debug by boundary

| Symptom | Check first |
|---|---|
| Image builds but imports fail | `pip check`, pinned server version, compatible constraints, unnecessary runtime dependencies |
| Permission denied after COPY | Container ownership/read bits on the copied file, not only host readability |
| PostgreSQL is healthy but a table is missing | Initialization completion, database/schema selection, migration history |
| Records disappear | CSV structural errors, invalid dates filtered too early, inner joins, null customer handling |
| Totals change after a retry | Stable record IDs, partition replacement, duplicate staging, transaction boundaries |
| Amounts are unexpectedly large | Many-to-many joins or repeated snapshot append |
| A day becomes empty after failure | DELETE/INSERT commits split, missing artifact mistaken for valid empty input |
| Airflow works differently from CLI | Runtime paths, credentials, date mapping, duplicated business logic |

## 12. First implementation session

Complete only these tasks first:

- [ ] Create the package/configuration skeleton and `.env.local.example`.
- [ ] Create a local Compose file with persistent PostgreSQL and a schema readiness query.
- [ ] Create the exact fixture from the contracts and its expected-results file.
- [ ] Implement raw schema and a repeatable fixture seed.
- [ ] Demonstrate that seeding twice preserves row count and identity.
- [ ] Record the commands/results before adding Spark or Airflow orchestration.

Use the [test plan](TEST_PLAN.md) as the completion checklist, not a green container list.

## Official references

- [Airflow task idempotency and DAG parsing practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html).
- [Airflow runs, timetables, and manual date semantics](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html).
- [Spark timestamp parsing](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.try_to_timestamp.html).
- [PostgreSQL COPY](https://www.postgresql.org/docs/16/sql-copy.html) and [transactions](https://www.postgresql.org/docs/16/tutorial-transactions.html).

Check APIs against the versions you pin; these references do not certify an untested dependency combination.
