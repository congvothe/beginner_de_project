# Retail Customer Analytics

Build a local, Docker-based batch data pipeline that moves retail transactions from PostgreSQL through a Parquet lake and Spark validation into an analytics database and Metabase.

**Status: design and self-implementation guide.** The local pipeline described here has not been implemented. Existing application files are the original AWS reference project; changing the project name did not fix its Dockerfile, Compose configuration, DAG, or SQL.

## Documentation

The detailed implementation notes are kept locally under `docs/`, which is intentionally excluded from Git by `.gitignore`. They are not included in a fresh clone. If you have the original local workspace, read them in this order:

1. `docs/CODING_GUIDE.md`: file responsibilities, interfaces, and implementation steps.
2. `docs/DATA_CONTRACTS.md`: schemas, identities, validation rules, and fixture expectations.
3. `docs/TEST_PLAN.md`: assertions, rerun checks, failure recovery, and evidence.
4. `docs/LOCAL_REVIEW.md`: observed Docker results and defects in the reference implementation.

An archived upstream README is also kept locally at `docs/upstream/README.md`. For the published AWS reference project, see the [upstream repository](https://github.com/josephmachado/beginner_de_project). Its setup instructions describe the AWS project, not the new local design.

## Business questions

The finished pipeline should answer:

- How many valid invoice lines and distinct invoices were observed each day?
- What are daily gross sales, returns, and net sales?
- Which customers and products contribute the most net sales?
- How much valid activity has no customer ID?
- Which records were rejected, why, and where did they come from?
- Can a batch be replayed without changing counts or multiplying money?

V1 uses **retail transactions only**. Movie reviews in the reference project do not establish a real relationship with retail customers. A future review stream needs its own review ID, event timestamp, and explicit customer/product mapping.

## Target local architecture

```mermaid
flowchart LR
    A[Retail CSV] --> B[PostgreSQL raw source]
    B --> C[Immutable Bronze snapshot]
    C --> D[PySpark local validation]
    D --> E[Valid Silver Parquet]
    D --> Q[Rejected records and reasons]
    E --> F[Publish selected business date]
    F --> G[PostgreSQL facts and marts]
    G --> H[Metabase]
    O[Airflow LocalExecutor] -. orchestrates .-> C
    O -. orchestrates .-> D
    O -. orchestrates .-> F
```

| Component | V1 decision |
|---|---|
| Orchestration | Airflow LocalExecutor; pin one compatible Airflow 3.x/Python/provider combination |
| Source and warehouse | PostgreSQL, with separate databases, connections, and roles |
| Lake | Parquet and manifests on a shared Docker volume |
| Processing | PySpark `local[2]`, without a separate Spark cluster |
| Analytics | PostgreSQL facts and daily/customer marts |
| BI | Metabase with a direct PostgreSQL connection |
| Metadata | Persistent Airflow metadata and Metabase application databases |

One PostgreSQL server can host separate databases for this learning project. Keep source, analytics, and application metadata boundaries explicit.

No AWS account is required for the target V1. MinIO/S3 and cloud deployment are later extensions. PostgreSQL is not a Redshift Spectrum emulator: the local loader and staging SQL must be implemented separately.

Pin exact image tags or digests and document the tested Python/Java/PySpark combination. Do not mix Airflow 2 startup commands with Airflow 3 services. Verify native image support for the host architecture before considering emulation.

## V1 processing semantics

V1 deliberately uses **snapshot ingestion with daily analytics publication**:

1. Import one immutable source-file version into raw PostgreSQL storage.
2. Export the complete version to Bronze and validate the complete snapshot with Spark.
3. Preserve valid Silver rows and all rejected rows, including records with invalid dates.
4. Select a requested business date from valid Silver data and publish that date's facts and marts transactionally.

Do not filter raw rows by event date before validation: invalid dates would disappear before they could be reported. Reuse prepared snapshot artifacts instead of appending the same rejects on every daily run.

This is not CDC or incremental source extraction. Event-date pushdown and late-arriving source updates are later milestones, after a reliable validation/quarantine route exists. The source has no `updated_at` field.

## Available data

`data.zip` is available in the original local workspace but is **not tracked by Git**. A fresh clone needs a separately supplied archive path and checksum verification before seeding.

| Archive member | Data rows | Role |
|---|---:|---|
| `data/OnlineRetail.csv` | 541,908 | V1 source |
| `data/movie_review.csv` | 100,000 | Historical reference only |

Retail columns: `InvoiceNo`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `UnitPrice`, `CustomerID`, `Country`.

Observed cases in the current retail file:

- 135,080 rows have no customer ID.
- 10,624 rows have negative quantities.
- Two rows have negative unit prices.
- 4,796 descriptions contain commas and require proper CSV parsing.
- Sample dates use strings such as `12/1/2010 8:26`; confirm the month/day/year format across the file instead of relying on host locale.

Container startup must not delete or download datasets. Data preparation is a separate explicit operation. Create a small fixture with explicit expected results before processing the full archive. The unpublished local data-contract notes specify the fixture used during planning.

## Core contracts

- An invoice line is the transaction grain; `(InvoiceNo, StockCode)` is not assumed to be unique.
- Preserve source-file identity and CSV record ordinal. Identical-looking source records may be separate observations; replaying the same identity must not create another observation.
- Keep raw values and source lineage. Use explicit schemas and decimal arithmetic for money.
- Treat negative quantity as a modeled return/correction, not an automatic reason to discard activity.
- Valid rows without a customer ID remain in retail totals and in an explicit unknown-customer group.
- Separate CSV import reconciliation from Spark business-validation reconciliation.
- Define an exact business date/window independently of ingestion time or task execution time.
- Publish a requested date's facts, marts, and database publication record in one database transaction.
- Aggregate each fact to the target grain before combining facts.

Detailed types, rejection rules, identities, and expected totals are specified in the unpublished local `docs/DATA_CONTRACTS.md` notes.

## Implementation milestones

| Milestone | Build yourself | Completion evidence |
|---|---|---|
| 0. Docker foundation | Pinned images, local Compose, database roles, health checks, persistent volumes | Services become healthy; restarts retain data; startup performs no ETL or dataset download |
| 1. Fixture and raw source | Explicit archive preparation, raw source schema, repeatable seed | Expected source rows are present; a second seed does not duplicate identities |
| 2. Bronze snapshot | Complete source-version export, manifest, temporary-to-final artifact publication | Reruns reuse a complete artifact; incomplete outputs cannot be consumed |
| 3. Silver validation | Standalone Spark transform, typed valid rows, rejected rows, Parquet | Full-snapshot input = valid + rejected; fixture values and reasons match |
| 4. Warehouse and Gold | Client-side staging load and transactional daily publication | Totals and grain checks pass; rerun is stable; failed publication rolls back |
| 5. Airflow | Orchestrate already-working CLI stages with explicit dates and retries | Manual date, two-day replay, and fail/retry produce the same committed results |
| 6. BI and E2E | Metabase dashboard and fixture-based CI | Dashboard matches SQL; source-to-Gold replay is reproducible |

Start with milestones 0 and 1: establish the Docker foundation, define a small fixture, and implement the raw source before adding the remaining stages. Additional file-level guidance is available in the unpublished local coding notes.

## Proposed command interface

**These targets do not exist yet.** Implement them as part of the new local CLI/Makefile. They are not a working quickstart.

| Planned target | Contract |
|---|---|
| `make local-check` | Validate configuration and dependencies without running ETL or printing secrets |
| `make local-up` | Start infrastructure and wait for initialization/health |
| `make local-seed` | Seed the explicitly selected fixture/source version idempotently |
| `make local-run BUSINESS_DATE=...` | Prepare/reuse a snapshot and publish one business date |
| `make local-backfill START=... END=...` | Publish each business date in the end-exclusive range |
| `make local-test` | Run data assertions and fixture E2E tests without changing formatting |
| `make local-down` | Stop services while retaining volumes/data |

A destructive reset must be a separate, explicit operation.

## Existing reference commands

The existing Makefile is still the upstream implementation:

- Bare `make` and `make up` delete `data/` and `data.zip*`, download data, and may invoke permission changes.
- `make ci` runs formatters in write mode.
- Terraform, warehouse migrations, and SSH targets interact with AWS.
- The old Compose file starts local PostgreSQL/Airflow/Metabase, while its DAG still requires cloud S3/EMR/Redshift.

This existing command only validates the old Compose configuration:

```bash
docker compose --env-file env config --quiet
```

A zero exit code does not prove that images build or that the pipeline runs. Do not dump resolved configuration containing connection credentials into logs.

## Definition of done

- [ ] A new machine can reproduce the fixture pipeline from documented commands.
- [ ] Versions are pinned and runtime paths are configurable.
- [ ] Bronze, Silver, rejects, and Gold have explicit identities, schemas, and lineage.
- [ ] Counts and decimal totals match the fixture, including returns and unknown customers.
- [ ] Reruns do not duplicate rows or money.
- [ ] Replaying a date does not modify unrelated dates.
- [ ] An injected failure is recovered without partial or duplicate publication.
- [ ] Dashboard results match warehouse queries and survive a restart.
- [ ] CI checks actual fixture data, in addition to DAG import/cycle checks.
- [ ] A working quickstart is added only after its commands have been implemented and tested.

## References

- [Original project](https://github.com/josephmachado/beginner_de_project); retain the existing license and Git history.
- [Airflow image documentation](https://airflow.apache.org/docs/docker-stack/index.html) and [Docker Compose guide](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html).
- [Spark submission and local mode](https://spark.apache.org/docs/latest/submitting-applications.html).
- [Docker Compose configuration validation](https://docs.docker.com/reference/cli/docker/compose/config/).

Use documentation for the exact versions selected during implementation.
