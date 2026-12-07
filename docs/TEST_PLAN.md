# Test Plan for the Local Retail Pipeline

This document describes the tests you should implement, their order, and the evidence to collect. It is **not a report of passing tests**. The `tests/unit/`, `tests/integration/`, and `tests/e2e/` directories and pytest interfaces below are planned; the current source does not contain this test suite. Actual Docker checks already performed are recorded in [LOCAL_REVIEW.md](LOCAL_REVIEW.md).

Read [DATA_CONTRACTS.md](DATA_CONTRACTS.md) before writing assertions. Reuse its canonical fixture instead of inventing different expected numbers for each layer. Follow the implementation roadmap in the [README](../README.md).

## 1. Agree on the Boundaries First

V1 ingests an **immutable full snapshot**. It does not claim incremental extraction or CDC:

1. Source import uses a proper CSV parser and preserves business fields as text.
2. Bronze preserves the complete snapshot and its manifest. Multiple publication dates can reuse the same source version.
3. Spark validates the **entire snapshot before date filtering**. Silver and quarantine belong to a source version and a pipeline version.
4. Only valid Silver records enter the date window used to publish PostgreSQL facts and marts.

This determines reconciliation: a record with an invalid date belongs to no business date, but it must still appear in snapshot quarantine. Filtering dates before validation can silently lose that record.

Distinguish stable source-record identity, prepared-snapshot identity `(source_file_hash, pipeline_version)`, and execution attempts. A retry may receive a new attempt ID without creating new business records or a new logical publication. Commit the publication ledger in the same PostgreSQL transaction as the corresponding facts and marts.

## 2. Canonical Fixture and Expected Results

The complete fixture is defined in [DATA_CONTRACTS.md](DATA_CONTRACTS.md): 10 CSV records, batch alias `fixture-retail-v1`, and pipeline version `retail-silver-v1`. `H` denotes the actual file hash; do not hardcode the literal letter as a hash. Records `H:1` and `H:2` have identical content but represent two different source observations.

### Whole-Snapshot Reconciliation

| Measure | Expected result |
|---|---:|
| CSV records imported into source/Bronze | 10 |
| CSV structure errors in the canonical fixture | 0 |
| Valid Silver records | 8 |
| Quarantine records | 2 |
| Quarantine record `H:9` | `INVALID_INVOICE_DATE` |
| Quarantine record `H:10` | `INVALID_UNIT_PRICE` |
| Gross sales across valid records | `95.000` |
| Return amount across valid records | `15.000` |
| Net sales across valid records | `80.000` |

Assert `10 = 8 + 2` at the **complete prepared-snapshot boundary**. Record `H:9` has no valid business date; do not force it into a date partition. Record `H:10` has a valid date but an invalid price, so it is rejected before publication. Publishing the second date must not append these two rejects again.

### Gold Daily

| Business date | Valid lines | Distinct invoices | Gross sales | Return amount | Net sales | Unknown-customer net sales |
|---|---:|---:|---:|---:|---:|---:|
| `2021-01-01` | 5 | 4 | `50.000` | `10.000` | `40.000` | `10.000` |
| `2021-01-02` | 3 | 3 | `45.000` | `5.000` | `40.000` | `0.000` |

### Gold Customer Daily

| Business date | `customer_key` | Lines | Distinct invoices | Gross sales | Return amount | Net sales |
|---|---|---:|---:|---:|---:|---:|
| `2021-01-01` | `customer:C101` | 3 | 2 | `20.000` | `10.000` | `10.000` |
| `2021-01-01` | `customer:C102` | 1 | 1 | `20.000` | `0.000` | `20.000` |
| `2021-01-01` | `unknown:` | 1 | 1 | `10.000` | `0.000` | `10.000` |
| `2021-01-02` | `customer:C101` | 1 | 1 | `30.000` | `0.000` | `30.000` |
| `2021-01-02` | `customer:C102` | 2 | 2 | `15.000` | `5.000` | `10.000` |

All fixture amounts are GBP. Compare money as Decimal/SQL NUMERIC at the contract scale with **zero tolerance**. Assert the declared currency rather than inferring it from country. Do not convert to float and introduce an epsilon. Compare content by stable keys, independently of query ordering or Spark part-file names.

Do not assume distinct invoice counts are additive across every dimension: an invoice may span groups if the source contract allows it. For this fixture, assert every table cell. Reconcile customer groups to daily totals for additive measures such as line counts and amounts.

## 3. Implementation and Execution Order

| Step | Scope | Evidence needed before moving on |
|---|---|---|
| 0 | Images, configuration, and fixture | Consistent dependencies; fixed input hash and expected results |
| 1 | Unit tests for business rules | Correct parsing, keys, money, rejection routing, and windows |
| 2 | Source/Bronze/Spark integration | Real data crosses PostgreSQL, CSV, and Parquet boundaries correctly |
| 3 | PostgreSQL publication integration | Facts, marts, and ledger commit or roll back together |
| 4 | Rerun, backfill, and failure recovery | No duplicated rows or money; no changes outside the selected window |
| 5 | Airflow orchestration | Explicit manual/scheduled windows; retries preserve invariants |
| 6 | Fixture E2E and BI | Source-to-SQL/dashboard results match the canonical expectations |

Each test should use an isolated temporary directory and database/schema. Create its required state explicitly instead of relying on a previous test. Clean up only test-owned resources; do not delete development datasets, volumes, or schemas.

## 4. Unit Tests Before Airflow

| ID | Scenario to construct | Meaningful assertions |
|---|---|---|
| U01 | CSV with a quoted comma in description | Correct column count and intact description; source ordinal counts CSV records rather than splitting on commas or physical lines |
| U02 | Identical records such as `H:1` and `H:2` | Two source IDs and two invoice lines remain; no deduplication by whole-row content or `(InvoiceNo, StockCode)` |
| U03 | Price `10.000`, quantity `2`, return quantity `-1`; also `0.100 × 3` | Exact amounts; returns remain present; `0.100 × 3 = 0.300`; gross minus returns equals net |
| U04 | Valid date, `02/30/2021 09:00`, empty date, price `oops`, decimal overflow | Valid values receive the correct types; invalid values receive explicit reasons rather than silently becoming null and disappearing |
| U05 | Text customer ID, missing customer, and an ID with a leading zero | Leading zero preserved; missing customer maps to `unknown:`; its amount remains in daily totals |
| U06 | Publication date window `[2021-01-01, 2021-01-02)` using source-local purchase dates | Exact start included; next date excluded; invalid date routed to quarantine before window selection |
| U07 | Prepared snapshot published for each of the two dates | Snapshot stays at 8 valid and 2 rejected; quarantine does not grow to 4 records |
| U08 | Unchanged source file, one modified record, or reordered records | Unchanged source retains identity; modification/reordering produces a new source version; both versions are not blindly appended into active facts |

For U04, include a separate case where one record violates multiple rules. Assert one quarantine row containing the contract's array of expected reason codes. Rejected-record counts count source records, not the number of reasons.

## 5. Integration with Real PostgreSQL and Spark

Mocks can test a pure error-handling branch, but they do not establish SQL transaction behavior, NUMERIC precision, or Parquet compatibility. These tests need the actual engines and storage in the pinned local test stack.

| ID | Action | Required observations |
|---|---|---|
| I01 | Seed the source from the text fixture, then repeat the seed according to its documented policy | Exactly 10 records, including the invalid date and `oops` for downstream validation; reseeding does not produce 20; stable source IDs and hash |
| I02 | Extract the full snapshot into Bronze and read it back with its manifest | 10 records and exact raw values; matching checksum/count/source identity; consumers see only a completed snapshot |
| I03 | Run the Spark transformation and read the resulting Parquet files | Exactly 8 valid and 2 rejected records with the correct IDs/reasons; correct schema and decimal/date types; both `H:1` and `H:2` survive |
| I04 | Prepare the same source version and pipeline version again | Prepared snapshot reused or recreated with equivalent content according to contract; no appended valid/reject duplicates |
| I05 | Publish day 1, then day 2 from the same Silver snapshot | Facts grow from 5 to 8 active lines; daily has 2 rows; customer daily has 5 rows; every cell matches the expected tables |
| I06 | Query warehouse uniqueness and lineage | Unique fact grain; daily unique by `(purchase_date, currency_code)`; customer daily unique by `(purchase_date, currency_code, customer_key)`; each fact traces to its source record, source version, and pipeline version |
| I07 | Restart/recreate test services with persistent volumes | Required source data, published facts/marts/ledger, and Metabase metadata survive; startup does not silently reseed or download data |

Test malformed CSV structure separately from the canonical 10-record fixture. The V1 contract is fail-fast: import must fail explicitly without publishing a partial snapshot. Verify that no ready metadata or partial source version becomes visible. This is separate from valid CSV records with invalid business values, which remain in raw data for Spark validation.

## 6. Real Transactions and Failure Injection

Add named failpoints to your implementation or use dependency injection to raise an exception at a precise boundary. A unit test that mocks `commit()` does not prove rollback. Use real PostgreSQL and an independent connection to inspect committed state.

| ID | Failure point | Assertions after failure and retry |
|---|---|---|
| R01 | After staging, before replacing active facts | Previously published state unchanged; ledger does not claim commit; retry publishes exactly once |
| R02 | After deleting/replacing facts for the selected window, before completing marts | Raise inside the transaction; another connection still reads the complete previous state after rollback; no missing day or facts/marts version mismatch |
| R03 | Facts, marts, and ledger written, but COMMIT has not occurred | All three roll back; no successful ledger entry for an absent publication |
| R04 | COMMIT succeeds, but the process dies before reporting success | Data and ledger committed together; retry recognizes the completed logical publication without duplicating rows, money, or side effects |
| R05 | Reader queries while publisher has not committed | Reader does not see new facts combined with old marts; after commit it can read a consistent published version |

For R02/R03, collect counts, exact monetary totals, and a stable content fingerprint before failure, then compare after rollback. For R04, inject failure **after the database confirms commit**, rather than calling a pre-commit exception a lost acknowledgement.

When a reader uses multiple SELECT statements to compare facts and marts, use a suitable read transaction/snapshot or publication-version filter. Independent SELECT statements can straddle a commit; that alone does not establish a writer atomicity defect.

### File Publication Is a Separate Boundary

| ID | Failure point | Assertions |
|---|---|---|
| F01 | Process dies while writing a temporary Parquet directory | Snapshot is not marked complete; consumer never reads partial files; no successful warehouse ledger entry |
| F02 | Files complete, but manifest/completion marker not published | Orphan files may remain; consumer ignores them; retry checks checksum/identity and reuses or cleans only its attempt-owned area according to contract |
| F03 | Manifest complete, but PostgreSQL publication rolls back | Prepared files may remain; previous warehouse state unchanged; retry reuses the prepared snapshot and publishes once |
| F04 | PostgreSQL committed, but external run-status/log update fails | Retry consults the database ledger; facts/marts are not reloaded as duplicates; operational status reconciles to the committed outcome |

If the implementation uses atomic rename, verify that temporary and destination paths are on the **same filesystem**. Test consumer visibility through a completed manifest/pointer for the entire file set, not the existence of one part file. Do not treat rename across mounts as atomic.

This design has no transaction spanning PostgreSQL and the filesystem. Claim only the SQL transaction and file-publication guarantees actually tested. The boundary between them requires idempotency, the ledger, and recovery as covered by F03/F04.

## 7. Rerun, Backfill, and Source-Version Replacement

Run this sequence against an isolated test database:

1. Publish `2021-01-01`: 5 fact lines, daily net `40.000`, and three customer groups.
2. Repeat the same day/source version/pipeline version: unchanged counts, content, invoice counts, and money; quarantine remains at 2 records for the prepared snapshot.
3. Publish `2021-01-02`: day 1 unchanged; day 2 has 3 fact lines, net `40.000`, and two customer groups.
4. Backfill `[2021-01-01, 2021-01-03)`: identical results to publishing the dates separately; 8 valid lines, gross `95.000`, returns `15.000`, and net `80.000` overall.
5. Backfill only day 1 after both dates exist: the fingerprint of all day-2 facts/marts remains unchanged. This protects data outside the window.
6. Inject R02 failure for day 2, then retry: day 1 unchanged; day 2 restored to its expected results; no successful publication with missing marts.
7. Use a separate fixture variant with **one documented change**, a new source hash, and its own expected delta. Publish replacement according to contract without adding the old and new snapshots together. Keep the canonical fixture immutable.

Do not use changing `ingested_at`, attempt IDs, or part-file names as proof that rerun changed business data. Compare stable business/lineage fields according to contract. Audit-attempt counts may legitimately increase while active facts and logical publications remain unduplicated.

## 8. Airflow: Test Windows and Retry, Not Only Imports

- DAG import performs no AWS calls and no extraction/loading. It does not require upstream AWS DAG Variables. The new local stack must not load the old AWS DAG.
- Manual runs accept an explicit `business_date` or window. The same business date triggered at different clock times must target the same window. Do not derive business date from `datetime.now()` or the day someone clicks Trigger.
- For scheduled daily runs that use data intervals, configure an explicit `CronDataIntervalTimetable`. In demo UTC, assert a **24-hour interval**, the correct two boundaries, and end-exclusive behavior. Do not assume bare `@daily` always supplies a 24-hour interval or that `logical_date` always equals business date.
- Keep scheduler timezone and event-date semantics separate: the contract stores source-local event datetimes under its declared source timezone assumption. Explicitly map the scheduler interval to the `purchase_date` publication window; do not silently reinterpret raw event datetimes as UTC.
- Retry after an injected task failure must preserve R01–R04. Downstream work must not run before a valid prepared snapshot exists.
- Catchup/backfill creates only the intended windows, without accidentally scheduling every day from 2021 to the present.
- If two runs may target the same logical publication, test concurrency using two database connections/processes. Expect no duplicate active rows, no duplicate committed logical-publication ledger entry, and no mixed marts. One run may wait or be explicitly rejected.

Check these semantics against the [Airflow DAG Runs documentation](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html) for your pinned version. First test date/window rules independently, then verify them through the scheduler.

## 9. Fixture E2E and BI

An E2E test must traverse source PostgreSQL → Bronze → Spark Silver/quarantine → warehouse facts/marts. Do not replace the entire path with mocks or use two functions that repeat the same calculation as independent evidence.

Minimum acceptance:

- Actual SQL returns every expected cell in both Gold tables from section 2, rather than merely confirming that tables are nonempty.
- Quarantine contains exactly the two expected IDs/reasons. Unknown-customer money appears in both retail totals and customer daily.
- Rerun/backfill uses the same entrypoints intended for the demo and preserves the expected counts/totals.
- A real publication failure is retried successfully without losing previously published data.
- Metabase queries the analytics database/marts. Single-day and two-day filters match SQL. Gross, returns, and net use the same definitions/sign convention; both dates together have net sales `80.000`.
- Dashboard and connection metadata survive restart. A screenshot with its filter/window is presentation evidence; SQL assertions establish the numbers.

Do not seed the full archive in every CI run. Once fixture E2E passes, run full-data validation separately and retain its count/reject-reason/amount report. Do not apply the fixture's 8-valid-record expectation to the full dataset.

## 10. Planned Pytest Interfaces and Evidence

These are **examples for after you implement the tests and install compatible dependencies**, not runnable setup instructions for the current repository:

```text
pytest tests/unit -q
pytest tests/integration -q
pytest tests/e2e -q
```

Design test fixtures/session lifecycle to select the correct test stack, schema, and paths. An unavailable engine/connection must be reported as skipped or blocked with a reason, never passed. Do not use bare `make`, `make up`, `make ci`, or upstream cloud targets to execute this plan.

For each milestone verification, retain a short report:

| Evidence | Contents |
|---|---|
| Versions | Git commit; image tags/digests; Python/Java/PySpark/PostgreSQL/Airflow; architecture; `pip check` |
| Input identity | Fixture/source hash, pipeline version, batch/window; no secrets |
| Results | Test IDs executed, pass/fail/skip/blocked status, and actual commands |
| Reconciliation | Input/valid/rejected counts, exact amounts, uniqueness, and unknown-customer measures |
| Recovery | Failpoint, state before/after failure/retry, ledger, and transaction outcome |
| Limits | Components not run, remaining mocks, and whether fixture or full data was used |

Start CI with unit tests and dependency checks; add integration/E2E once the test stack is reproducible. CI formatters use check mode. The test suite must not apply Terraform, call AWS, or delete development data.

Complete this plan by collecting reproducible test results and SQL/file observations, not merely test filenames, screenshots, or healthy-container status.
