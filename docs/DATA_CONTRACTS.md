# Data Contracts — Retail Customer Analytics V1

**Status: proposed contracts for you to implement, not verified application behavior.** This document expands the [README](../README.md) for the local retail-only pipeline: PostgreSQL source → Bronze snapshot → Spark → Silver Parquet → PostgreSQL analytics → Metabase. The existing AWS implementation does not satisfy these contracts yet.

V1 processes one immutable CSV snapshot. Prepare and validate the complete snapshot first; the requested business date selects which valid Silver records are published to the warehouse. This is snapshot batch processing with replay, not CDC or incremental extraction.

## 1. Record, snapshot, and execution identities

| Name | Meaning and rule |
|---|---|
| `source_file_hash` | SHA-256 of the **CSV bytes actually read**, after selecting the archive member. Do not substitute the hash of `data.zip`. Use 64 lowercase hexadecimal characters. |
| `source_row_number` | The 1-based ordinal of a **logical CSV record**, excluding the header. Assign it while parsing the file. It is not a physical text line number: quoted CSV fields can contain newlines. Do not reconstruct it from an unordered database query. |
| `source_record_id` | The string `<source_file_hash>:<source_row_number>`. It identifies one observation in one file version. |
| `pipeline_version` | The version of parsing, validation, and transformation rules. Change it when a rule change can change the output; for example, `retail-silver-v1`. |
| `prepared_snapshot_id` | The logical identity of Silver, quarantine, and their manifest: the pair `(source_file_hash, pipeline_version)`. |
| `batch_id` | A stable, readable batch label for logs and manifests. The fixture uses `fixture-retail-v1`. It does not replace the file hash as source identity. |
| `attempt_id` | One execution or retry attempt. Changing it must not create additional business records. |

Two records with identical business values still have different source ordinals. Keep both in V1. Do not deduplicate by invoice/product or by all business columns.

Changing a file, its newline encoding, or its record order changes its hash. That creates a new snapshot version; it is not permission to append another complete snapshot alongside the old one. V1 has one active source snapshot. Replacing it requires an explicit replacement/rebuild process that removes the old version's data from the scope being replaced.

## 2. Source import preserves invalid business values

Proposed table: `retail_source.purchase_raw`. Store all eight source fields as `TEXT`, plus `source_file_hash`, `source_row_number`, `source_record_id`, and `source_imported_at`. Enforce source identity uniqueness. Do not cast `InvoiceDate` to a timestamp or `UnitPrice` to a number in this raw table.

| CSV field | Proposed raw column | Rule |
|---|---|---|
| `InvoiceNo` | `invoice_number_raw` | Text identifier; preserve prefixes such as `C`. |
| `StockCode` | `stock_code_raw` | Text identifier. |
| `Description` | `description_raw` | Parse CSV quoting correctly; a comma inside a description does not create another field. |
| `Quantity` | `quantity_raw` | Preserve the original token before casting. |
| `InvoiceDate` | `invoice_date_raw` | Preserve invalid date tokens too. |
| `UnitPrice` | `unit_price_raw` | Preserve invalid numeric tokens such as `oops` too. |
| `CustomerID` | `customer_id_raw` | Preserve an empty source field; normalize it to NULL in Silver. |
| `Country` | `country_raw` | Text; do not derive currency from country. |

Source import validates the header, field count, encoding, and CSV syntax. A structurally invalid or unreadable CSV fails the import; do not publish a partial import as a ready snapshot. A structurally valid CSV record with an invalid date or price still enters the raw table so Spark can classify it.

Seeding the same file again must not create more raw source rows. The import transaction and ready metadata must let readers distinguish a completed snapshot from a failed attempt.

## 3. Bronze and full-snapshot preparation

Bronze preserves raw values and provenance. Its manifest must include the hash, source name, CSV parser settings and encoding, batch ID, UTC ingestion time, raw record count, schema version, artifact locations, and completion status.

V1 follows this order:

1. Import the complete CSV into the raw source table, preserving identities and counts.
2. Extract the complete source version into Bronze. Do not apply `WHERE invoice_date = BUSINESS_DATE` to raw text.
3. Have Spark parse and validate every Bronze record.
4. Publish one complete prepared snapshot containing valid Silver data, quarantine, and their manifest for `(source_file_hash, pipeline_version)`.
5. Select valid Silver records by the requested `purchase_date` publication window.

**An invalid event date must not become NULL and silently disappear through a date filter.** Route that record to quarantine, with its source identity, before filtering valid records by date. A record with a valid date but an invalid price also goes to quarantine, not Silver.

Reuse a completed prepared snapshot across business dates and retries. Quarantine belongs to that prepared snapshot; it must not be appended again on every daily run. Store one quarantine row per rejected source record, with an array of reason codes. A record with several errors is still one rejected record.

## 4. Silver schema and validation

Grain: **one valid logical source record within one prepared snapshot**. Output identity is `(source_file_hash, pipeline_version, source_row_number)`.

| Column | Logical type / PostgreSQL equivalent | Contract |
|---|---|---|
| `source_record_id` | string / `TEXT` | Required; source replay identity. |
| `source_file_hash` | string / `TEXT` | Required; valid source hash. |
| `source_row_number` | long / `BIGINT` | Greater than zero. |
| `pipeline_version`, `batch_id` | string / `TEXT` | Required. |
| `ingested_at` | UTC timestamp / `TIMESTAMPTZ` | Ingestion time, not event time. |
| `invoice_number` | string / `TEXT` | Trimmed and nonempty. |
| `stock_code` | string / `TEXT` | Trimmed and nonempty. |
| `description` | nullable string / `TEXT` | Missing values are allowed. |
| `quantity` | integer / `INTEGER` | Parse as an integer within the type range; nonzero; negative values are allowed. |
| `invoice_at_local` | local datetime / `TIMESTAMP WITHOUT TIME ZONE` | Valid datetime parsed using the declared source format. |
| `purchase_date` | date / `DATE` | Calendar date of `invoice_at_local`, not the DAG execution date. |
| `unit_price` | decimal / `NUMERIC(12,3)` | Nonnegative; at most three fractional digits; never silently round invalid precision or scale. |
| `line_amount` | decimal / `NUMERIC(20,3)` | `quantity × unit_price`; reject a result outside the declared output range. |
| `customer_id` | nullable string / `TEXT` | Trimmed; blank becomes NULL. Do not treat an identifier as a number for calculations. |
| `customer_key` | string / `TEXT` | Known customer: `customer:` followed by the ID. Missing customer: `unknown:`. |
| `country` | nullable string / `TEXT` | Trimmed; blank becomes NULL. |
| `currency_code` | string / `TEXT` | One declared currency in V1; the fixture uses `GBP`. |

Use decimal arithmetic in Spark and SQL. Calculating with floating point and casting the result back to decimal is insufficient. A zero unit price is allowed as a free item; zero quantity is rejected under the V1 policy. A negative unit price is unsupported and goes to quarantine instead of being converted to its absolute value. Policy changes require a new `pipeline_version`.

The archive does not contain a currency column. The fixture declares `GBP`; confirm or explicitly declare the full archive's currency assumption in its manifest before processing it. Do not infer currency from `Country` or aggregate multiple currencies into one amount metric.

Minimum proposed reason codes:

| Code | Condition |
|---|---|
| `MISSING_INVOICE_NUMBER` / `MISSING_STOCK_CODE` | A required identifier is empty after trimming. |
| `INVALID_QUANTITY` / `ZERO_QUANTITY` | Quantity cannot be parsed as an integer, overflows, or equals zero. |
| `INVALID_INVOICE_DATE` | The datetime cannot be parsed or its calendar date does not exist. |
| `INVALID_UNIT_PRICE` | Price cannot be parsed as decimal, exceeds the declared precision/scale, or is negative. |
| `AMOUNT_OUT_OF_RANGE` | Quantity multiplied by price exceeds the amount type's range. |

Quarantine preserves raw fields, source identity, pipeline version, reason codes, processing time, and nullable `purchase_date_if_valid`. Missing customer, description, or country does not automatically reject a record in V1; track missing-value rates separately.

## 5. Date semantics

- The fixture uses `%m/%d/%Y %H:%M`. For example, `01/02/2021 09:00` means **January 2**, independently of the machine locale. Validate the full archive's format before applying the same parser to it.
- The source has no timezone. V1 stores event datetimes as local timestamps and declares `source_timezone_assumption=Europe/London` in the manifest. This is a project assumption, not metadata supplied by the file. V1 does not claim to know the UTC instant of each transaction.
- Operational times such as `ingested_at`, `prepared_at`, and `published_at` use UTC. Do not derive `purchase_date` from them.
- Publication windows use `[start_date, end_date)`. The window `[2021-01-01, 2021-01-03)` selects January 1 and January 2 only.
- `BUSINESS_DATE` selects `[date, date + 1 day)`. Map Airflow's logical date to the business date explicitly; do not assume wall-clock today or `ds` is always the intended date.
- Do not assign ingestion day as the event date of an `INVALID_INVOICE_DATE` record merely to place it in a partition.

## 6. Warehouse grain and metric definitions

`fact_invoice_line` preserves Silver grain. Publish only data from the selected prepared snapshot; a rerun must not append the same source identities again. Update the selected dates' facts, marts, and publication ledger in the same PostgreSQL transaction, as described in the [Coding Guide](CODING_GUIDE.md).

| Metric | Definition over valid invoice lines |
|---|---|
| `line_count` | Number of valid source records, including sales and returns. |
| `invoice_count` | Distinct `invoice_number` count at the current grain, including return documents. Do not label it as the number of new purchases. |
| `gross_sales` | Sum of `max(line_amount, 0)`. |
| `return_amount` | Sum of `max(-line_amount, 0)`; the result is nonnegative. |
| `net_sales` | Sum of `line_amount`, equal to gross sales minus return amount. |
| `unknown_customer_line_count` | Count of valid records whose `customer_id IS NULL`. |
| `unknown_customer_net_sales` | Net sales for the `unknown:` group. |

Negative quantity with a nonnegative price creates a return. The invoice prefix `C` does not change the amount's sign by itself. V1 does not match a return to its original sale because no verified relationship has been defined. Do not remove returns or use absolute amounts when calculating net sales.

Proposed Gold tables:

- `mart_retail_daily`: unique `(purchase_date, currency_code)`.
- `mart_customer_daily`: unique `(purchase_date, currency_code, customer_key)`. Include `unknown:` when the date has valid records without a customer ID.

Customer-mart amounts and line counts must sum to the daily mart when the unknown group is included. `invoice_count` is a distinct count at its own grain: it is not generally additive across customers or dates. In this fixture, each invoice belongs to one date and customer group, so those sums happen to agree.

## 7. Canonical fixture: ten records and two valid dates

This is a **fixture specification table for you to implement**, not an existing fixture file. Other guides and tests must use this table as their single reference instead of inventing another set of expected totals.

Serialize the eight source columns in the order in section 2. Use UTF-8 without a BOM, LF line endings, a final newline, and standard CSV quoting. Every record has `Description=Fixture item` and `Country=United Kingdom`. Serialize the NULL customer below as an empty field. The displayed row ordinal is metadata, not an additional CSV column.

| Row | InvoiceNo | StockCode | Quantity | InvoiceDate raw | UnitPrice raw | CustomerID |
|---:|---|---|---:|---|---|---|
| 1 | `1001` | `A` | `1` | `01/01/2021 09:00` | `10.000` | `C101` |
| 2 | `1001` | `A` | `1` | `01/01/2021 09:00` | `10.000` | `C101` |
| 3 | `1002` | `B` | `2` | `01/01/2021 10:00` | `10.000` | `C102` |
| 4 | `1003` | `C` | `1` | `01/01/2021 11:00` | `10.000` | NULL |
| 5 | `C1004` | `A` | `-1` | `01/01/2021 12:00` | `10.000` | `C101` |
| 6 | `2001` | `A` | `3` | `01/02/2021 09:00` | `10.000` | `C101` |
| 7 | `2002` | `B` | `1` | `01/02/2021 10:00` | `15.000` | `C102` |
| 8 | `C2003` | `B` | `-1` | `01/02/2021 11:00` | `5.000` | `C102` |
| 9 | `BAD-DATE` | `D` | `1` | `02/30/2021 09:00` | `9.000` | `C103` |
| 10 | `BAD-PRICE` | `E` | `1` | `01/02/2021 12:00` | `oops` | `C103` |

Let `H` stand for the CSV's actual SHA-256 hash in examples. `H:1` means `<actual_hash>:1`; do not use the literal `H` as a real source hash. Batch label: `fixture-retail-v1`. Pipeline version: `retail-silver-v1`.

Rows 1 and 2 have identical business values but distinct identities `H:1` and `H:2`; retain both. Replaying `H:1` must not create a third record. Reject `H:9` with `INVALID_INVOICE_DATE` and no `purchase_date_if_valid`. Reject `H:10` with `INVALID_UNIT_PRICE` and `purchase_date_if_valid=2021-01-02`. Neither enters Silver or Gold.

### 7.1 Reconcile each boundary separately

| Boundary | Expected result |
|---|---|
| CSV syntax and source import | Ten logical data records; ten raw source rows; zero import errors. Both business-invalid records are imported. |
| Source → Bronze | Ten source identities produce ten Bronze identities; no event-date filter. |
| Bronze → prepared snapshot | Ten input identities equal eight valid Silver identities plus two rejected quarantine identities. |
| Valid Silver date partitions | January 1: five records. January 2: three records. Total: eight. |
| Full-window warehouse publication | Eight fact rows, two daily rows, and five customer-daily rows. |
| After replay or backfill | The counts above remain unchanged. Quarantine remains two, not four after two daily runs. |

Do not assert `source_imported_rows = valid_silver_rows`: these boundaries perform different work. Rejection counts belong to the prepared snapshot. Do not force `H:9` into January 1 or 2 to make a daily report. Snapshot quality and rejections with parseable dates can be reported separately, but rejected records are not valid transactions.

### 7.2 Expected daily results

All amounts below are decimal GBP. Compare decimal values exactly, without floating-point tolerances.

| purchase_date | line_count | invoice_count | gross_sales | return_amount | net_sales | unknown lines | unknown net |
|---|---:|---:|---:|---:|---:|---:|---:|
| `2021-01-01` | 5 | 4 | `50.000` | `10.000` | `40.000` | 1 | `10.000` |
| `2021-01-02` | 3 | 3 | `45.000` | `5.000` | `40.000` | 0 | `0.000` |
| Complete valid fixture | 8 | 7 | `95.000` | `15.000` | `80.000` | 1 | `10.000` |

### 7.3 Expected customer-daily results

| purchase_date | customer_key | line_count | invoice_count | gross_sales | return_amount | net_sales |
|---|---|---:|---:|---:|---:|---:|
| `2021-01-01` | `customer:C101` | 3 | 2 | `20.000` | `10.000` | `10.000` |
| `2021-01-01` | `customer:C102` | 1 | 1 | `20.000` | `0.000` | `20.000` |
| `2021-01-01` | `unknown:` | 1 | 1 | `10.000` | `0.000` | `10.000` |
| `2021-01-02` | `customer:C101` | 1 | 1 | `30.000` | `0.000` | `30.000` |
| `2021-01-02` | `customer:C102` | 2 | 2 | `15.000` | `5.000` | `10.000` |

Across the fixture, C101 has net sales of `40.000`, C102 has `30.000`, and unknown has `10.000`, totaling `80.000`. C103 has no mart row because both of its source records were rejected. Do not generate a zero-valued unknown row for January 2 when the mart only stores groups with valid records.

## 8. Minimum acceptance criteria before extending V1

- Source and Bronze retain all ten identities; source import does not discard the invalid date or price.
- The prepared snapshot contains exactly valid IDs `H:1` through `H:8`, rejected IDs `H:9` and `H:10`, and the expected reason codes.
- The two duplicate-looking sale records still contribute `20.000` gross sales, rather than being reduced to `10.000`.
- Publishing `[2021-01-01, 2021-01-03)` produces the exact counts and totals above.
- Republishing January 1 does not add duplicates, alter January 2, or append more quarantine records.
- Changing `pipeline_version` creates a new prepared artifact identity without accidentally mixing two rule versions in the published data.
- A failure before commit leaves published facts and marts unchanged. A retry after commit consults the publication ledger instead of publishing twice.

Only add the full archive, late-arrival scenarios, or incremental extraction after this fixture passes. If you later push event-date filtering into the source query, design prevalidation and an invalid-date quarantine route before that filter, and update the boundary reconciliations. Do not remove that requirement as an early optimization.
