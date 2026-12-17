# Jaffle Shop: dbt warehouse on CDC events

dbt on PostgreSQL 16, orchestrated by Airflow. It turns the Debezium CDC events for `orders` and `payments` and the
daily `customers` export into current-state models, customer history and a Finance revenue mart.

After both batches:
- 27 of 31 Finance rows match exactly. The 4 others are on 13 Apr, explained by a payments CDC outage.
- The incremental build equals a full refresh on all 8 compared models.
- The build has 0 errors.

The design rationale is in [docs/specs/2026-12-16-jaffle-shop-dbt-design.md](docs/specs/2026-12-16-jaffle-shop-dbt-design.md).

## How to run

Prerequisite: Docker with Compose.

```bash
cp .env.example .env                  # optional: every setting has a default (ports, passwords, PII salt)
echo "AIRFLOW_UID=$(id -u)" >> .env   # Linux only
docker compose up -d --build          # postgres + airflow
```

[.env.example](.env.example) lists every setting: the Postgres and Airflow ports (change them if 5432 or 8080 are
taken), the database passwords, the Airflow uid, and `PII_HASH_SALT`, the salt for the email and phone hashes.

Data arrives by dropping files in [Landing/](Landing/). The DAG `jaffle_pipeline` checks that folder every 5
minutes:

```
check_landing (skip if no CSV) → load_landing → dbt_build
```

- **`load_landing`** ([scripts/load_raw.py](scripts/load_raw.py)) appends each CSV to `raw`, picking the table from
  the file name: `cdc_orders*`, `cdc_payments*` or `customers*`. As soon as a file is committed it is moved to
  `Landing/processed/<run_ts>/`, where `run_ts` is the UTC time of the load (e.g. `20261217T091500Z`). A file
  whose content was already loaded (same SHA-256) is moved without loading it
  again. A file that fails, or has an unknown name, stays in `Landing/` and fails the task after the others are done.
- **`dbt_build`** runs the incremental build and its tests, then the unit tests, and writes
  `build_output/<run_ts>.log`.

To reproduce the two batches, copy each batch into `Landing/` and let the schedule pick it up (or trigger the DAG to
skip the wait):

```bash
cp data/batch_1/*.csv Landing/
docker compose exec airflow airflow dags trigger jaffle_pipeline
# wait for the run to finish, then
cp data/batch_2/*.csv Landing/
docker compose exec airflow airflow dags trigger jaffle_pipeline
```

The two logs in [build_output/](build_output/) are those runs' `<run_ts>.log` files, renamed `batch_1.log` and
`batch_2.log`.

The DAG `jaffle_equivalence` (manual, or from CI) proves the incremental build equals a full refresh. It rebuilds
everything into the `*_shadow` schemas with `--full-refresh`, then runs the `tag:equivalence` tests:

```bash
docker compose exec airflow airflow dags trigger jaffle_equivalence
```

To start over, drop every schema and copy the batches back in:

```bash
docker compose exec airflow bash -c '$DBT_VENV/bin/python /opt/airflow/scripts/load_raw.py --reset'
```

Unit tests run after the build, because some read the incremental model itself (`given: this`), so it must exist.

To inspect the warehouse, connect to `localhost:5432` as user `dbt` with password `dbt`, database `warehouse`. For
example:

```sql
select * from marts.revenue_reconciliation where not is_match;
```

## Project structure, and why

```
Landing/*.csv ─(scripts/load_raw.py)─▶ raw ─▶ staging ─▶ core ─▶ marts        (pii: restricted clear text)
```

| Layer | What it holds |
|---|---|
| `raw` | Append-only copy of every file, all columns `text`, plus the source file name. New CSV columns are added automatically (`payments.gateway`). Reloading a file is a no-op. |
| `staging` | Views that cast and rename columns. `gateway` is null until the column exists. |
| `core` | [orders_events](dbt/models/core/orders_events.sql) and [payments_events](dbt/models/core/payments_events.sql): the deduplicated changelogs. [orders](dbt/models/core/orders.sql) and [payments](dbt/models/core/payments.sql): incremental current state, one row per record. [order_status_history](dbt/models/core/order_status_history.sql). [customers_history](dbt/models/core/customers_history.sql): SCD2 from snapshot [snap_customers](dbt/snapshots/snap_customers.yml), with PII hashed. |
| `marts` | [dim_customers](dbt/models/marts/dim_customers.sql) (SCD2, plus an `unknown` member), [fct_orders](dbt/models/marts/fct_orders.sql), [fct_payments](dbt/models/marts/fct_payments.sql), [daily_revenue](dbt/models/marts/daily_revenue.sql), [revenue_reconciliation](dbt/models/marts/revenue_reconciliation.sql). Contracts are enforced. |
| `pii`, `snapshots` | The only granted places with clear-text name, email and phone. |

Why it is built this way:
- **State is derived from a changelog.** Events and state can each be tested, and state can always be rebuilt from
  the events.
- **Finance's rule lives in one place,** `fct_payments.is_revenue`. `daily_revenue` only aggregates it. It is a full
  table, because a late return can change revenue on any past date.
- **The Finance comparison is a model,** [revenue_reconciliation](dbt/models/marts/revenue_reconciliation.sql): our
  numbers next to Finance's for every day and payment method, with the difference and `is_match`, so differences can
  be queried.
- **A `shadow` target** writes the same project to `<schema>_shadow`. A full refresh can then run beside the
  incremental build, which is how equivalence is proven.

## Incremental approach

**Event logs** use `append` ([cdc_event_log](dbt/macros/cdc_event_log.sql)). Each run reads events with
`ingested_at > max(ingested_at) − 3 days`, keeps the first delivery of each `event_id`, and skips ids already stored.
That removes the duplicates and the replay at the batch boundary.

**Current state** uses `merge` on the id ([cdc_current_state](dbt/macros/cdc_current_state.sql)). Each run:
1. Takes the new events and adds the stored row of each id they touch.
2. Picks the row with the highest **LSN** (ties broken by `kafka_offset`). The state comes from that row: deleted or
   not.
3. Takes the business values from the latest event that carries values, because deletes are empty.

The stored row is a candidate in step 2, so a late, stale event loses to newer state. Ordering never uses `source_ts`
(deletes carry an earlier `source_ts` than the update before them) or arrival order. The watermark is `ingested_at`,
not LSN, because batch 2 contains LSNs lower than batch 1's maximum.

**Proof that incremental equals full refresh:** the `equivalence_check` task runs a symmetric `EXCEPT ALL`
([assert_relations_equal](dbt/macros/assert_relations_equal.sql)). It compares the incremental and full-refresh
versions of 8 models: both event logs, `orders`, `payments`, `order_status_history`, `fct_orders`, `fct_payments` and
`daily_revenue`. Two columns are excluded: the run timestamp, and `customer_sk`, because the shadow snapshot only sees
the last customer export. All 8 pass ([equivalence.log](build_output/equivalence.log)).

The 3-day lookback re-reads most of batch 1, so I also ran the batch-2 build with a lookback of 0. It passed too
([equivalence_lookback0.log](build_output/equivalence_lookback0.log)). That run proves that stale events lose to the
stored row alone. A lookback of 0 is valid here because batch 2 starts after batch 1's last event.

Unit tests in [core/_unit_tests.yml](dbt/models/core/_unit_tests.yml) pin these edge cases:
- duplicate delivery;
- an out-of-order LSN;
- a stale event after a delete;
- a delete over stored values;
- the watermark.

**What could break it:**
- **An event older than the lookback:** one arriving with `ingested_at` more than 3 days behind the latest is never
  read. Correctness depends on the lookback exceeding the worst ingestion delay. Every run also re-merges that window,
  which costs compute.
- **Non-monotonic LSNs:** after a database failover or restore, or a re-snapshot (`op = r`) with older LSNs.
- **Deleted or truncated raw data.**
- **Code changes without `--full-refresh`:** a changed dedupe key or business rule.
- **Schema changes other than added columns:** renames and type changes.

## Tests

- **Finance comparison:** [assert_revenue_reconciles](dbt/tests/assert_revenue_reconciles.sql) returns every row
  of `revenue_reconciliation` that differs from `finance_daily_revenue.csv`. It is a warning, not an error: the
  4 known rows (below) are reported on every run without blocking the build, and after batch 1 nothing can match
  yet, because Finance's file covers both batches.
- **Equivalence and unit tests:** described above.
- **Keys, values and relationships:** unique, not-null, accepted values and relationships on every layer, plus the
  dbt contracts on the marts.
- **Business rules** ([tests/data_quality/](dbt/tests/data_quality/) and the model YAML files):
  - SCD2 periods with exactly one current row and no overlap;
  - `daily_revenue` equal to the sum of `fct_payments`;
  - the Finance eligibility rule and UTC order date;
  - order status transitions;
  - completeness between layers;
  - a payment-gap detector.
- **Failure handling:**
  - Logic tests fail on a single row. Source-data tests warn on any row and fail above a threshold, for example more
    than 150 fulfilled orders without a payment.
  - Failing rows are kept in schema `test_audit`, one table per test. Tests on clear-text PII store nothing.
  - Every test was checked against deliberately broken data.

## PII

- **Clear text is restricted.** Name, email and phone exist in clear only in `raw`, `staging`, `snapshots` and `pii`.
  The `analyst` role can read `core` and `marts` only. `pii_reader` can also read `pii` and `snapshots`. No role can
  read `raw` or `staging`. Grants come from dbt `+grants` and an `on-run-end` hook that grants schema usage.
- **`core` and `marts` hold derived values only:**
  - salted sha256 hashes of email and phone ([hash_pii](dbt/macros/hash_pii.sql)), with the salt taken from env
    `PII_HASH_SALT`. Joins and distinct counts still work on the hashes;
  - `display_name` as initials, `J. M.` ([mask_name](dbt/macros/mask_name.sql));
  - the email domain.
- **Tests guard it.**
  - [assert_no_clear_pii_in_open_schemas](dbt/tests/assert_no_clear_pii_in_open_schemas.sql) scans every text column
    in `core` and `marts` for email and phone patterns.
  - Another test fails if `display_name` is ever more than two initials.

## Differences from Finance

After batch 2, all 31 Finance rows match except 4 on 13 Apr:

| Date | Method | Δ orders | Δ amount |
|---|---|---:|---:|
| 2018-04-13 | bank_transfer | −10 | −131.00 |
| 2018-04-13 | coupon | −9 | −139.00 |
| 2018-04-13 | credit_card | −39 | −1,224.00 |
| 2018-04-13 | gift_card | −10 | −265.00 |
| | **total** | **−68** | **−1,759.00** |

**Most likely cause: a payments CDC outage on 13 Apr, about 10:00–14:00 UTC.**
- **No payment events in the window.** Payment events stop at 09:59:15 and resume at 14:00:15 (`source_ts`).
- **Orders kept flowing.** 67 of the 68 orders created in the window have no payment.
- **The changes were never published.** Kafka offsets are contiguous on both topics.
- **Payments are missing.** Payment ids have 83 missing values, all between 1659 and 2153.

The warehouse cannot recover these payments; the source team needs to backfill them. Until then the Finance test
warns on these 4 rows.

**After batch 1 only**, numbers differ by design, because Finance pulled after all data landed:
- Returns had not happened yet, so 10–12 Apr were $668, $693 and $807 above Finance.
- 14–16 Apr were not loaded yet.

## Assumptions and data findings

- LSN is the only reliable order. Rows tying on (`id`, `lsn`) are duplicates.
- Revenue date is the UTC date of the order's `created_at`. `amount` is cents; marts show `amount_usd`.
- A −$39 payment and three $0 successful payments are kept, as Finance includes them. A test flags them.
- Orders from customers 900–902, who are missing from every export, are non-test. They link to an `unknown` customer.
- Duplicate deliveries (242 order and 123 payment rows) and a 60-event replay between batches are deduplicated on
  `event_id`.
- 13 orders are deleted. They are kept with `is_deleted` and excluded from revenue.
- Late-arriving events: 3 batch-1 payments reference orders that arrive only in batch 2, and 3 orders' `shipped` event
  arrives after `completed`. Both resolve after batch 2; the related tests warn after batch 1.
- `payments.gateway` and the payment method `apple_pay` appear from 14 Apr. Both are handled without code changes.
- Customer history starts at the first export, with at most one version per customer per export.

## What I would add next

- **Write-audit-publish:** build into the shadow schemas, test, then swap, so a failing model is never visible.
- **Alerting:** alert on warnings and the payment-gap detector, plus a backfill runbook for CDC gaps.
- **Keep every customer export in raw,** so the SCD2 history can be rebuilt from raw.
- **CI:** run both batches and `jaffle_equivalence` on every PR, and lock the Python dependencies.
- **Observability:** volume and anomaly monitoring, and exposures for Finance dashboards.

## Build output

| Log | Result |
|---|---|
| [batch_1.log](build_output/batch_1.log): build after batch 1 | `PASS=144 WARN=8 ERROR=0` |
| [batch_2.log](build_output/batch_2.log): incremental build after batch 2 | `PASS=146 WARN=6 ERROR=0` |
| [full_refresh_shadow.log](build_output/full_refresh_shadow.log): full refresh on all data | `PASS=146 WARN=6 ERROR=0` |
| [equivalence.log](build_output/equivalence.log): incremental vs full refresh | 8 of 8 pass |

Each summary also counts the grant hook, and each build log ends with the unit-test run (17 pass). The batch-2
warnings are the known data issues: the 13 Apr outage (3 tests: the payment gap, fulfilled orders without a payment,
and the 4 Finance rows), non-positive and out-of-range amounts (2 tests), and customers missing from the export. Batch 1 adds the expected differences from Finance and the late-arriving events.
