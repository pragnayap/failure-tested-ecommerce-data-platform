# Failure-Tested E-Commerce Data Platform

A local, failure-tested data pipeline for a simulated online store. It generates order events, streams them through Kafka, validates and deduplicates them, quarantines bad data, loads clean orders into DuckDB, transforms them with dbt, and shows pipeline health in a dashboard. Airflow schedules and retries the batch, and automated tests inject duplicate, late, malformed and failing-task scenarios to check the pipeline copes. Everything runs on one machine.

## Architecture

```
generator.py ──> producer.py ──> Kafka topic ecommerce_events
                 (validates)              │
                                          ▼
                                     consumer.py
                       ┌──────────────────┴──────────────────┐
                  valid, first copy                     malformed
                       │                                     │
                       ▼                                     ▼
          DuckDB: raw_events, clean_orders,           RustFS bucket "quarantine"
          daily_order_summary, pipeline_issues        (raw message + reason)
                       │
          ┌────────────┼──────────────┐
          ▼            ▼              ▼
     dbt models    Streamlit     Airflow DAG: runs the consumer, summary, dbt,
     (schema dbt)  dashboard     checks and status as one scheduled batch
```

| Component | File or folder | Role |
| --- | --- | --- |
| Event generator | `generator.py`, `order_event.py` | Builds typed events from the seed data, with duplicate, late and malformed scenarios |
| Producer | `producer.py` | Validates events and publishes them as JSON to Kafka |
| Consumer | `consumer.py`, `report.py` | Validates every message, quarantines bad ones, deduplicates by `event_id`, loads good ones, writes a report to RustFS |
| Warehouse | `warehouse.py`, `sql/` | DuckDB tables, the daily summary and the data-quality checks |
| dbt project | `ecommerce_dbt/` | Rebuilds `clean_orders`, `daily_order_summary` and `customer_order_summary` from `raw_events`, with tests |
| Orchestration | `dags/ecommerce_pipeline.py`, `pipeline_steps.py` | Airflow DAG with retries and status recording |
| Dashboard | `dashboard.py`, `dashboard_data.py` | Read-only Streamlit view of the warehouse |
| Reliability tests | `tests/test_reliability.py`, `docs/incidents/` | End-to-end failure scenarios and their incident reports |

Kafka and RustFS run locally in Docker. The consumer writes to `data/warehouse.duckdb` and to the RustFS buckets `quarantine` and `reports`.

## Setup

Requires Python 3.9 or newer and Docker.

```bash
python3 -m venv .venv          # keep the name .venv: the Airflow DAG calls .venv/bin/python
source .venv/bin/activate
pip install -r requirements.txt
```

The seed file `data/seed_orders.csv` is included in the repository, so a fresh clone can run the generator and the tests straight away. Everything else in `data/` is ignored by Git, including the warehouse file `data/warehouse.duckdb`, which the pipeline creates. See [Data](#data) for where the seed comes from.

### Quick start

From the project root, with `.venv` active:

```bash
docker compose up -d                    # Kafka on :9092, RustFS on :9000
python producer.py --count 20           # publish 20 events
python consumer.py                      # validate, quarantine, deduplicate, load into DuckDB
cd ecommerce_dbt && dbt run --profiles-dir . && dbt test --profiles-dir . && cd ..
streamlit run dashboard.py              # open the URL it prints
```

Stop the services with `docker compose down`. Add `-v` to also delete the Kafka and RustFS data.

## Run

```bash
docker compose up -d      # Kafka on :9092, RustFS on :9000
python -m pytest
python generator.py
```

`python -m pytest` runs the unit tests, which need no services. The tests in `tests/test_integration.py` use the running Kafka and RustFS services, and `tests/test_reliability.py` also needs Airflow (see [Reliability tests](#reliability-tests-and-incident-reports)). Each of these is skipped automatically if what it needs is missing. With everything running, the full suite takes about three minutes.

### Publish and consume

```bash
python producer.py --count 20    # publish valid test events to ecommerce_events
python consumer.py               # validate, quarantine, deduplicate and load into DuckDB
```

`producer.py` accepts `--count`, `--topic` and `--bootstrap-servers`. `consumer.py` accepts `--topic`, `--bootstrap-servers`, `--rustfs-url`, `--group-id`, `--warehouse` and `--max-idle-seconds` (stop after this many seconds without messages, default 10). The consumer prints the duplicate and late-event counts and the result of the warehouse checks.

The producer only publishes valid events, so malformed events reach the quarantine only if they are written to the topic by other means, as the integration tests do.

### Generator

The generator prints one JSON event per line. By default it prints 20 normal events at 5 events per second.

| Option | Meaning |
| --- | --- |
| `--normal` | Number of normal events, default 20 |
| `--duplicate` | Extra exact copies of normal events, with the same `event_id` |
| `--late` | Extra events created one day after they happened, sent in arrival order |
| `--malformed` | Extra events that break the event rules |
| `--rate` | Events per second, default 5 |

For example:

```bash
python generator.py --normal 20 --duplicate 2 --late 2 --malformed 5 --rate 10
```

## Events

`order_event.py` defines the fields and rules. Each order event covers one product line, so an order with three products has three `order_created` events with the same `order_id`.

| Type | Meaning |
| --- | --- |
| `order_created` | A product line was ordered |
| `order_updated` | The quantity of the line changed to the new value |
| `order_cancelled` | The line was cancelled |
| `customer_updated` | The customer changed. Order fields are null |

`event_time` is when the event happened in the store. `created_at` is when its record was created. Both use the dates of the historical data. Orders come from the dataset. Updates, cancellations and customer changes are simulated.

## Data

`data/seed_orders.csv` is a small derived seed file, included in the repository for reproducibility. It is a slice of the [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) dataset by Daqing Chen, UCI Machine Learning Repository, which is licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). This project credits the original dataset under that licence. The slice covers 1 to 7 December 2009. Cancellations, rows without a customer, and rows without a positive quantity and price are removed.

The original Online Retail II Excel file is **not** included in the repository. You only need it to rebuild the seed file: download the dataset, save the Excel file as `data/online_retail_II.xlsx` (Git ignores it), and run `python prepare_seed.py`.

## Warehouse and daily summary

Validated, non-duplicate order events are loaded into DuckDB (`data/warehouse.duckdb`). The SQL is in `sql/`. `daily_order_summary` has one row per business date. The business date is the UTC date of `event_time`, never the Kafka arrival time.

| Column | Definition |
| --- | --- |
| `order_count` | Distinct `order_id` values among `order_created` events on that date |
| `product_revenue` | Quantity multiplied by price for product lines of `order_created` events. Excludes postage and manual charges |
| `postage_revenue` | Same calculation for postage lines |
| `manual_charges` | Same calculation for manual charge lines |
| `cancelled_order_count` | Distinct `order_id` values among `order_cancelled` events on that date |

Rules to be aware of:

- `order_updated` events are stored in `clean_orders`, but they do not change revenue yet. Revenue uses the quantity from `order_created`.
- Cancellations do not reduce revenue. A cancelled order's revenue stays on its original order date, and the cancellation is counted on the date of the cancel event.
- Late events go into the date of their `event_time`, not the date they arrived.
- Duplicates (same `event_id`) and quarantined events are never loaded into `clean_orders`. They are recorded in `raw_events` and `pipeline_issues`.
- `customer_updated` events are kept in `raw_events` only, because they have no order fields.

### Charge-code mapping

The line type comes from the product code (`StockCode`). Any code not listed is a product.

| Line type | Codes | Description |
| --- | --- | --- |
| `postage` | `POST`, `C2`, `DOT` | Postage and carriage |
| `manual` | `M`, `D`, `BANK CHARGES`, `AMAZONFEE` | Manual and other non-product charges |
| `product` | everything else | Counted in `product_revenue` |

The seed data only contains `POST`, `C2` and `M`. The other codes are included as likely non-product codes and have not been checked against the seed data. The mapping is defined in `warehouse.py`.

## dbt

The dbt project in `ecommerce_dbt/` uses the DuckDB adapter and reads the same warehouse file. It builds three tables in a separate `dbt` schema, so they do not overwrite the pipeline's own tables:

| Model | Contents |
| --- | --- |
| `clean_orders` | Accepted order events only, parsed from the JSON in `raw_events`, first copy of each `event_id` |
| `daily_order_summary` | Same rules as the pipeline's own daily summary |
| `customer_order_summary` | Per customer: order count, product revenue, cancelled orders, first and last order date |

Run dbt from the `ecommerce_dbt` folder, with the pipeline stopped (DuckDB allows one writer at a time):

```bash
cd ecommerce_dbt
dbt run --profiles-dir .
dbt test --profiles-dir .
```

The tests check that `event_id` is unique and not null, `order_id` is not null, `event_type` is an accepted value, and `quantity` and `price` are not negative. The database path comes from `WAREHOUSE_PATH` and defaults to `../data/warehouse.duckdb`. The charge-code mapping and revenue rules exist both in `warehouse.py` and in `clean_orders.sql`, so a change must be made in both places.

## Airflow orchestration

The `ecommerce_pipeline` DAG (`dags/ecommerce_pipeline.py`) runs the pipeline as a scheduled batch. Airflow runs locally on your machine. Kafka and RustFS keep running in Docker (`docker compose up -d`). Airflow is not run in Docker because the Kafka container advertises `localhost:9092`, which other containers cannot reach.

Airflow does not run the consumer continuously. Each run reads what is on the topic, then stops. The tasks call the project's `.venv` Python and dbt, so Airflow's dependencies stay in their own environment.

### Setup

Airflow 2.10.5 is installed in its own virtual environment, separate from `.venv`. Create `.venv-airflow` once, using the constraints file published for Airflow 2.10.5 and Python 3.9:

```bash
python3 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==2.10.5" pytest \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.9.txt
```

Activate it, and set the Airflow home and DAG folder from the project root:

```bash
source .venv-airflow/bin/activate
export AIRFLOW_HOME=$PWD/.airflow
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate
```

`airflow db migrate` creates the local SQLite metadata database in `.airflow/`. Both `.venv-airflow/` and `.airflow/` are ignored by Git. Set the three `export` variables again in every new terminal. Activating the environment is optional: you can call `.venv-airflow/bin/airflow` directly instead.

> **`AIRFLOW_HOME` must point at this project's `.airflow` folder.** Airflow reads `AIRFLOW_HOME` from your shell, and the default is `~/airflow`. If you have another Airflow install there, Airflow loads that install's `airflow.cfg` instead of this project's. A configuration written for a different Airflow version can make the import fail partway through. The result is a misleading error such as `Table 'xcom' is already defined for this MetaData instance`, or a DAG list that does not show `ecommerce_pipeline`. Check with `echo $AIRFLOW_HOME` before running any `airflow` command. `tests/test_dag.py` sets `AIRFLOW_HOME` itself, so the tests do not depend on your shell. The `airflow` commands you type do.

### Run

With the environment variables set, start the scheduler in one terminal and trigger the DAG from another:

```bash
airflow scheduler                          # terminal 1, keep it running
airflow dags unpause ecommerce_pipeline    # terminal 2, DAGs start paused
airflow dags trigger ecommerce_pipeline    # run it now instead of waiting for the hourly schedule
airflow dags list-runs -d ecommerce_pipeline
```

The DAG runs hourly (`@hourly`), does not backfill, and allows one run at a time because DuckDB has a single writer. Stop the consumer and any other process that has `data/warehouse.duckdb` open before a run.

To run the whole DAG once in the foreground without the scheduler:

```bash
airflow dags test ecommerce_pipeline
```

### Task order

| Task | What it does |
| --- | --- |
| `process_kafka_events` | Reads the topic until idle. Quarantines malformed events in RustFS, deduplicates, and loads accepted events into DuckDB |
| `build_daily_summary` | Rebuilds `daily_order_summary` from `clean_orders` |
| `dbt_run` | Builds the dbt models in `ecommerce_dbt/` |
| `dbt_test` | Runs the dbt tests |
| `warehouse_checks` | Runs the SQL data-quality checks in `sql/checks.sql` |
| `record_pipeline_status` | Saves the outcome of the run in the `pipeline_runs` table |

The tasks run one after another in this order. Reading, validating and loading happen in a single pass in `process_kafka_events`, so loading into DuckDB is not a separate task.

### Retries and pipeline status

- `process_kafka_events` retries up to 2 times, waiting 10 seconds between attempts. The other tasks do not retry. A failed task stops everything after it, except `record_pipeline_status`.
- `record_pipeline_status` runs even when earlier tasks fail. It writes one row per run to `pipeline_runs` with the run id, `success` or `failed`, and the names of the failed tasks. Running the same run id again replaces its row. If anything failed, the task then fails itself so that the Airflow run shows as failed.
- To see a retry, make the first attempt fail on purpose. The first attempt fails, the task waits and retries, and the second attempt succeeds:

```bash
airflow dags test ecommerce_pipeline --conf '{"fail_first_attempts": 1}'
```

Check the recorded status with:

```bash
python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb', read_only=True).execute('select * from pipeline_runs').fetchall())"
```

### Tests

```bash
.venv-airflow/bin/python -m pytest tests/test_dag.py    # DAG structure, needs Airflow
python -m pytest                                        # skips test_dag.py when Airflow is not installed
```

### Current limitation

The controlled-failure retry was run live with `airflow dags test` against Kafka, RustFS and DuckDB, and the success path of `record_pipeline_status` was verified there. The path where a task really fails is not fully exercised live. The code that writes a `failed` row is unit-tested (`tests/test_pipeline_steps.py`), but the DAG function that detects the failed tasks and fails the run has not been run in a live Airflow run. The scheduler flow (`airflow scheduler`, `airflow dags unpause`, `airflow dags trigger`) was also not run live, only `airflow dags test`.

## Dashboard

A read-only Streamlit dashboard shows the state of the warehouse. It reads `data/warehouse.duckdb` (or the file named by the `WAREHOUSE_PATH` environment variable) and does not write to it.

```bash
streamlit run dashboard.py
```

It shows the daily order count, product revenue and cancelled orders, with postage and manual charges in a separate table. It also shows the quarantined, duplicate and late event counts, the latest successful pipeline run, and the latest failed run with whether a later run recovered it.

- The counts come from `pipeline_issues` (quarantined and duplicate) and `clean_orders` (late events, using the same one-hour rule as the pipeline). The run status comes from `pipeline_runs`.
- If the database file is missing, locked by a running pipeline, or has no data yet, the page says so instead of failing.
- A task that fails and then succeeds on an Airflow retry counts as a successful run, so it does not appear as a failure. Only runs that end in failure are listed.

## Reliability tests and incident reports

`tests/test_reliability.py` runs four failure scenarios end to end. Each one publishes events to its own Kafka topic, runs the real `ecommerce_pipeline` DAG with `airflow dags test` against its own temporary DuckDB file, and then checks what was detected, whether each event was accepted, duplicated or quarantined, whether the pipeline continued, whether a retry happened, the final warehouse and dbt totals, and the recorded pipeline status.

Needs `docker compose up -d`, `.venv-airflow`, and `airflow db migrate` run once with `AIRFLOW_HOME` set to `.airflow` (see [Airflow orchestration](#airflow-orchestration)). The test sets the Airflow environment for its own runs, so no exports are needed to run it:

```bash
python -m pytest tests/test_reliability.py -q     # about two to three minutes
```

Each scenario has a short incident report. The reports describe simulated incidents, using figures from the test runs:

| Scenario | Incident report |
| --- | --- |
| Duplicate event | [docs/incidents/01-duplicate-event.md](docs/incidents/01-duplicate-event.md) |
| Late event | [docs/incidents/02-late-event.md](docs/incidents/02-late-event.md) |
| Malformed events | [docs/incidents/03-malformed-event.md](docs/incidents/03-malformed-event.md) |
| Forced processing failure with Airflow retry | [docs/incidents/04-processing-failure-retry.md](docs/incidents/04-processing-failure-retry.md) |

## Credentials and secrets

There are no real secrets in this repository. The RustFS access key and secret are both `rustfsadmin`, a local development default set in `docker-compose.yml` and hard-coded in `consumer.py`. Docker publishes Kafka (9092) and RustFS (9000 and 9001) on all network interfaces. Do not run this setup on a shared or public network without changing the credentials and binding the ports to `127.0.0.1`. There is no `.env` file. Local data, virtual environments, the Airflow home and dbt build output are ignored by Git (see `.gitignore`).

## Limitations and future improvements

Known limitations:

- **Revenue rules are simple.** `order_updated` events do not change revenue, and cancellations do not reduce it (see [Warehouse and daily summary](#warehouse-and-daily-summary)).
- **The charge-code mapping is partly unverified.** Only `POST`, `C2` and `M` appear in the seed data.
- **Rules are duplicated** between the Python warehouse and the dbt models.
- **Late events:** the one-hour threshold is a constant in `report.py`. The late count is not stored in the warehouse. The dashboard recomputes it, and the RustFS report is overwritten on every run.
- **Quarantine is manual.** There is no replay tool for quarantined events and no alerting on quarantine counts. The producer validates before publishing, so malformed events only reach Kafka if they are written to it another way.
- **Airflow is local only,** and only `airflow dags test` was run live. The scheduler flow, a task failing after all retries, and a failure partway through a batch were not run live (see [Current limitation](#current-limitation)).
- **DuckDB has a single writer,** so the consumer, dbt, the DAG and the dashboard cannot all write at the same time. The dashboard shows a message if the file is locked.
- **Dependencies are not pinned** in `requirements.txt`. Python 3.9 is past its support window, and boto3 prints a warning about it.
- **There is no continuous integration.**

Possible future work: replay quarantined events after they are fixed, apply updates and cancellations to revenue, store late-event counts in the warehouse, alert on quarantine and duplicate rates, run Airflow in Docker (which needs Kafka to advertise a second listener), pin dependencies and move to a newer Python, and add CI.
