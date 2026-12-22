# Failure-Tested E-Commerce Data Platform

A local data pipeline for a simulated online store.

1. The generator (`generator.py`) builds typed order events from a seed dataset, including duplicate, late and malformed scenarios.
2. The producer (`producer.py`) validates each event against `OrderEvent` and publishes the valid ones as JSON to the Kafka topic `ecommerce_events`.
3. The consumer (`consumer.py`) reads the topic and validates every message. Malformed messages are written to a quarantine bucket in RustFS with the rejection reason. Valid events are deduplicated by `event_id`, and the first copy is loaded into DuckDB.
4. DuckDB holds the raw events, clean orders, a daily order summary and a table of pipeline issues. The consumer also writes a summary of duplicate and late-event counts to RustFS.

Kafka and RustFS run locally in Docker. The consumer writes to `data/warehouse.duckdb` and to the RustFS buckets `quarantine` and `reports`.

## Setup

Requires Python 3.9 or newer and Docker.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run

```bash
docker compose up -d      # Kafka on :9092, RustFS on :9000
python -m pytest
python generator.py
```

The tests in `tests/test_integration.py` use the running Kafka and RustFS services. They are skipped if the services are not running.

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

`data/seed_orders.csv` is a slice of [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) by Daqing Chen, UCI Machine Learning Repository, licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). It covers 1 to 7 December 2009. Cancellations, rows without a customer, and rows without a positive quantity and price are removed.

To rebuild it, download the dataset, save the Excel file as `data/online_retail_II.xlsx`, and run `python prepare_seed.py`.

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
