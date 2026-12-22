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
