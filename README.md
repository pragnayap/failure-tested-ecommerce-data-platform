# Failure-Tested E-Commerce Data Platform

A local data pipeline for a simulated online store. This first step sends typed order events to Kafka.

## Setup

Requires Docker and Python 3.11 or newer.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
```

## Run

Start with the tests, then send 20 orders:

```bash
python -m pytest
python generator.py --limit 20
```

Read the orders back from Kafka:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 20
```

Leave out `--limit` to send every order. `--delay` sets the seconds between orders and defaults to 0.1.

Stop Kafka and clear its data:

```bash
docker compose down
```

## Data

`data/seed_orders.csv` is a slice of [Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) by Daqing Chen, UCI Machine Learning Repository, licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). It covers 1 to 7 December 2009. Cancellations, rows without a customer, and rows without a positive quantity and price are removed.

To rebuild it, download the dataset, save the Excel file as `data/online_retail_II.xlsx`, and run `python prepare_seed.py`.

## Revenue definition

`product_revenue` is the primary revenue metric. Postage and manual charges are reported separately.

| Field | Definition |
| --- | --- |
| `product_revenue` | Quantity multiplied by unit price for product lines |
| `postage_amount` | Quantity multiplied by unit price for postage lines, codes `POST` (postage) and `C2` (carriage) |
| `manual_charge_amount` | Quantity multiplied by unit price for manual charge lines, code `M` |
| `gross_invoice_value` | `product_revenue` plus `postage_amount` plus `manual_charge_amount` |

The total printed by `generator.py` is the gross invoice value. The separate fields will be calculated in the warehouse.
