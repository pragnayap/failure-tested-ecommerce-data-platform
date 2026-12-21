# Failure-Tested E-Commerce Data Platform

A local data pipeline for a simulated online store. The order event generator currently runs locally and is not connected to Kafka yet.

## Setup

Requires Python 3.11 or newer.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run

```bash
python -m pytest
python generator.py
```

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

## Revenue definition

`product_revenue` is the primary revenue metric. Postage and manual charges are reported separately.

| Field | Definition |
| --- | --- |
| `product_revenue` | Quantity multiplied by price for product lines |
| `postage_amount` | Quantity multiplied by price for postage lines, codes `POST` (postage) and `C2` (carriage) |
| `manual_charge_amount` | Quantity multiplied by price for manual charge lines, code `M` |
| `gross_invoice_value` | `product_revenue` plus `postage_amount` plus `manual_charge_amount` |

These fields will be calculated in the warehouse.
