CREATE SEQUENCE IF NOT EXISTS raw_id_seq;

-- Every message the pipeline saw, including duplicates and quarantined ones.
-- status: accepted | duplicate | quarantined | non_order (valid, but no order fields)
CREATE TABLE IF NOT EXISTS raw_events (
    raw_id    BIGINT DEFAULT nextval('raw_id_seq'),
    event_id  VARCHAR,
    status    VARCHAR NOT NULL,
    payload   VARCHAR,
    loaded_at TIMESTAMP DEFAULT current_timestamp
);

-- Validated, first-copy order events only. All times are UTC.
CREATE TABLE IF NOT EXISTS clean_orders (
    event_id    VARCHAR PRIMARY KEY,
    raw_id      BIGINT NOT NULL,
    event_type  VARCHAR NOT NULL,
    order_id    VARCHAR NOT NULL,
    customer_id VARCHAR NOT NULL,
    product_id  VARCHAR NOT NULL,
    quantity    INTEGER NOT NULL,
    price       DECIMAL(18, 2) NOT NULL,
    line_type   VARCHAR NOT NULL,   -- product | postage | manual
    line_amount DECIMAL(18, 2) NOT NULL,
    event_time  TIMESTAMP NOT NULL,
    event_date  DATE NOT NULL,      -- business date, from event_time
    created_at  TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS daily_order_summary (
    order_date            DATE PRIMARY KEY,
    order_count           INTEGER NOT NULL,
    product_revenue       DECIMAL(18, 2) NOT NULL,
    postage_revenue       DECIMAL(18, 2) NOT NULL,
    manual_charges        DECIMAL(18, 2) NOT NULL,
    cancelled_order_count INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_issues (
    issue_type  VARCHAR NOT NULL,   -- duplicate | quarantined
    event_id    VARCHAR,
    raw_id      BIGINT,
    reason      VARCHAR,
    detected_at TIMESTAMP DEFAULT current_timestamp
);

-- One row per Airflow DAG run, written by the record_pipeline_status task.
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id       VARCHAR PRIMARY KEY,
    status       VARCHAR NOT NULL,   -- success | failed
    failed_tasks VARCHAR,
    recorded_at  TIMESTAMP DEFAULT current_timestamp
);
