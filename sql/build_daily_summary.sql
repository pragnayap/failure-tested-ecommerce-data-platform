-- Orders and revenue come from order_created events; cancelled orders from
-- order_cancelled events. Each is grouped by the date of its own event_time.
-- Postage and manual charges are kept out of product_revenue.
DELETE FROM daily_order_summary;

INSERT INTO daily_order_summary
SELECT
    event_date AS order_date,
    count(DISTINCT order_id) FILTER (WHERE event_type = 'order_created'),
    coalesce(sum(line_amount) FILTER (WHERE event_type = 'order_created' AND line_type = 'product'), 0),
    coalesce(sum(line_amount) FILTER (WHERE event_type = 'order_created' AND line_type = 'postage'), 0),
    coalesce(sum(line_amount) FILTER (WHERE event_type = 'order_created' AND line_type = 'manual'), 0),
    count(DISTINCT order_id) FILTER (WHERE event_type = 'order_cancelled')
FROM clean_orders
GROUP BY event_date
ORDER BY event_date;
