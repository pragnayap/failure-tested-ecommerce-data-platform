-- Each row is one check; violations must be 0.
SELECT 'clean_orders has duplicate event_ids' AS check_name,
       count(*) AS violations
FROM (SELECT event_id FROM clean_orders GROUP BY event_id HAVING count(*) > 1)
UNION ALL
SELECT 'clean_orders row not backed by an accepted raw event',
       count(*)
FROM clean_orders c
LEFT JOIN raw_events r ON r.raw_id = c.raw_id AND r.status = 'accepted'
WHERE r.raw_id IS NULL
UNION ALL
SELECT 'accepted raw event missing from clean_orders',
       count(*)
FROM raw_events r
LEFT JOIN clean_orders c ON c.raw_id = r.raw_id
WHERE r.status = 'accepted' AND c.raw_id IS NULL
UNION ALL
SELECT 'duplicate or quarantined raw event loaded into clean_orders',
       count(*)
FROM clean_orders c
JOIN raw_events r ON r.raw_id = c.raw_id
WHERE r.status IN ('duplicate', 'quarantined')
UNION ALL
SELECT 'daily_order_summary does not match clean_orders',
       abs((SELECT coalesce(sum(order_count), 0) FROM daily_order_summary)
         - (SELECT count(DISTINCT order_id) FROM clean_orders WHERE event_type = 'order_created'))
