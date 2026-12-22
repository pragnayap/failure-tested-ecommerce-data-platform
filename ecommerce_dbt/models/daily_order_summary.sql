-- Same rules as sql/build_daily_summary.sql: business date is event_time (UTC),
-- revenue comes from order_created lines, postage and manual charges are separate.
select
    event_date as order_date,
    count(distinct order_id) filter (where event_type = 'order_created') as order_count,
    coalesce(sum(line_amount) filter (where event_type = 'order_created' and line_type = 'product'), 0) as product_revenue,
    coalesce(sum(line_amount) filter (where event_type = 'order_created' and line_type = 'postage'), 0) as postage_revenue,
    coalesce(sum(line_amount) filter (where event_type = 'order_created' and line_type = 'manual'), 0) as manual_charges,
    count(distinct order_id) filter (where event_type = 'order_cancelled') as cancelled_order_count
from {{ ref('clean_orders') }}
group by event_date
order by event_date
