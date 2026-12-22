select
    customer_id,
    count(distinct order_id) filter (where event_type = 'order_created') as order_count,
    coalesce(sum(line_amount) filter (where event_type = 'order_created' and line_type = 'product'), 0) as product_revenue,
    count(distinct order_id) filter (where event_type = 'order_cancelled') as cancelled_order_count,
    min(event_date) filter (where event_type = 'order_created') as first_order_date,
    max(event_date) filter (where event_type = 'order_created') as last_order_date
from {{ ref('clean_orders') }}
group by customer_id
order by customer_id
