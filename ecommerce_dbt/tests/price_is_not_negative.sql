select event_id, price from {{ ref('clean_orders') }} where price < 0
