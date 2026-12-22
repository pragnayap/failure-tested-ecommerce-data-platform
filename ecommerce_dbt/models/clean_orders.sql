-- Accepted order events only: validated, first copy of each event_id.
-- Duplicates, quarantined and non-order events are excluded by the status filter.
with parsed as (
    select
        raw_id,
        json_extract_string(payload, '$.event_id') as event_id,
        json_extract_string(payload, '$.event_type') as event_type,
        json_extract_string(payload, '$.order_id') as order_id,
        json_extract_string(payload, '$.customer_id') as customer_id,
        json_extract_string(payload, '$.product_id') as product_id,
        json_extract_string(payload, '$.quantity')::integer as quantity,
        json_extract_string(payload, '$.price')::decimal(18, 2) as price,
        cast(json_extract_string(payload, '$.event_time') as timestamptz) at time zone 'UTC' as event_time
    from {{ source('warehouse', 'raw_events') }}
    where status = 'accepted'
)

select
    event_id,
    event_type,
    order_id,
    customer_id,
    product_id,
    quantity,
    price,
    case
        when product_id in ('POST', 'C2', 'DOT') then 'postage'
        when product_id in ('M', 'D', 'BANK CHARGES', 'AMAZONFEE') then 'manual'
        else 'product'
    end as line_type,
    quantity * price as line_amount,
    event_time,
    cast(event_time as date) as event_date
from parsed
qualify row_number() over (partition by event_id order by raw_id) = 1
