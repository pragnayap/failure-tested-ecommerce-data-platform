-- Returns the rows that break the rule; the test passes when there are none.
select event_id, quantity from {{ ref('clean_orders') }} where quantity < 0
