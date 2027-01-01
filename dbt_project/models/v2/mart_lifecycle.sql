select report_date,status,count(*) as orders,count(placed_at) as placed,
 count(confirmed_at) filter(where placed_at is not null) as confirmed,
 count(shipped_at) filter(where placed_at is not null) as shipped,
 count(delivered_at) filter(where placed_at is not null) as delivered,
 sum(fulfilment_seconds) as seconds_total, count(fulfilment_seconds) as measured
from {{ ref('fct_orders') }} group by report_date,status
