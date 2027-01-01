select report_date, customer_id,
 count(*) as orders, count(placed_at) as placed_orders, sum(placed_value) as placed_value,
 sum(active_value) as active_value, sum(delivered_value) as delivered_value,
 sum(cancelled) as cancellations
from {{ ref('fct_orders') }} group by report_date, customer_id
