with lifecycle as (
 select report_date, sum(orders) orders, sum(placed) placements,
        sum(orders) filter(where status='cancelled') cancellations
 from {{ ref('mart_lifecycle') }} group by report_date
)
select report_date
from {{ ref('mart_daily') }} d
full join {{ ref('mart_cancellations') }} x using(report_date)
full join lifecycle l using(report_date)
where d.orders is distinct from l.orders or d.orders is distinct from x.orders
 or d.placed_orders is distinct from l.placements
 or d.cancellations is distinct from coalesce(l.cancellations,0)
 or d.cancellations is distinct from x.cancellations
 or x.cancellation_rate is distinct from d.cancellations::numeric/nullif(d.orders,0)
