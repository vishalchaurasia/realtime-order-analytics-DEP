select report_date, cancellations,orders, cancellations::numeric/nullif(orders,0) as cancellation_rate
from {{ ref('mart_daily') }}
