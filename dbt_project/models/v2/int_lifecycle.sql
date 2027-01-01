select order_id, min(event_at) as first_at,
 min(event_at) filter(where step=1) as placed_at,
 min(event_at) filter(where step=2) as confirmed_at,
 min(event_at) filter(where step=3) as shipped_at,
 min(event_at) filter(where step=4) as delivered_at,
 min(event_at) filter(where step=5) as cancelled_at
from {{ ref('fct_order_events') }} group by order_id
