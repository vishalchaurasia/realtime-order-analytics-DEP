select coalesce(e.event_id,f.event_id) as missing_id
from {{ source('v2','events') }} e full join {{ ref('fct_order_events') }} f using(event_id)
where e.event_id is null or f.event_id is null or e.order_id<>f.order_id
union all
select coalesce(o.order_id,f.order_id)
from {{ source('v2','orders') }} o full join {{ ref('fct_orders') }} f using(order_id)
where o.order_id is null or f.order_id is null or o.event_id<>f.latest_event_id
 or o.step<>(select max(e.step) from {{ ref('fct_order_events') }} e where e.order_id=o.order_id)
