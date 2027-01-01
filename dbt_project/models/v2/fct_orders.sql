{{ config(materialized='table') }}
select l.*, o.event_id as latest_event_id, o.status, o.step, e.customer_id, e.sku, o.amount_paise,
 (coalesce(l.placed_at,l.first_at) at time zone 'UTC')::date as report_date,
 case when l.placed_at is not null then o.amount_paise else 0 end as placed_value,
 case when o.status!='cancelled' then o.amount_paise else 0 end as active_value,
 case when o.status='delivered' then o.amount_paise else 0 end as delivered_value,
 (o.status='cancelled')::int as cancelled,
 extract(epoch from l.delivered_at-l.placed_at) as fulfilment_seconds
from {{ ref('stg_orders') }} o
join {{ ref('fct_order_events') }} e using(event_id,order_id)
join {{ ref('int_lifecycle') }} l using(order_id)
