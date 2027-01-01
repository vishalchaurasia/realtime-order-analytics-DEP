with events as (
 select *, lag(event_at) over(partition by order_id order by step) as previous_at
 from {{ ref('fct_order_events') }}
)
select order_id from events where previous_at > event_at or amount_paise < 0
 or status is distinct from (array['placed','confirmed','shipped','delivered','cancelled'])[step]
union all
select order_id from {{ ref('fct_orders') }} where amount_paise < 0
 or (cancelled_at is not null and (delivered_at is not null or shipped_at is not null))
 or cancelled <> (status='cancelled')::int
 or delivered_value <> case when status='delivered' then amount_paise else 0 end
 or active_value <> case when status='cancelled' then 0 else amount_paise end
 or placed_value <> case when placed_at is null then 0 else amount_paise end
