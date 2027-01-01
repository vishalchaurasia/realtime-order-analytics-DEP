select order_id, event_id, step, status, amount_paise from {{ source('v2','orders') }}
