select event_id, order_id, step, payload->>'status' as status,
 (payload->>'event_ts')::timestamptz as event_at,
 (payload->>'customer_id')::uuid as customer_id, payload->>'sku' as sku,
 (payload->>'amount_paise')::bigint as amount_paise, capture_id
from {{ source('v2','events') }}
