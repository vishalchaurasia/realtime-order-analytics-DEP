{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='delete+insert',
 indexes=[{'columns':['event_id'],'unique':true},{'columns':['order_id']}]) }}
select * from {{ ref('stg_events') }}
{% if is_incremental() %}
where capture_id > (select coalesce(max(capture_id),0) from {{ this }})
{% endif %}
