select customer_id, min(report_date) as first_order_date from {{ ref('fct_orders') }} group by customer_id
