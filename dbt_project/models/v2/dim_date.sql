select distinct report_date, date_trunc('month',report_date::timestamp)::date as month_start,
 extract(isodow from report_date) as weekday from {{ ref('fct_orders') }}
