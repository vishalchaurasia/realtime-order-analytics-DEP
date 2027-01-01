# Analytical contract

All data is simulated. One accepted event per event_id belongs to one order_id. Events are observations, never additive order amounts. One business order uses the highest valid accepted sequence in v2.orders. Missing milestones stay null. Cancelled orders cannot also be shipped or delivered.

All values use integer paise and display as INR. Placed value counts each order with an observed placement once, including subsequent cancellations. Average placed order value divides that sum by orders with placement. Non-cancelled value excludes currently cancelled orders. Delivered value includes only currently delivered orders. None represents recognized accounting revenue.

Reporting cohorts use the placement UTC calendar date, falling back to earliest observed event for incomplete histories. Date filters are inclusive across every mart. A later accepted placement can move an order to an earlier cohort. Delivery values describe the cohort, not cash flow on delivery day. Cancellation rate divides currently cancelled by all business orders. Conversion divides placed orders reaching a milestone by placed orders. Fulfilment is elapsed seconds from observed placement to delivery for completed orders with both timestamps. Customer and SKU comparisons aggregate orders and values on the same basis.

The v2 validator requires an exact field set. Adding city would require coordinated readers and consistent replay comparisons. Defer until a compatible rollout is approved. Historical city remains unknown. No demographics, geography, categories or payment inference.

## Lineage and grain

The container uses the existing order_analytics project with only models/v2 and its tests. Legacy raw.orders models stay outside this image. Explicit dbt source v2 resolves to capture_v2, a consistent copy of the transactional tables. Delivery outcomes stay on the operational quality page. They are excluded from order accounting.

| Model | Grain and key | Materialization |
|---|---|---|
| stg_events | accepted event_id, typed JSON attributes | view |
| stg_orders | highest accepted state per order_id | view |
| fct_order_events | event_id, many to one order_id | incremental delete+insert |
| int_lifecycle | milestone timestamps per order_id | view |
| fct_orders | order_id, latest_event_id points to event fact | rebuilt table |
| dim_date | observed report_date | view |
| dim_customers | customer_id with first order date | view |
| dim_products | sku with first order date | view |
| mart_daily | report_date | view |
| mart_customers | report_date and customer_id | view |
| mart_products | report_date and sku | view |
| mart_lifecycle | report_date and latest status | view |
| mart_cancellations | report_date | view |

Order facts join staged latest states with event facts and reconstructed milestones. Customer and SKU keys on both facts reference their dimensions. Order report_date references dim_date. Dimensions describe observed identifiers only. No slowly changing attributes exist. Model dependencies use ref. The reporting worker copies all five validated work_v2 mart views into indexed report_v2 tables in one publication transaction.

## Cutoff and reconciliation

One repeatable-read transaction captures the current orders and discovers unseen accepted event IDs. Each new event gets a monotonic capture run ID. The event fact selects later capture IDs, including backdated milestones and captures from failed runs that did not reach the fact. This assumes immutable accepted events. Discovery still scans source keys. Rebuilding small order facts and downstream publications avoids stale historical cohorts and removes the need for event-time lookback guesses.

Before publication, compare source and fact keys, enforce milestone chronology and status/value tests, then aggregate captured order amounts independently by UTC day, customer and SKU. Compare both directions with EXCEPT ALL and check event and order counts. Store checks on report_v2.runs. The isolated fixture compares all facts, dimensions and marts after incremental, repeated incremental and full rebuilds. An invalid chronology verifies rollback to the last visible publication. Only report_v2 is supported for consistent dashboard reads.
