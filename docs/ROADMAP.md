# Implementation milestones

1. Build 1 validated the original raw_orders pipeline and live dashboard. Current runs use orders_v2.
2. Build 2 validated event identity, quarantine and transactional replay in isolated fixtures.
3. Build 3 validated logical controls, observed health and checkpoint preservation.
4. Build 4 validated. Publish reconciled dbt marts with incremental event ingestion, historical cohort correction and failure-safe refresh.
5. Build 5 validated locally. Guarded replay, blocked persistence, small rate benchmarks, analytical comparison, resource visibility and local CI equivalents passed. Hosted workflow pending push.

Future work: longer sustained workloads, service outage drills, durable producer recovery and storage retention. No release tag yet.
