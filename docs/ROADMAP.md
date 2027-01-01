# Roadmap

1. Build 1. Start from PowerShell, provision raw_orders, verify healthy dependencies, growing SQL counts, persisted offsets and a readable dashboard with measured totals.
2. Build 2. Establish event identity, validate payloads, quarantine bad input and make writes replay-safe. Verify duplicate delivery, interrupted writes, restart and late events against isolated fixtures.
3. Build 3. Add pipeline controls and dashboard styling. Verify control actions preserve checkpoints and status reflects observed service health.
4. Build 4 validated. Publish reconciled dbt marts with incremental event ingestion, historical cohort correction and failure-safe refresh.
5. Build 5 validated locally. Guarded replay, blocked persistence, small rate benchmarks, analytical comparison, resource visibility and local CI equivalents passed. Hosted workflow pending push.

Future work: longer sustained workloads, service outage drills, durable producer recovery and storage retention. No release tag yet.
