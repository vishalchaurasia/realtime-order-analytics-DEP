# Personal project | Order analytics engineering lab

These are candidate project bullets, separate from professional experience. Cite [measured results](EVIDENCE.md) and keep the local scope.

- Built a local Kafka, PySpark and PostgreSQL order pipeline with checkpoint-aware transactional persistence. Verified that replay after a post-commit failure completed in 16.487 seconds and preserved all three accepted events and one INR 125 order, then processed a fourth event.
- Developed 13 dbt models and 36 data tests with cutoff-based reconciliation. Verified incremental and full results matched on a five-event fixture and retained the last publication after a deliberate validation failure.
- Created a six-page Streamlit control center with three guarded experiment suites covering 11 scenarios. Measured throughput and latency across 108 events in three 12-second measurement windows, draining all three windows to zero backlog.

## Interview discussion

1. Walk through the gap between a database commit and Spark checkpoint completion. Explain the batch identity and offset ledger, then identify what happens if the source topic is recreated.
2. Explain why a watermark alone can hide invalid or late deliveries. Show the separate audit branch and quarantine outcomes.
3. Discuss why an earlier accepted placement changes the UTC cohort. Contrast incremental event facts with rebuilding current order facts.
4. Explain how the 5/s target produced 4.055/s including drain. Discuss small samples, trigger scheduling and why active throughput does not establish sustainable capacity.
5. Show the dashboard and discuss the security trade-off of host-confirmed experiments, shared local database credentials and missing production authentication.
