# Roadmap

1. Build 1. Start from PowerShell, provision raw_orders, verify healthy dependencies, growing SQL counts, persisted offsets and a readable dashboard with measured totals.
2. Build 2. Establish event identity, validate payloads, quarantine bad input and make writes replay-safe. Verify duplicate delivery, interrupted writes, restart and late events against isolated fixtures.
3. Build 3. Add pipeline controls and dashboard styling. Verify control actions preserve checkpoints and status reflects observed service health.
4. Analytics. Test existing dbt models and reconcile daily totals, product rankings and status definitions against known inputs before switching dashboard sources.
5. Operations. Verify recovery from dependency outages, expose lag and delivery failures, and document storage limits and restore procedures.
