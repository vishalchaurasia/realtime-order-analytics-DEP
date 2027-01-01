# Validation guide

Run one heavy check at a time. Use the root Compose project and PowerShell. Check that producer and consumer are running before live checks. The dashboard targets loopback. No production credentials are needed.

| Category | Entry point | Scope |
|---|---|---|
| Unit and event contract | tests/test_contract.py | Stable IDs, valid branches, invalid fields, timestamps and types |
| Integration | smoke.ps1 | New committed events, checkpoint files, Streamlit health and metrics |
| Worker control | test_controls.py | Changes live worker states, backlog and rate, ends running at 1/s |
| Fault handling | test_faults.py | Isolated stale heartbeat, timeout, missing checkpoint and duplicate process |
| Streaming integrity and recovery | lab.ps1 -Experiment Recovery -ConfirmLab | verify_v2.py, two Spark processes, SQL lock failure, duplicates, late and conflicting deliveries |
| Performance | lab.ps1 -Experiment Benchmark -ConfirmLab | Single-partition fixed workloads with measured latency, CPU, storage and reconciliation |
| dbt | tests/dbt_check.py | Explicit parse and compile, distinct artifact directory |
| Analytical reconciliation | lab.ps1 -Experiment Analytics -ConfirmLab | Isolated incremental and full builds, dbt tests and failed publication |
| Dashboard | tests/check_stack.py and test_analytics_ui.py | Navigation, lab instructions, real manual refresh and freshness classification |

```powershell
python -m unittest discover -s tests -v
docker compose --env-file NUL -p ordersv2 -f compose.yaml config -q
Get-Content tests/check_stack.py -Raw | docker exec -i ordersv2-dashboard-1 python -
Get-Content tests/dbt_check.py -Raw | docker exec -i ordersv2-analytics-1 python -
Get-Content test_analytics_ui.py -Raw | docker exec -i ordersv2-dashboard-1 python -
```

Use [RUN.md](RUN.md) for worker and smoke commands and [EVIDENCE.md](EVIDENCE.md) for opt-in fixtures. Do not run the failure scripts against application topics or checkpoint paths. The fixture intentionally prints FIXTURE_POST_COMMIT or a failed chronology test. Require successful runner exit and a passed experiment status.

GitHub Actions uses a disposable Ubuntu runner with read-only repository permission and a 30-minute deadline. It compiles tracked Python, runs contract tests, validates Compose, builds images, checks installed dependencies, checks fresh ingestion and dashboard navigation, and invokes dbt parse and compile. Initial reporting readiness also requires dbt build and publication. Disruptive and performance suites remain opt-in. Workflow YAML and local equivalents were checked. [Hosted validation passed on the release commit](https://github.com/vishalchaurasia/realtime-order-data-platform/actions/runs/53161220319).
