# Build 5 operations

From the repository root on develop/v2 in Windows PowerShell with Docker Desktop running in Linux container mode. The first build downloads Python, Java, PySpark and JDBC/Kafka dependencies. NUL skips the legacy .env file.

```powershell
docker desktop start
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d --build
docker compose --env-file NUL -p ordersv2 -f compose.yaml ps -a
Start-Process http://127.0.0.1:8501
```

Keys and topic are one-shot jobs expected to exit with code 0. Allow several minutes for the first Spark commit. The smoke check needs a running producer. A stale dashboard means no recent batch timestamp. Check the consumer and producer status before assuming an outage.

Stop without removing data, then resume unchanged containers with up.

```powershell
docker compose --env-file NUL -p ordersv2 -f compose.yaml stop
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d
```

Stop when idle. PostgreSQL data grows continuously. Preserve all named volumes. Never reset checkpoints to resolve offset errors without investigating Kafka retention and replay impact.

## Engineering Lab

Open Engineering Lab for experiment history, comparisons and resource indicators. Select a suite and confirm to reveal its command. Run the command from the repository root. The dashboard cannot inspect Windows headroom or safely launch disposable Docker containers. Only the explicit PowerShell runner launches work. See [limits, results and commands](EVIDENCE.md) and the [test matrix](TESTING.md). The legacy verify.ps1 entry now forwards to the guarded Recovery command with -ConfirmLab.

The runner preserves current worker targets. On low memory, stop both logical workers before experimenting. If you paused or stopped them yourself, restore their prior states afterward. The analytical scheduler defers refresh while a guarded experiment owns the lock. Do not run independent direct fixture processes alongside it.

## Build 3 control center

Open http://127.0.0.1:8501 and select Pipeline Controls. Start all resumes both logical workers even after a full Compose restart if desired state was stopped. Confirm acknowledgement in command history and check the worker states. Logical stop leaves the dashboard, broker, database and supervisors available. Before stopping Docker, choose Stop all and wait for both workers to show stopped. Docker startup preserves logical targets. Start both workers before running smoke or control tests.

Live Monitoring shows actual offset backlog. Pause the producer to drain. Pause the consumer briefly to buffer. Keep pauses below retention. Rate changes apply after acknowledgement. The overview refreshes every 15 seconds and controls every 5 seconds.

Run sequentially from the repository root with both workers running. Control acceptance temporarily pauses, restarts and changes the live rate, ending at 1/s. Fault checks use a separate database and missing checkpoint path. No fixture faults are exposed through the UI.

```powershell
Get-Content test_controls.py -Raw | docker exec -i ordersv2-dashboard-1 python -u -
Get-Content test_faults.py -Raw | docker exec -i ordersv2-consumer-1 python -
powershell -NoProfile -ExecutionPolicy Bypass -File .\smoke.ps1
```

If a worker is unknown, inspect Compose status. Logical start needs a running supervisor. Never remove checkpoint files to clear a failed state. Inspect the container logs locally and preserve database and Kafka history.

## Build 4 reporting

Business Analytics shows simulated business metrics at the last successful cutoff. Refresh marts queues a single request. Save interval sets 5-120 minutes, default 15 after completion. Allow the runner poll, dbt time and a dashboard refresh. Stale means the latest attempt failed, the heartbeat is over 330 seconds old or the cutoff exceeds the interval plus five minutes. Unavailable means no successful publication. Check refresh history before trusting a stale snapshot.

Start all from Pipeline Controls if needed after Compose startup. Logical worker controls leave analytics running. Run these checks separately. Use the first only after a successful publication. The second creates isolated fixture schemas and intentionally fails one lifecycle test before verifying retained data. It leaves those schemas for inspection.

```powershell
Get-Content test_analytics_ui.py -Raw | docker exec -i ordersv2-dashboard-1 python -u -
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 -Experiment Analytics -ConfirmLab
docker compose --env-file NUL -p ordersv2 -f compose.yaml exec -T postgres psql -U pipeline -d order_analytics -c "select id,status,cutoff,finished-started as duration,checks,error from report_v2.runs order by id desc limit 5"
```

The isolated run uses independent schemas and the shared experiment lock. Use the container project for v2. The legacy batch scripts address earlier models.
