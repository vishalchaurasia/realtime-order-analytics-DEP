# Build 2 operations

From the repository root on develop/v2 in Windows PowerShell with Docker Desktop running in Linux container mode. The first build downloads Python, Java, PySpark and JDBC/Kafka dependencies. NUL skips the legacy .env file.

```powershell
docker desktop start
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d --build
docker compose --env-file NUL -p ordersv2 -f compose.yaml ps -a
powershell -NoProfile -ExecutionPolicy Bypass -File .\smoke.ps1
Start-Process http://127.0.0.1:8501
```

Keys and topic are one-shot jobs expected to exit with code 0. Allow several minutes for the first Spark commit. The smoke check needs a running producer. A stale dashboard means no recent batch timestamp. Check the consumer and producer status before assuming an outage.

Stop without removing data, then resume unchanged containers with up.

```powershell
docker compose --env-file NUL -p ordersv2 -f compose.yaml stop
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d
```

Stop when idle. PostgreSQL data grows continuously. Preserve all named volumes. Never reset checkpoints to resolve offset errors without investigating Kafka retention and replay impact.

## Isolated Build 2 verification

Run from repository root. This stops application workers and the dashboard. It uses a unique PostgreSQL database and topic on the same lightweight services. Two Spark processes share a temporary checkpoint inside one disposable test container. FIXTURE_POST_COMMIT is intentional. Require exit code zero and the final reconciliation PASS. Fixture databases and topics remain for inspection and consume storage.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\verify.ps1
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d --build
powershell -NoProfile -ExecutionPolicy Bypass -File .\smoke.ps1
```
