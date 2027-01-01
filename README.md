# Real-time order analytics

A local data engineering project for investigating simulated e-commerce orders. Operations can pause processing, see whether Kafka is buffering, inspect rejected deliveries and verify recovery. Business users can track delivery conversion, cancellations and order values without counting an order again at each lifecycle step.

![Operational overview with persisted pipeline metrics](docs/screens/overview.png)

## Fresh-clone quickstart

Use Windows PowerShell and Docker Desktop in Linux container mode. From a checkout containing Build 5 on develop/v2, run these commands at the repository root. Local commits and uncommitted changes are not available from a remote clone until published.

```powershell
git branch --show-current
docker desktop start
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d --build
docker compose --env-file NUL -p ordersv2 -f compose.yaml ps -a
Start-Process http://127.0.0.1:8501
```

The first build downloads Java, Python, Spark and connector dependencies. No cloud account, host database or manually supplied password is required. The keys and topic jobs should exit successfully. Initial processing may take minutes. Fresh volumes default to running. Existing installations preserve logical targets, so use Pipeline Controls > Start all when needed. Choose Stop all before stopping Docker.

```powershell
docker compose --env-file NUL -p ordersv2 -f compose.yaml stop
```

Use the root Compose file. The older host batch scripts and docker subdirectory are legacy paths. Preserve all named volumes, including keys and checkpoint state. See [operating instructions](docs/RUN.md).

## Architecture

```mermaid
flowchart LR
  P[Python order simulator] -->|acknowledged JSON| K[Kafka KRaft]
  K --> S[Spark Structured Streaming]
  S -->|offsets and state| V[(Checkpoint volume)]
  S -->|transactional batches| D[(PostgreSQL v2)]
  D -->|repeatable read| C[Source capture]
  C --> B[dbt staging and models]
  B --> T[Tests and reconciliation]
  T -->|atomic publication| M[(Reporting marts)]
  M --> UI[Streamlit localhost]
  D -->|operational data| UI
  UI --> Q[(PostgreSQL commands)]
  Q --> P
  Q --> S
  L[Isolated CLI experiments] -->|evidence| D
```

The producer emits versioned order events with stable event IDs, order and customer UUIDs, SKU, step, status, integer paise and UTC event time. Orders progress from placed through confirmed, shipped and delivered, or branch to cancellation. Accepted events and latest order state have distinct grains.

Spark uses bounded deduplication plus an audit path. PostgreSQL coordinates worker commands, serializes persistence and records source offsets, quarantined payloads and checkpoint-aware batch markers. Replaying a committed fixture batch preserved one order and INR 125. Single-broker availability, finite Kafka retention, producer retry exhaustion, small driver-side batches and in-memory simulator state limit guarantees. No unconditional end-to-end exactly-once claim.

The dbt runner incrementally ingests event facts, reconstructs order milestones and rebuilds small order facts. Customer, SKU and UTC date dimensions support daily, customer, product, lifecycle and cancellation marts. Order values are simulated operational measures, not recognized revenue. Metrics use the last validated cutoff. See [definitions and model grain](docs/ANALYTICS.md) and [architecture](docs/ARCHITECTURE.md).

## Engineering Lab

![Engineering Lab with actual run history](docs/screens/lab.png)

The sixth page shows actual experiment history, worker resources and confirmed PowerShell launch instructions. Windows checks host headroom before a disposable container executes. There is no dashboard shell or Docker socket. Review [methodology and measured evidence](docs/EVIDENCE.md) before running.

At target rates of 1, 3 and 5 events/s, three 12-second windows accepted 108 measured records in total. Throughput including drain was 0.851, 2.466 and 4.055 events/s respectively. All ended at zero backlog. These are small local measurements under a dedicated benchmark trigger.

## Validation and next steps

```powershell
python -m unittest discover -s tests -v
powershell -NoProfile -ExecutionPolicy Bypass -File .\smoke.ps1
```

[Testing guide](docs/TESTING.md) | [CI workflow](.github/workflows/validate.yml) | [Portfolio notes](docs/PORTFOLIO.md) | [Progress](docs/PROGRESS.md)

Future work includes retention policies for accumulated evidence, authenticated operations, a durable producer outbox and longer tests on larger hardware. This is a personal simulation, with no production or cloud deployment claim.
