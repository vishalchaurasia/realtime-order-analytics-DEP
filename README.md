# Real-Time Order Analytics & Reliability Platform

An order can generate several events, arrive out of sequence, or be replayed after a crash. This local project shows how to track fulfilment and cancellations without counting the same order value twice. It uses simulated e-commerce orders and lets you inspect the pipeline while it runs.

**Python ? Apache Kafka ? PySpark Structured Streaming ? PostgreSQL ? dbt ? Streamlit ? Docker Compose**

- **Recovery:** A controlled failure after database commit recovered in **16.487 seconds**. Replay preserved three accepted events and one INR 125 order. The next event advanced it to delivered.
- **Analytics:** **13 dbt models and 36 passing data tests** in the verified local build. An invalid lifecycle sequence blocked publication and left the previous marts available.
- **Operations:** Six dashboard pages show worker state, Kafka backlog, data quality, business metrics and experiment results.

[Quickstart](#quickstart) ? [Engineering evidence](docs/EVIDENCE.md) ? [Architecture](docs/ARCHITECTURE.md) ? [Model definitions](docs/ANALYTICS.md)

![Local pipeline overview showing worker states, order KPIs and recent batch volume](docs/screens/overview.png)

## Architecture

```mermaid
flowchart TD
  P[Python event producer] -->|Order-keyed JSON| K[Kafka KRaft]
  K --> S[PySpark Structured Streaming]
  S -->|Offsets and state| C[(Checkpoint volume)]
  S -->|Transactional batches| T[(PostgreSQL v2)]
  T -->|Consistent snapshot| D[dbt facts and dimensions]
  D --> V[Tests and reconciliation]
  V -->|Atomic publication| M[(Reporting marts)]
  M --> UI[Streamlit on localhost]
  T -->|Live metrics| UI
  UI --> Q[(Worker commands)]
  Q --> P
  Q --> S
  L[Isolated CLI experiments] -->|Run evidence| T
```

The database nodes share one PostgreSQL service. The dashboard reads live operational metrics and a separate validated analytical snapshot. Only Streamlit publishes a host port.

### Streaming and recovery

The producer assigns a stable event ID to each lifecycle step and uses the order ID as the Kafka key. Each event includes customer ID, SKU, integer paise and a UTC timestamp. Spark applies bounded deduplication and keeps a separate audit path for every offset.

PostgreSQL records delivery outcomes, accepted events, the latest valid order state and the batch marker in one transaction. The marker combines query name, checkpoint generation and batch ID. Replaying a committed batch skips its writes. Older compatible milestones can enter history without regressing the order. Invalid, conflicting and late deliveries remain inspectable.

### Business analytics

The dbt runner captures a consistent source cutoff and incrementally loads event facts by capture ID. It reconstructs lifecycle milestones and rebuilds current order facts so a backdated placement can correct a previous reporting period. Customer, SKU and UTC date dimensions support five marts covering daily activity, customers, products, lifecycle and cancellations.

Placed, non-cancelled and delivered values each count an eligible order once. They are simulated order values, not recognized accounting revenue. Reporting refreshes every 15 minutes by default, with a manual refresh option. See [business definitions and lineage](docs/ANALYTICS.md).

## Quickstart

Use Git, Windows PowerShell and Docker Desktop in Linux container mode. For a fresh clone, copy the repository URL from GitHub and check out the revision containing this README. The commands below assume that revision is available on the default branch. For local review, skip cloning and start in the current checkout.

```powershell
$repository = Read-Host "Repository clone URL"
git clone $repository order-analytics
Set-Location order-analytics
```

From the repository root, start Docker Desktop if needed, then run:

```powershell
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d --build
docker compose --env-file NUL -p ordersv2 -f compose.yaml ps -a
Start-Process http://127.0.0.1:8501
```

The first build downloads dependencies. The stack generates a local database password in a named volume. The keys and topic jobs should exit with code zero. Allow a few minutes for the first Spark batch and dbt publication. Fresh workers start automatically. On a resumed installation, use **Pipeline Controls ? Start all** if previously stopped.

To see buffering, pause the consumer briefly and watch **Live Monitoring**. Pause the producer, resume the consumer and watch backlog drain. Resume the producer afterward.

For shutdown, choose **Stop all**, wait for both workers to report stopped, then run:

```powershell
docker compose --env-file NUL -p ordersv2 -f compose.yaml stop
```

Keep the data, broker, keys and checkpoint volumes together. Use the root Compose file for this version. [Operating guide](docs/RUN.md)

## Engineering Lab

![Engineering Lab showing three recorded suites, dbt timings and resource observations](docs/screens/lab.png)

Three guarded suites cover [11 experiment scenarios](docs/EVIDENCE.md#scenario-coverage). The dashboard presents evidence and confirmation instructions. PowerShell checks host resources before launching a disposable container. The dashboard has no Docker socket or shell access.

| Target events/s | Accepted in 12 s workload | Sustained events/s including drain | Active batch events/s | Final backlog |
|---:|---:|---:|---:|---:|
| 1 | 12 | 0.851 | 2.063 | 0 |
| 3 | 36 | 2.466 | 8.847 | 0 |
| 5 | 60 | 4.055 | 21.629 | 0 |

Each short window followed four seconds of warm-up. Active speed excludes trigger waits. All three windows reconciled to zero financial discrepancy. These results characterize a single-partition local fixture with a dedicated trigger. They do not establish capacity. [Timings, latency percentiles and reproduction commands](docs/EVIDENCE.md)

## Tests and CI

Run the contract tests with Python 3.11 or 3.12. Run the smoke check with both workers active.

```powershell
python -m unittest discover -s tests -v
powershell -NoProfile -ExecutionPolicy Bypass -File .\smoke.ps1
```

The [GitHub Actions workflow](.github/workflows/validate.yml) covers compilation, unit tests, Compose validation, container dependencies, ingestion, dashboard navigation and dbt checks. Local checks passed. Hosted CI remains unverified. [Test matrix](docs/TESTING.md)

## Limits and next steps

This is a personal project for a trusted local machine. A single Kafka broker, finite retention, local checkpoints, shared database access and in-memory producer state limit recovery guarantees. Retries can exhaust, and the tested replay path does not guarantee end-to-end exactly-once delivery. Fixture data accumulates. The PowerShell guards require Windows.

Future work includes longer workloads, service-outage drills, a durable producer outbox, retention policies and authenticated operations.

## License

[MIT License](LICENSE) - Copyright 2026-2027 Vishal Chaurasia.
