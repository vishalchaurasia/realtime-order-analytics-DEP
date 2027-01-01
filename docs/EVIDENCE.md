# Engineering evidence

Local Windows laptop, Docker Desktop Linux VM, 8 logical CPUs, 3.72 GiB VM RAM. Results are snapshots from this project, not a capacity forecast. Experiments used separate fixture resources with application workers logically stopped. The runner never changes desired states, rates or application checkpoints.

## Scenario coverage

Eleven scenarios are grouped into three suites. They are not eleven independent suite runs.

| # | Suite | Exercised condition | Observed outcome |
|---|---|---|---|
| 1 | Recovery | Duplicate event in the same and a later batch | Two duplicate deliveries |
| 2 | Recovery | Invalid contract | Empty object quarantined |
| 3 | Recovery | Malformed JSON | Undecodable payload quarantined |
| 4 | Recovery | Same identity with changed amount | One conflict |
| 5 | Recovery | Late delivery | One late record |
| 6 | Recovery | Confirmation after shipment | State remained shipped |
| 7 | Recovery | No active consumer query | Backlog rose to two and drained |
| 8 | Recovery | Failure after commit | Replay left accepted IDs and order amount unchanged |
| 9 | Recovery | Blocked SQL write | Zero accepted events after timeout, persistence resumed |
| 10 | Analytics | Invalid milestone chronology | Failed validation retained published marts |
| 11 | Benchmark | Three bounded producer rates | All windows drained and reconciled |

The recovery and benchmark observations come from the local lab ledger and assertions in [the recovery fixture](../verify_v2.py) and [benchmark runner](../benchmark.py). The analytical comparisons use [isolated dbt fixtures](../dbt_project/runtime/check_analytics.py). The ledger itself stays in local PostgreSQL. Screenshots depict a point in time.

## Reproduce

Start the project per [RUN.md](RUN.md). Choose Engineering Lab to review each workload and inspect recorded results. To reduce contention, use Stop all, wait for both workers to stop, then run one command at a time from PowerShell. Use Start all afterward if the workers were previously running.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 -Experiment Recovery -ConfirmLab
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 -Experiment Benchmark -ConfirmLab
powershell -NoProfile -ExecutionPolicy Bypass -File .\lab.ps1 -Experiment Analytics -ConfirmLab
```

Explicit opt-in is required. Windows must have at least 512 MiB available and 5 GiB free on the project drive. The runner requires 900 MiB VM memory available at launch. It checks VM memory and container filesystem space each second and aborts below 320 MiB or 2 GiB respectively. Host headroom is checked only at launch. The Docker filesystem may report more logical free space than the Windows drive. Recovery and analytics have 240-second deadlines, benchmark 300 seconds. A PostgreSQL advisory lock serializes guarded runs with scheduled and manual dbt publication. Retry later if busy.

The disposable container exits after each run. Temporary checkpoints live under /tmp. Recovery and benchmark use unique databases on the same PostgreSQL server and separate Kafka topics. Analytics uses unique schemas. No deletion of database, volume, topic or checkpoint history. Fixtures accumulate. Inspect disk before repeats. A stale lab heartbeat is flagged, and the next lock owner marks unfinished runs interrupted. A failed run can have partial metrics.

## Replay and recovery

Lab run 1 blocked the isolated delivery table with a transaction lock. The write hit a 300 ms lock timeout and left zero accepted events. The lock was released before Spark consumed the fixture. This tests sink interruption without taking down the server.

Kafka backlog while no query was running moved 0 to 2 to 0. The second batch accepted a delayed confirmation after shipping without regressing state. An intentional exception after the database commit stopped the query before Spark completed its batch. A second spark-submit reused the same checkpoint.

| Measurement | Before replay | After replay | Next batch |
|---|---:|---:|---:|
| Accepted event IDs | 3 | 3 | 4 |
| Orders | 1 | 1 | 1 |
| State | shipped | shipped | delivered |
| Value in paise | 12500 | 12500 | 12500 |
| Batch markers | 2 | 2 | 3 |

Elapsed time from injected exception to return of the restarted replay query was 16.487 s, including JVM restart. Final outcomes were four accepted IDs, two duplicates, two invalid (including malformed JSON), one conflict and one late arrival. Financial difference was zero. Container peak was 440.9 MiB. This verifies the tested replay boundary only. The timer ends when the restarted query returns, before the subsequent delivery check.

## Bounded benchmark

Lab run 2 used one Kafka partition, Spark local[1], a three-second processing trigger and independent one-event placed orders of INR 125. The normal supervisor uses a different trigger strategy. At each target we warmed up for 4.000 s (4, 12, 20 records), drained, then generated for 12.000 s. Warm-up is excluded. Total measured records were 108. Each window had zero duplicates, rejections and financial discrepancy.

| Target/s | ACK/s | Accepted | Persisted/s in window | Wall seconds with drain | Sustained/s | Active/s | Peak to final backlog |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1.000 | 12 | 0.917 | 14.098 | 0.851 | 2.063 | 4 to 0 |
| 3 | 3.000 | 36 | 2.583 | 14.600 | 2.466 | 8.847 | 12 to 0 |
| 5 | 5.000 | 60 | 4.333 | 14.796 | 4.055 | 21.629 | 18 to 0 |

| Target/s | P50 ms | P95 ms | P99 ms | Batch durations ms | CPU % | Memory MiB | DB growth bytes |
|---:|---:|---:|---:|---|---:|---:|---:|
| 1 | 2764.4 | 3819.5 | 3819.5 | 1279,1329,1195,1300,715 | 98.3 | 444.9 | 0 |
| 3 | 2434.6 | 3885.5 | 4219.0 | 721,698,744,702,1204 | 63.3 | 468.9 | 24576 |
| 5 | 2100.7 | 3748.5 | 4348.6 | 354,378,402,383,1257 | 48.7 | 485.7 | 81920 |

Nearest-rank latency uses one monotonic clock from immediately before serialization/send to the callback after PostgreSQL commit. Throughput in-window counts those commits observed by the end of generation. Sustained includes drain. Active divides records by summed foreachBatch durations through sink writes before final commit, excluding trigger waits. Peak backlog is reconstructed from observed ACK and commit timestamps. Final backlog checks Kafka end minus the next persisted offset. CPU uses container CPU seconds divided by elapsed time, 100% per core. Memory is cgroup usage after drain, including cache. Container peak was 486.9 MiB. Storage is PostgreSQL v2 table and index allocation delta, excluding WAL, Kafka and checkpoints. Tiny samples, warm caches and coarse block allocation limit comparisons.

## dbt validation

Run 3 used identical final source content of five events and two orders. The repeated incremental build took 5.944 s with 0.1556 s in the event fact. Full build took 6.640 s with 0.1827 s in the event fact. dbt run_results supplies model time, and wall time includes capture, build, checks and publication. Facts, dimensions and all five marts matched. The repeated incremental pass had zero new rows. These timings do not establish a performance advantage.

Four successful builds each completed 13 models and 36 tests. A fifth deliberately invalid chronology failed the lifecycle test. All previously published marts remained equal. Container peak was 137.3 MiB. The live refresh ledger also showed successful runs at 13:25:00 and 13:40:10 UTC on 2027-01-01, consistent with the configured 15-minute schedule.
