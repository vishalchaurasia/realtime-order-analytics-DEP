# v2.0.0 release notes ? Draft

**Unpublished.** Local preparation is approved. Push authorization is pending. No v2 release tag has been created.

## Summary

This version turns the original local order stream into a reproducible learning environment for investigating delivery failures and reconciling simulated business metrics. The six-page Streamlit dashboard covers Overview, Pipeline Controls, Live Monitoring, Data Quality, Business Analytics and Engineering Lab.

## Changes since v1.0.0

- The root Compose project runs a KRaft broker, PostgreSQL, supervised producer and Spark workers, Streamlit and a single-threaded dbt runner. The earlier Compose file used ZooKeeper and assumed host-side components.
- Versioned lifecycle events distinguish order and event identity. A delivery ledger and quarantine retain duplicates and rejected inputs. PostgreSQL commits staged outcomes, current order state and a checkpoint-aware batch marker together.
- Logical worker controls support pause, resume, restart and rate changes. Backlog compares Kafka end offsets with persisted source progress.
- The analytical project separates event and order facts, reconstructs UTC cohorts and publishes five validated marts. Reporting retains the last successful snapshot on failure.
- Engineering Lab exposes measured results from three opt-in suites covering 11 scenarios. The CLI checks host resources and launches isolated fixtures.

## Verified locally

- In the post-commit recovery test, a restarted Spark process replayed the same checkpoint in 16.487 seconds, preserving three accepted events and INR 125. A fourth event completed delivery.
- The successful dbt build ran 13 models and 36 passing tests. Repeated incremental and full results matched on a five-event fixture. A deliberately invalid chronology prevented publication.
- Three 12-second windows accepted 108 measured events with zero final backlog and zero financial discrepancy. At a target of 5/s the observed sustained rate was 4.055/s including drain.

See [evidence and methodology](EVIDENCE.md) for the fixture scope. Hosted CI has not been verified.

## Installation and migration

After publication, clone the approved revision and follow the [Windows quickstart](../README.md#quickstart). From the repository root with Docker Desktop running:

```powershell
docker compose --env-file NUL -p ordersv2 -f compose.yaml up -d --build
Start-Process http://127.0.0.1:8501
```

The v2 event contract and checkpoint are incompatible with the legacy raw order stream. The new path uses orders_v2, PostgreSQL schema v2 and /state/orders_v2. It does not backfill raw.orders or reuse old offsets. Preserve prior databases, broker storage, credentials and checkpoints. Do not point the new consumer at legacy state. Existing users should review [architecture](ARCHITECTURE.md) before switching. Use root Compose and its container dependencies instead of the legacy host requirements and scripts.

## License

[MIT](../LICENSE)

## Limitations

Simulated inputs, one broker, finite retention and local state. No production availability or unconditional delivery guarantee. Short measurements do not establish maximum throughput. Fixture data requires storage. Windows is required for the guarded lab launcher.

## Suggested GitHub metadata

**Description**

Local order analytics platform with Kafka, PySpark, PostgreSQL, dbt and Streamlit. Explore checkpoint replay, data quality, validated marts and measured recovery.

**Topics**

`data-engineering` `apache-kafka` `pyspark` `structured-streaming` `postgresql` `dbt` `streamlit` `docker-compose` `dimensional-modeling` `data-quality` `fault-injection` `benchmarking`
