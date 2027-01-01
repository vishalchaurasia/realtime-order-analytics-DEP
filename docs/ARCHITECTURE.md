# Architecture

ADR-01 through ADR-14 approved as a group in Phase 5. Delivery adjustment puts a visible working application first. The original decision titles and text were absent from the checkout. The following describes Build 1 choices pending reconciliation.

Root compose.yaml isolates ordersv2 from the legacy docker/docker-compose.yml and host PostgreSQL. One KRaft broker retains raw_orders on broker volume with a 24-hour retention target. The topic job creates one partition with replication factor one. Kafka has no host port.

The existing Python generator emits one simulated order per second. Spark 3.5.1 uses Java 17, Python 3.11, local[1], a 512 MiB driver and 15-second triggers. The state volume stores offsets at /state/raw_orders. The JDBC sink appends to raw.orders in PostgreSQL 16 (data volume). The startup SQL runs on fresh initialization only. Keys volume holds a local generated password shared by PostgreSQL, Spark and Streamlit. Keep these volumes together.

Streamlit reads committed rows directly with read-only sessions and checks Kafka metadata. Only the dashboard binds to host loopback. Existing dbt models remain downstream and optional. Raw non-cancelled value is not recognized revenue. No external authentication or production availability guarantees.

## Build 2 runtime

The root Compose stack now publishes orders_v2 with broker LogAppendTime. Build 1 raw_orders, raw.orders and /state/raw_orders are left in place. No historical backfill. Current implementation choices below do not assign historical ADR numbers.

- events.py emits version 2 UUID events keyed by order. Each order uses one of 50 stable customer IDs. UUIDv5(order, step) survives delivery retries. Steps 1-4 are placed, confirmed, shipped and delivered. Cancellation (5) branches after confirmation. Money is positive integer paise. The publisher waits for all in-sync acknowledgements and exits after three failed application attempts.
- Accept UTC event timestamps from ten minutes before through two minutes after broker append time. Older events are late, excessive future skew is invalid. Backlog processing time does not change the decision.
- Spark limits a trigger to 200 offsets per source, using one partition and a ten-minute watermark on broker time for byte-level deduplication. The parallel audit branch keeps every offset. spark_repeat records the bounded detector result. PostgreSQL classifies parsed payloads independently so state expiry, serialization differences and ID collisions remain visible.
- PostgreSQL v2 schema belongs to this topic incarnation. A transaction-scoped advisory lock serializes writers. Temp staging, offset ledger, accepted events, current orders and batch marker commit together. The marker uses query name, Spark checkpoint metadata UUID and batch number. A repeated offset never creates another delivery. A new offset carrying an identical accepted event is a duplicate. Late matches take the late classification. v2.quarantine exposes persisted invalid, conflicting and late payloads.
- First accepted identity wins. Same-step replacements, changed customer/product/value and incompatible terminal branches conflict. Missing intermediate states are allowed. Older compatible steps enter history without regressing the current order. Value sums current non-cancelled orders once.
- Durable outcomes depend on retained offsets and database history. Never recreate the topic under the same name against this ledger. Producer exhaustion can lose events without an outbox. Single broker, local checkpoints, driver collection and per-event SQL target small local workloads. No unconditional end-to-end exactly-once guarantee.

## Build 3 logical control plane

The root stack still has five long-lived containers. Streamlit submits typed commands only. No Docker API access. Each worker supervisor owns a distinct PostgreSQL session advisory lock. A partial unique index limits each role to one pending command. Matching repeats share the same ID while pending or within four seconds. Conflicting pending requests are refused. All-worker submissions are atomic, individual completions are independent.

- Poll worker state and heartbeat separately from requested state. Starting, running, stopping, paused, stopped and failed are reported by the supervisor. A missing heartbeat or one older than 30 seconds displays unknown. After 120 seconds pending commands time out on the next poll. Timeout does not cancel an in-flight operation. Inspect observed state before retrying.
- Producer pause closes the Kafka client after acknowledged work. The supervisor holds the remaining lifecycle in memory. Process loss can still interrupt an order. Rate 1-5/s is a target, default 1. Acknowledgement samples are retained for about one hour while producing.
- Consumer uses sequential Spark AvailableNow runs about ten seconds apart in one warm Spark session. Pause, stop and restart wait for the current finite run to finish. The SQL sink closes on stop or restart. Start reuses /state/orders_v2 and checks generation and latest committed batch offset log before opening the query. A missing or mismatched checkpoint requires investigation. Supervisor and JVM stay resident during logical stops.
- Database triggers maintain totals in the ingestion transaction, initialized once from existing history. Per-partition backlog uses Kafka end minus one past the maximum persisted source offset including quarantine. The dashboard uses bounded history, indexed activity windows and six-second Kafka caching. Offsets from different samples can temporarily disagree. Missing or impossible offsets are unavailable.
- Batch duration starts at foreachBatch entry and excludes final commit and Spark checkpoint work. Event and broker latency use newest accepted event timestamp and newest append respectively, measured to the database batch marker. Wall-clock skew matters. Pre-upgrade timing fields are unknown.
- Local trust only. Workers and UI share the development database account. Command IDs are an operational history, not authenticated user attribution. Pausing beyond Kafka retention can cause data loss.

## Build 4 analytics

One small Python runner in the analytics container polls report_v2.settings every five seconds. A session advisory lock excludes a second owner. A coalesced manual request or elapsed interval launches a fixed single-threaded dbt build with a five-minute timeout. Completion, errors and source cutoff are recorded in report_v2.runs. Startup marks interrupted attempts failed. The dashboard reads a repeatable-read snapshot of published marts and run status, independent of dbt work. A failed build leaves the previous publication intact.

See ANALYTICS.md for metric definitions, model grain, capture IDs and reconciliation. The operational overview still reads live transaction totals. Business Analytics reflects its own cutoff. No city contract change or historical backfill.

## Build 5 Engineering Lab

Streamlit reads v2.lab and worker resource samples. Logical workers measure Python process CPU time relative to wall time and resident pages from /proc. The separate container gauge reads cgroup v2 memory.current including cache and the Spark JVM. Host measurements come from the opt-in PowerShell runner. No new long-lived service or Docker socket is used.

lab.ps1 checks host resources, then starts a one-off instance of the consumer or analytics image. lab.py selects fixed subprocess arguments and holds advisory lock 202712 across the experiment. The reporting scheduler takes the same lock before production refresh. Each suite writes expected outcomes, configuration, observed results, timestamps and status to PostgreSQL. Workload identities and limitations are in EVIDENCE.md. No failure injection targets the normal business tables or normal checkpoint.
