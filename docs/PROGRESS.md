# Phase 5 progress

2027-01-01 | develop/v2 | Build 1

- Phases 1-4 and ADR-01 through ADR-14 approved. Deliver the dashboard before reliability work.
- Host at preflight had 8 logical CPUs, 7.78 GiB RAM (828 MiB free), 20.67 GiB free on C, Python 3.12.1 and Java 17. Docker Desktop started with 3.72 GiB and 8 CPUs, Compose v5.1.1. Host port 5432 occupied, 9092 and 8501 free.
- Added isolated root Compose, images, durable mounts, topic job, idempotent SQL, Spark configuration, dashboard and smoke.ps1. See RUN.md for commands.
- Python compilation and Compose validation passed. Kafka and PostgreSQL healthy. Topic created. Repeated SQL initialization skipped existing objects.
- Source gap: original ADR and audit text missing from tracked Markdown. Reconcile provisional audit numbering when original reports are available.
- Next milestone after acceptance: replay safety and data quality. See ROADMAP.md.
- Build 1 acceptance passed. Left Kafka, PostgreSQL, producer, consumer and dashboard running at http://127.0.0.1:8501 (dashboard only). Keys and topic exited 0. Stop when idle using RUN.md.
- Streamlit health returned ok. AppTest verified empty waiting state before Spark. First batch wrote 254 rows. Fixed a smoke-test race between JDBC commit and checkpoint visibility. Rerun passed with growth 289 to 304, checkpoint files present, 304 distinct orders, 21 cancelled and INR 1,855,509 non-cancelled row value.
- Host memory is tight. Spark warned about missing ps in the slim image and first batch took 15.18s against a 15s trigger. Streaming continued. No crash recovery or replay guarantees tested. No runtime blocker.
