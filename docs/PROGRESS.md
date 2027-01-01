# Project progress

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

## 2027-01-01 | Build 2 validated

- Build 1 local commit e90cd44 on develop/v2. Build 2 changes remain in the working tree. No push or merge. Original ADR and audit numbering still awaits source reports.
- orders_v2, schema v2 and /state/orders_v2 active. Verified 1,128 Build 1 rows still present and both checkpoint directories visible. No backfill.
- Python compilation, Compose config, build, verify.ps1 and smoke.ps1 passed. Initial processing-time watermark failed in Spark, replaced with broker append time. Fixed test helper scope in second process.
- Separate fixture database/topic, two sequential spark-submit processes. Eight offsets produced 3 accepted, 2 duplicate, 1 invalid, 1 conflict and 1 late. Transaction error rolled back. Failure after database commit before Spark completion and subsequent restart preserved 3 events, 1 order, 12,500 paise, shipped and 2 ledger entries. Subsequent delivery advanced to delivered with 4 events and 3 batches at unchanged value.
- Dashboard test showed 16 events, 4 orders and INR 4,696. Later SQL showed 26 events, 7 orders and 2 commits. Stack running at http://127.0.0.1:8501. See RUN.md. Container memory snapshot about 899 MiB combined. Host free RAM around 809 MiB during startup. No large fixture run.
- No runtime blocker. Fixture topics and databases retained. Risks include single broker, producer exhaustion, driver collection, full-history dashboard queries and unbounded database growth. See ARCHITECTURE.md.
- Next: Build 3 pipeline controls and dashboard styling. Preserve replay and quarantine checks.

## 2027-01-01 | Build 3 validated

- Build 2 committed locally as f37d10d on develop/v2. Build 3 remains uncommitted. No push or merge. Historical ADR and audit reconciliation still open.
- PostgreSQL commands, worker heartbeats, advisory locks, bounded monitoring and five Streamlit pages active. See RUN.md and ARCHITECTURE.md. Local dashboard http://127.0.0.1:8501. Both workers left running at target 1 event/s.
- Fixed incompatible Kafka offset timeout argument. Streamlit AppTest exercised all five pages, pause, rate change and Start all. Final run measured partition 0 backlog 8 -> 27 -> 0. Earlier pass 6 -> 24 -> 0. Verified both workers stopped, restarted and resumed, same checkpoint generation and supervisor identities, subsequent batch growth and matching financial totals.
- Isolated tests passed for stale heartbeats, command timeout, duplicate process refusal and failure on missing checkpoint. Build 2 regression and transactional totals passed across two Spark processes. Final smoke growth 1,506 -> 1,517 accepted events, 390 orders and INR 889,897 at sample time. No browser screenshot inspection.
- Measured about 1,108 MiB combined containers during testing, host free RAM about 856 MiB. Keep tests sequential. Fixture databases/topics retained. Logical stops keep supervisors and Spark JVM resident. Acknowledgement timeout cannot cancel active work. No city field in v2. No runtime blocker.
- Next Build 4: dbt-powered business models and reconciliation. Reserve destructive failure injection for isolated Build 5 testing.

## 2027-01-01 | Build 4 validated

- Build 3 committed locally as 5f4c748. Build 4 in working tree on develop/v2. No push or merge. Historical ADR and audit mapping unresolved.
- Business Analytics reads report_v2 only. See ANALYTICS.md and RUN.md. Single-thread dbt runner, 15-minute default. No contract change or city inference.
- Three live publications succeeded. Run 3 took 17.04 s. 13 models and 36 tests passed, zero skips. Reconciled 3,324 events, 858 orders, 101 cancellations, INR 1,866,493 non-cancelled and INR 1,862,946 delivered. Daily, customer and SKU comparisons matched.
- Isolated repeated incremental and full-build equivalence passed after backdated placement and state changes. Invalid chronology failed as expected and preserved published tables. Scheduler due decision, lock refusal, Streamlit refresh, stale classification, all pages and smoke passed. Recovery fixture preserved INR 125. Backlog 12 -> 32 -> 0 with checkpoint retained.
- Analytics idle sample 16 MiB, final container peak 127.6 MiB. Small local data only. Capture scans source keys and copies current orders. Fixture schemas retained. No runtime blocker. Next Build 5 covers isolated outage tests, resilience and recovery procedures.

## 2027-01-01 | Build 5 validated locally

- Build 4 preserved as e3a1167 on develop/v2. Build 5 was later committed as 5dcbb5e in Phase 6.1. No push, merge or release tag. No original ADR/audit mapping found.
- Engineering Lab is page six. Host-confirmed launcher and measured results are documented in EVIDENCE.md. Recovery, Benchmark and Analytics all passed. Normal workers restored to running at 1/s. HTTP health returned ok.
- Post-commit replay 16.487 s, 3 events and INR 125 unchanged, fourth event delivered, zero financial difference. Rate windows 1/3/5 accepted 108 measured records with zero final lag. Full and repeated incremental dbt results matched. Invalid chronology retained the prior publication.
- Fresh startup verified on separate ordersfresh5 volumes. That project is stopped and its data retained. All four Python images passed pip check. dbt parsed and compiled. Five contract/unit tests and six-page navigation passed. Fixed control test timing to wait for a fresh batch after restart. Live backlog 8 -> 27 -> 0, checkpoint generation preserved, smoke growth 4,496 -> 4,506. Real screenshots in docs/screens.
- CI YAML parsed locally. GitHub execution pending approval to publish. Lab datasets retained. No capacity or unconditional exactly-once claim. Next actions are review and any separately authorized release work.

## Phase 6.1 | Approved locally

- 2027-01-01. Build 5 is 5dcbb5e. Phase 6.1 approved for local commit on develop/v2. Retain realtime-order-analytics-DEP and existing history. MIT license added for Vishal Chaurasia, 2026-2027.
- Finalized README, evidence, portfolio notes, operating guides, ignore rules and [draft release notes](RELEASE-v2.0.0.md). Removed generated dbt metadata and two logs from tracking only. Local files remain.
- Previous audit covered 10 reachable commits, 136 blobs and one annotated tag including stash history. No high-confidence live secret was identified. Historical local paths, generated identifiers, attribution and legacy example defaults remain. The audit excluded unreachable objects and remote-only history.
- Original ADR and audit numbering remain unresolved. Hosted CI was pending at local approval. Feature freeze remains active.

## Phase 6.2 | Published development branch, merge approval pending

- Created origin/develop/v2 and configured upstream tracking. Local and remote SHA verified as 6cf76d224d61fcd88a6311fb651d317fa598ddd6. Only develop/v2 was pushed.
- [Hosted validation run 53159720723](https://github.com/vishalchaurasia/realtime-order-data-platform/actions/runs/53159720723) passed on 6cf76d2. GitHub reported success for the validation job.

## Phase 6.3 | CI maintenance and pull request preparation

- Updated checkout to v7.0.1 and setup-python to v7.1.0. Python 3.11, read-only permissions and the existing validation steps remain unchanged.
- Check the new revision's hosted run separately before merge approval. No merge, release or CV changes authorized.

## Phases 6.4-6.6 | Published and renamed

- [PR #1](https://github.com/vishalchaurasia/realtime-order-data-platform/pull/1) merged into main at dae7e33aa46093c6927935e39452ffb6c763658d. [Post-merge CI](https://github.com/vishalchaurasia/realtime-order-data-platform/actions/runs/53161220319) passed. [v2.0.0](https://github.com/vishalchaurasia/realtime-order-data-platform/releases/tag/v2.0.0) is the latest stable release.
- Renamed the existing public repository in place to [vishalchaurasia/realtime-order-data-platform](https://github.com/vishalchaurasia/realtime-order-data-platform). Origin uses https://github.com/vishalchaurasia/realtime-order-data-platform.git. Local directory and Compose project names remain unchanged. Earlier names above are historical.
