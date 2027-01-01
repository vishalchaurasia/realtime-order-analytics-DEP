# Architecture

ADR-01 through ADR-14 approved as a group in Phase 5. Delivery adjustment puts a visible working application first. The original decision titles and text were absent from the checkout. The following describes Build 1 choices pending reconciliation.

Root compose.yaml isolates ordersv2 from the legacy docker/docker-compose.yml and host PostgreSQL. One KRaft broker retains raw_orders on broker volume with a 24-hour retention target. The topic job creates one partition with replication factor one. Kafka has no host port.

The existing Python generator emits one simulated order per second. Spark 3.5.1 uses Java 17, Python 3.11, local[1], a 512 MiB driver and 15-second triggers. The state volume stores offsets at /state/raw_orders. The JDBC sink appends to raw.orders in PostgreSQL 16 (data volume). The startup SQL runs on fresh initialization only. Keys volume holds a local generated password shared by PostgreSQL, Spark and Streamlit. Keep these volumes together.

Streamlit reads committed rows directly with read-only sessions and checks Kafka metadata. Only the dashboard binds to host loopback. Existing dbt models remain downstream and optional. Raw non-cancelled value is not recognized revenue. No external authentication or production availability guarantees.
