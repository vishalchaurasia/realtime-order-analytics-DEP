# Audit

Provisional IDs for observations verified against the local baseline. The prior F-01 through F-19 report was unavailable. Reconcile numbering before using these IDs for historical traceability.

| ID | Observation | Build 1 disposition |
|---|---|---|
| F-01 | Legacy Compose includes only Kafka and ZooKeeper | Separate full stack |
| F-02 | Fixed container names can clash | Project scope |
| F-03 | Host-only advertised broker address | Internal DNS |
| F-04 | Topic auto-creation disabled without provisioning | Topic job |
| F-05 | No broker readiness gate | Metadata probe |
| F-06 | No Compose database | Isolated PostgreSQL |
| F-07 | Unconditional database creation | Guarded SQL |
| F-08 | No schema readiness gate | Probe raw.orders |
| F-09 | No explicit Kafka data mount | Named volume |
| F-10 | Relative Spark checkpoint | Named volume |
| F-11 | Runtime connector resolution | Image build |
| F-12 | Producer does not check delivery futures | Pending |
| F-13 | Malformed JSON can yield null fields | Pending quarantine |
| F-14 | Deduplication limited to one batch | Pending |
| F-15 | Watermark alone does not remove duplicates | Pending |
| F-16 | JDBC append can replay committed rows | Pending |
| F-17 | No unique order constraint | Review event identity first |
| F-18 | No Streamlit application | Raw metrics dashboard |
| F-19 | Single broker has no redundancy | Local development only |
