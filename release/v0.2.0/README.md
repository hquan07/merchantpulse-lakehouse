# MerchantPulse Lakehouse v0.2.0 — streaming

Optional PostgreSQL payment CDC through Debezium/Kafka, append-only Iceberg CDC
Bronze, ordered state and Silver. Default batch and read-only dashboard remain
independent; Gold/dashboard are still refreshed by batch.

- [Acceptance and measured limits](ACCEPTANCE.md)
- [Build, writer handoff, monitoring, backup/recovery and maintenance](OPERATIONS.md)
- [Checksummed acceptance summary](evidence/acceptance.json), [SHA256SUMS](evidence/SHA256SUMS)
- [Demo start/stop/trace/replay/reset](../../tools/cdc/README.md)
- [P8 data/ordering contract](../../tools/cdc/ICEBERG_SINK.md)
- [Immutable batch/dashboard baseline v0.1.0](../v0.1.0/README.md)

All checks are manual. This release is a local single-host demo with one broker
and one Silver writer, not an HA/production SLA. No CI/CD, ML/DL or Gold CDC refresh.
Git tag `v0.2.0` on the release merge into main identifies publication; the
acceptance summary records tested code and does not move or replace v0.1.0.
