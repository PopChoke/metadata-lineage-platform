# Implementation plan

The release boundary is Kafka V1. This plan tracks work, not a claim that the full master prompt is already complete.

1. Audit and contract integration — inspect collector 0.2.0 API, raw contract, CI, existing tests, and docs; preserve its separate repository and interfaces.
2. Architecture and contracts — establish Python package layout, stable cluster-scoped IDs, evidence records, strict complete-snapshot input.
3. Offline vertical slice — ACL authorization inference, safe graph traversal, quality, basic impact, open exports, CLI, regression fixtures.
4. Persistence — add Elasticsearch object indexing, then run manifests, safe authoritative promotion, retrieval, consistency/history, and partial-failure recovery.
5. Identity and inference — add versioned generic/Infrabel rules and resolve only with explicit evidence; cover ACL wildcard/prefix/DENY semantics.
6. Product services — complete query, generation comparison, migration scenarios, Excel and quality interfaces.
7. Collection and integration — maintain an internal Kafka collector compatible with raw contract 1.0; validate local offline artifacts first, then authorized Kafka and Elasticsearch environments.
8. Delivery — packaging, provider-neutral CI examples, contract/integration suites, performance and operations documentation, traceability and final review.

## Immediate next action

Compare the live test's topic and ACL inventories against Kafka or Confluent CLI results with equivalent credentials. Then add query-by-resource and generation-comparison services and strengthen immutable-run and concurrency guarantees. A Kafka-to-Elasticsearch test and the synthetic Elasticsearch integration suite have passed on test clusters.

