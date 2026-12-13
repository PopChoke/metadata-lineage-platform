# Implementation status

Status definitions follow the master prompt. `VALIDATED` requires direct evidence; scaffolding or a successful unit test alone is not validation.

| Area | Status | Evidence / remaining work |
|---|---|---|
| Collector audit and contract | IMPLEMENTED | Collector 0.2.0 and contract 1.0 inspected in sibling repository; current collector worktree clean. |
| Canonical IDs and normalization | IMPLEMENTED | Strict contract 1.0 adapter; unit tests exercise complete and incomplete snapshots. |
| ACL evidence / basic graph | IMPLEMENTED | Exact, literal wildcard, prefixed, READ/WRITE/ALL, ALLOW/DENY; authorization is explicitly not observed traffic. |
| Shared-principal safe traversal | UNIT_TESTED | Regression test verifies no inferred topic transformation from a shared account; direct authorization remains queryable. |
| Quality and basic impact | UNIT_TESTED | Snapshot quality runs before lineage; graph evidence checks follow. Impact is currently direct-only. |
| Unified YAML configuration | INTEGRATION_TESTED | CLI/environment/file precedence and incomplete collection rejection covered by tests; `run --config` also exercised with Kafka and Elasticsearch test clusters. |
| JSON / CSV / Excel / GraphML / Mermaid | UNIT_TESTED | Workbook, filters, evidence worksheet, and spreadsheet formula-injection protection covered by tests. |
| Local visual explorer | INTEGRATION_TESTED | Loopback HTTP/API and browser interactions tested using synthetic artifacts; existing live result files accepted locally. Read-only and unauthenticated. |
| Elasticsearch publication and history lookup | INTEGRATION_TESTED | Elasticsearch 9.7.0: synthetic templates, bulk publishing, manifests, retrieval, idempotent retry, evidence and per-item failure validated. Comparison and concurrency remain open. |
| Collector live CLI integration | INTEGRATION_TESTED | `run --config` invoked the separately installed collector against a Confluent Cloud test cluster. |
| Built-in Kafka collection | UNIT_TESTED | Internal collector tested offline against raw contract 1.0; live integration of this implementation remains unvalidated. Independent package unchanged. |
| Portable full installation | IMPLEMENTED | Full wheel and built-in collector tested in a clean Windows environment without the external package; Linux wheel smoke test added to CI but not yet run for this change. |
| API, historical comparisons, migration coverage | NOT_STARTED | See roadmap and known limitations. |
| Focused automated suite | UNIT_TESTED | Offline: 64 passed, 1 opt-in live test skipped. Earlier Elasticsearch integration: 1 passed. Windows/Python 3.12. |
| Lint | VALIDATED | `python -m ruff check .`: passed. |
| Distribution build | VALIDATED | `python -m build`: wheel and source distribution built locally; explorer assets included. |
| End-to-end offline CLI | UNIT_TESTED | Synthetic contract through quality, lineage, ACL access, Excel export, and direct impact paths. |
| Wheel install | VALIDATED | Earlier clean install validated offline run and Excel export; current wheel installed separately with system dependencies and its explorer assets and server verified. |
| Local repository setup | IMPLEMENTED | `main` tracks the project's GitHub repository. The collector remains a separate package and repository. |
| Live Kafka-to-Elasticsearch workflow | INTEGRATION_TESTED | Read-only Kafka collection, publication, manifest retrieval, ACL round-trip, edge evidence, and Excel export succeeded on test clusters. Kafka CLI inventory and ACL completeness comparison remains outstanding. |
| Production readiness | DEFERRED | Do not claim until all critical gaps and acceptance criteria are evidenced. |

