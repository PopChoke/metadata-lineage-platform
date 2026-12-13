# Known limitations and blockers

- A Kafka-to-Elasticsearch workflow passed on test clusters, but the collected inventory and ACLs have not yet been compared with Kafka or Confluent CLI output. Successful collection does not establish exhaustive visibility.
- The built-in Kafka collector supports SASL_SSL/PLAIN today; Kerberos, SCRAM, topic configs, consumer groups, offsets, assignments, and collection atomicity are not present in its current contract.
- The unified YAML workflow was exercised live with Confluent Cloud and Elasticsearch; other Kafka deployments and historical on-premises environments remain unvalidated.
- The full installation includes the built-in collector and needs a compatible native Kafka client. A Linux wheel smoke test is configured in CI but has not yet been run for this change; native client compatibility must be verified on the deployment architecture.
- `normalize_collection` validates the consumed object structure and refuses partial runs; it is not yet driven by the collector's JSON Schema. Some inputs accepted by normalization, such as a section missing `error`, do not satisfy that schema.
- Elasticsearch bulk documents are run-scoped; complete-run manifests are written only after object publication succeeds, latest-complete lookup and streaming history reads are implemented. Versioned templates have been tested on Elasticsearch 9.7.0. Run comparison, cleanup and concurrent publication protocols are outstanding. A failed bulk can leave orphan documents without a complete manifest. Run IDs must be immutable.
- Application mappings are exact and operator-supplied; the included Infrabel rules intentionally contain no invented principal ownership. Naming conventions are not yet versioned/configurable beyond the mapping file.
- ACL analysis does not implement full effective-access resolution across superusers, RBAC, external authorizers, consumer-group ACLs, source-host discovery, or every Kafka version nuance. Treat output as scoped authorization evidence.
- The current impact analysis is direct-only and does not model all migration scenarios or distinguish a confirmed dependency from a potential one beyond its evidence label.
- No historical metadata comparison, REST API, performance benchmark, verified CI run, or live validation beyond the test clusters exists yet. The wheel's clean-environment installation and entry point are verified; CI examples are checked in but not run here.
- Synthetic example data is for behavior checks only; it is not Infrabel cluster evidence.

