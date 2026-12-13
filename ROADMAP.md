# Roadmap

## Kafka V1 completion

1. Add complete contract schema validation and explicit environment scoping.
2. Define Elasticsearch mappings/templates, immutable run manifests, complete-run promotion, idempotent retry/recovery, retrieval and historical comparison.
3. Complete ACL semantics and versioned identity/convention rules; add ACL regression cases and unresolved identity reports.
4. Add reusable query services, Excel export, and scenario-based impact analysis.
5. Integrate and validate the collector against authorized Kafka/Confluent Cloud and Elasticsearch; report live, skipped, failed, and blocked results separately.
6. Add full unit/contract/integration tests, reproducible benchmarks, CI examples, packaging checks, operations guides and requirement traceability.

## Explicitly out of V1

Other technology collectors, Kafka Connect internals, external governance adapters, drift automation, message payload collection, and any automated migration or Kafka mutation.

