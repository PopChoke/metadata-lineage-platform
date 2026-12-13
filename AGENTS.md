# Repository instructions

- Kafka is the only V1 source technology. Elasticsearch is the persistent registry.
- Keep collection, normalization, inference, persistence, quality, impact, exports, and CLI boundaries separate.
- Preserve `kafka-metadata-collector` as an independent package and preserve its raw contract 1.0 and public API.
- Treat Kafka ACLs as authorization evidence, not proof of traffic. Preserve source ACLs and rule/run provenance.
- Never infer topic-to-topic transformations from a shared principal. Keep principals out of lineage traversal.
- Reject incomplete collections for authoritative processing. A missing ACL or consumer is not proof of inactivity.
- Do not add credentials, message payload collection, speculative integrations, or writes to Kafka.
- Keep core workflow runnable offline; use synthetic fixtures for tests.
- Run `python -m pytest` after behavior changes. Keep code, docs, config keys, and CLI in English.

