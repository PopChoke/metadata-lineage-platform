# Architecture decisions

## ADR-001 — Modular Python monorepo

- **Context:** The platform needs cohesive contracts and independently testable services; the collector already has a separate, working repository and release identity.
- **Decision:** Keep this platform repository modular, with one Python distribution initially. Reuse the collector through its installed package and stable JSON contract instead of copying its source or altering its repository. Revisit multi-package distribution when an independent release cadence is demonstrated.
- **Alternatives:** Git submodule or subtree; immediate multi-repository split; one package per logical component.
- **Consequences:** One product installation is simple and contracts are easy to evolve; collector installation/release coordination currently needs explicit setup. No GitHub/GitLab-specific APIs are required by the core.
- **Limitations:** The current collector release is not integrated as a declared package dependency until a provider-independent package registry/release is selected.

## ADR-002 — Python domain contracts and stable identities

- **Context:** Kafka client, Elasticsearch, and CLI types must not leak into lineage semantics.
- **Decision:** Use small immutable dataclasses, deterministic SHA-256 namespaced IDs, and a strict adapter for collector raw contract 1.0. Scope topic and principal IDs by cluster ID (or cluster name fallback).
- **Alternatives:** Elasticsearch document IDs as domain IDs; mutable ORM models; name-only identifiers.
- **Consequences:** Core can run offline, IDs are stable across runs in a cluster, and equal names in distinct clusters remain separate.
- **Limitations:** Explicit environment is not yet a first-class namespace; fallback cluster names must be unique within the deployment.

## ADR-003 — ACLs support potential authorization only

- **Context:** Kafka ACLs do not prove observed producer/consumer traffic.
- **Decision:** Preserve each source ACL as evidence; produce typed AUTHORIZED edges only for matching topic grants. Retain principal endpoints, exclude principal nodes as graph traversal bridges, and require explicit principal-to-application mappings.
- **Alternatives:** Treat ACL grants as observed flows; infer transformations from shared identities; connect apps based on topic naming.
- **Consequences:** Outputs communicate evidence and limitations; unresolved ownership stays unresolved; shared accounts cannot fabricate topic-to-topic paths.
- **Limitations:** Runtime client observations, group/offset correlation, RBAC and external authorizers are outside this first implementation.

## ADR-004 — Elasticsearch is the required persistent registry

- **Context:** Elasticsearch is mandatory and authoritative for the product.
- **Decision:** Provide a focused adapter using the Elasticsearch Python client and bulk helper; store run-scoped metadata and generation documents with per-item error reporting. Publish a complete-run manifest only after every object bulk succeeds; latest-run lookup selects only complete manifests, and object retrieval uses streaming pagination.
- **Alternatives:** Introduce a multi-backend abstraction; treat local files as authoritative.
- **Consequences:** Offline files remain useful artifacts, but persistent publication uses Elasticsearch.
- **Limitations:** Elasticsearch does not provide a multi-document transaction. Failed writes can leave orphan documents, but without a complete manifest they are not selected as authoritative. Templates and basic persistence were tested against Elasticsearch 9.7.0; concurrent publication coordination remains outstanding and collection run IDs must be immutable.

## ADR-005 — Unified configuration and environment-supplied secrets

- **Context:** A distributable workflow needs one portable configuration without copying secrets into files.
- **Decision:** `mlp run --config` reads a validated safe YAML file for Kafka, Elasticsearch, and execution settings. CLI overrides take precedence over environment overrides, then file values, then defaults. Credentials are environment-only.
- **Alternatives:** Continue passing every option separately; store credentials in YAML; create a service-specific configuration system.
- **Consequences:** One file can be managed per deployment; the existing collector API and offline CLI remain usable independently. Registry templates are installed in an explicit separate step.
- **Limitations:** Collection remains limited to the separate collector's current SASL_SSL/PLAIN support. Relative paths resolve from the current working directory.

