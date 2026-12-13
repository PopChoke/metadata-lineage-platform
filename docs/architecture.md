# Architecture

```mermaid
flowchart TD
  Kafka["Kafka"] --> Collector["MLP Kafka collector"]
  Collector --> Raw["Collector contract 1.0 / offline JSON"]
  Raw --> Input["Strict normalization"]
  Input --> Metadata["Kafka metadata objects"]
  Input --> Identity["Explicit principal-to-application mappings"]
  Metadata --> Rules["Kafka ACL rule evaluation"]
  Identity --> Rules
  Rules --> Graph["Typed graph + source ACL evidence"]
  Metadata --> ES["Elasticsearch metadata registry"]
  Graph --> ES
  Graph --> Queries["Safe upstream/downstream traversal"]
  Queries --> Export["JSON / CSV / Excel / GraphML / Mermaid"]
  Queries --> Impact["Migration impact"]
  Metadata --> Quality["Quality findings"]
```

The Python package currently uses a modular-monolith boundary:

```text
mlp
├── collectors/     read-only Kafka collection and raw contract
├── ingest.py       collector contract adapter and canonicalization
├── models.py       language-neutral-in-practice immutable contracts
├── graph_io.py     common graph validation and loading for CLI and explorer
├── lineage.py      Kafka-specific ACL semantics and graph traversal
├── registry.py     focused Elasticsearch bulk persistence
├── quality.py      snapshot and evidence quality findings
├── impact.py       read-only impact report
├── exporters.py    open graph formats
├── workflow.py     metadata quality, lineage, and evidence quality orchestration
└── cli.py          orchestration and user-facing commands
```

The collector's raw contracts and canonical metadata models remain separate boundaries.
Graph consumers share validation; the explorer additionally checks that its quality report
matches the graph run. Snapshot analysis checks metadata before lineage generation and checks
lineage evidence afterwards. Evidence serialization is shared by exports, queries, and registry.

ACL edges retain native source fields, collection run, rule name/version, and limitations. A `WRITE` grant creates a principal-to-topic authorization edge; `READ` creates a topic-to-principal edge. Exact principal mappings can add application-to-topic or topic-to-application edges. Lineage traversal uses topics as dependency junctions, while principals and applications are terminal nodes. This prevents a shared principal or application from becoming an unsupported bridge between topics.

## Dependency diagram

```mermaid
flowchart LR
  CLI --> Ingest
  CLI --> Collectors
  CLI --> Quality
  CLI --> Impact
  CLI --> Exporters
  Ingest --> Models
  Lineage --> Models
  Registry --> Models
  Quality --> Models
  Impact --> Models
  Exporters --> Models
```

## Registry state

Metadata and lineage objects are written in run-scoped bulk batches. Only after every item succeeds does the publisher create a `complete` manifest. Latest-run lookups filter on completed manifests, while object documents can be streamed by run ID or generation ID. A failed bulk can leave orphan documents without a manifest; those are not complete authoritative snapshots. Elasticsearch has no multi-document transaction, so run IDs must be immutable and concurrent publication/recovery still needs operational validation.

