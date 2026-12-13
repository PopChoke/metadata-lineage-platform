# Metadata & Lineage Platform

Kafka-first internal metadata and technical lineage platform. V1 is restricted to Kafka; Elasticsearch is the persistent registry. ACL-derived relationships express authorization evidence, never proof of traffic.

## Current status

This repository contains an initial offline-testable vertical slice. It accepts the existing `kafka-metadata-collector` raw contract 1.0, validates complete snapshots, creates cluster-scoped metadata identities and evidence-backed ACL relationships, and provides quality checks, basic impact analysis, graph queries, open exports, and an Elasticsearch bulk publisher.

It is **not production-ready**. A Kafka-to-Elasticsearch workflow has passed on test clusters, including retrieval of source ACLs and lineage evidence. Exhaustive Kafka visibility and historical on-premises environments remain unvalidated. Identity conventions, publication concurrency, full comparison, group/runtime evidence, and performance testing remain open. See [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md) and [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md).

## Architecture

```mermaid
flowchart LR
  K["Kafka"] --> C["MLP Kafka collector"]
  C --> N["Contract 1.0 validation and normalization"]
  N --> R["Elasticsearch metadata documents"]
  N --> I["ACL interpretation and identity mappings"]
  I --> G["Evidence-backed lineage graph"]
  G --> LR["Elasticsearch lineage documents"]
  G --> Q["Quality and impact analysis"]
  G --> X["JSON / CSV / Excel / GraphML / Mermaid"]
```

MLP includes a modular Kafka collector that produces the existing raw contract 1.0.
The separately maintained `kafka-metadata-collector` package and its public API remain
unchanged, but are not required to install or run MLP. Business rules and graph generation
run offline. Principals are retained as authorization endpoints but are excluded as
traversal bridges, so a shared account cannot establish a topic-to-topic transformation.

## Linux: install and run against your clusters

Prerequisites: Python 3.10+, `venv`, pip, Git, network access to the package index
and both clusters, and access to this repository. The collector's `confluent-kafka` dependency
contains native code; a compatible binary wheel and system libraries are needed on
the target Linux architecture. Verify compatibility on the actual deployment.

Clone this project and install MLP with Kafka and Excel support in one virtual environment:

```bash
git clone https://github.com/PopChoke/metadata-lineage-platform.git
cd metadata-lineage-platform
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --only-binary=confluent-kafka '.[full]'
mlp --help
```

Git may request authentication if repository access requires it. Configure access
through your Git credential manager or SSH; do not put credentials in the URL.
`full` installs the native Kafka client and Excel dependencies; `kafka` installs
only the Kafka client. To install from a pre-provisioned wheelhouse containing MLP
and all dependencies for the target platform without contacting an index:

```bash
python -m pip install --no-index --find-links /path/to/wheels 'metadata-lineage-platform[full]'
```

Create your own configuration outside the checkout and edit the endpoint values:

```bash
cp examples/mlp.example.yaml "$HOME/mlp-config.yaml"
# Edit $HOME/mlp-config.yaml with your preferred editor.
```

Use your Kafka `host:port` bootstrap addresses without a URL scheme and your
Elasticsearch HTTPS URL. The current collector supports **SASL_SSL / PLAIN only**;
other Kafka authentication mechanisms are not supported. Provide an optional CA
path if the system trust store does not trust a cluster's certificate. The Kafka
identity must be authorized to list the intended topics and describe ACLs.
Elasticsearch needs template-management privileges for setup and index
creation/write privileges for publication. Cluster visibility depends on the
identity and authorizer; a successful collection does not prove complete visibility.

Inject secrets through a secret manager or the process environment. For an
interactive Bash session with an Elasticsearch API key, for example:

```bash
read -rsp 'Kafka username: ' KAFKA_USERNAME; echo
read -rsp 'Kafka password: ' KAFKA_PASSWORD; echo
read -rsp 'Elasticsearch API key: ' ELASTICSEARCH_API_KEY; echo
export KAFKA_USERNAME KAFKA_PASSWORD ELASTICSEARCH_API_KEY

mlp registry install-templates --config "$HOME/mlp-config.yaml"
mlp run --config "$HOME/mlp-config.yaml"
mlp explore --results artifacts/run
```

Open the address printed by `mlp explore`, and stop it with `Ctrl+C`. If MLP runs
on a remote Linux host, an SSH tunnel such as
`ssh -L 8765:127.0.0.1:8765 user@host` can forward the loopback-only explorer to
your computer. Protect local result files and see the explorer security note below.
The YAML's default output directory is relative to the current working directory.
Use a unique output directory for each run if results must be retained. Remove
the variables from the shell afterwards with
`unset KAFKA_USERNAME KAFKA_PASSWORD ELASTICSEARCH_API_KEY`.

The workflow is not yet validated against every Kafka or Elasticsearch deployment;
see [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md). For an offline synthetic demo,
install the base package without `full` and use the offline commands below.

## Windows and development installation

Python 3.10+:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev,full]"
python -m pytest
python -m mlp.cli --help
```

The `full` extra works on Windows as well. The project does not manipulate
`PYTHONPATH` or change Kafka resources. Set `KAFKA_USERNAME` and `KAFKA_PASSWORD`
through a secret manager; never put credentials in configuration files.

## Configure a Kafka-to-Elasticsearch workflow

Copy [examples/mlp.example.yaml](examples/mlp.example.yaml) outside the repository and replace
the example endpoints. The configuration contains no credentials:

```yaml
kafka:
  cluster_name: cloud-test
  bootstrap_servers: broker.example:9092
  timeout: 30
elasticsearch:
  url: https://elasticsearch.example:443
  index_prefix: mlptest-cloud
execution:
  output_dir: artifacts/run
```

Set `KAFKA_USERNAME` and `KAFKA_PASSWORD` in the process environment. For Elasticsearch,
set `ELASTICSEARCH_API_KEY`, or both `ELASTICSEARCH_USERNAME` and
`ELASTICSEARCH_PASSWORD`. Never put credentials into the YAML file or the Elasticsearch URL.
Optional CA files can be configured as `kafka.ca_location` and `elasticsearch.ca_certs`.
The collector currently supports only SASL_SSL/PLAIN. Ensure Kafka access is authorized and
Elasticsearch is allowed to receive topic names, ACL principals, and hosts.

On Windows, for example:

```powershell
Copy-Item examples\mlp.example.yaml "$env:USERPROFILE\mlp-config.yaml"
notepad "$env:USERPROFILE\mlp-config.yaml"

# Supply secrets via a secret manager or the current process environment first.
mlp registry install-templates --config "$env:USERPROFILE\mlp-config.yaml"
mlp run --config "$env:USERPROFILE\mlp-config.yaml"
```

Template installation is a separate, explicit first-use step requiring Elasticsearch
index-template privileges. `mlp run --config` collects Kafka metadata, rejects incomplete
collections, runs quality and lineage generation, and publishes both to Elasticsearch.
It writes `collection.json`, `quality.json`, `lineage.json`, and `run-summary.json` to
`execution.output_dir`. Protect these files; they contain real metadata. Use a separate
output directory per run if artifacts must be kept, and never reuse a collection ID for
different contents.

Configuration precedence is **CLI options > environment > YAML > defaults**. Relative file
paths in YAML are resolved from the current working directory. Unknown keys, duplicate keys,
malformed YAML, and credentials embedded in an Elasticsearch URL are rejected.

| YAML key | Environment override | CLI override | Default |
|---|---|---|---|
| `kafka.cluster_name` | `MLP_KAFKA_CLUSTER_NAME` | `--cluster-name` | required |
| `kafka.bootstrap_servers` | `MLP_KAFKA_BOOTSTRAP_SERVERS` | `--bootstrap-servers` | required |
| `kafka.ca_location` | `MLP_KAFKA_CA_LOCATION` | `--kafka-ca-location` | system trust store |
| `kafka.timeout` | `MLP_KAFKA_TIMEOUT` | `--kafka-timeout` | `30` seconds |
| `elasticsearch.url` | `MLP_ELASTICSEARCH_URL` | `--elasticsearch` | required |
| `elasticsearch.index_prefix` | `MLP_ELASTICSEARCH_INDEX_PREFIX` | `--index-prefix` | `mlp` |
| `elasticsearch.ca_certs` | `MLP_ELASTICSEARCH_CA_CERTS` or `ELASTICSEARCH_CA_CERTS` | `--elasticsearch-ca-certs` | system trust store |
| `execution.output_dir` | `MLP_OUTPUT_DIR` | `--output-dir` | `artifacts/run` |
| `execution.rules` | `MLP_RULES` | `--rules` | none |

`ELASTICSEARCH_CA_CERTS` is the existing compatibility variable; the `MLP_`-prefixed
override takes precedence if both are set. Empty environment values are invalid rather
than silently falling back. The `mlp run --input ...` offline workflow remains available.

## Offline demo

The sample is synthetic and contains no live environment data:

```powershell
mlp metadata validate --input examples\raw-metadata.json
mlp quality check --input examples\raw-metadata.json --rules config\generic\rules.json
mlp run --input examples\raw-metadata.json --output-dir artifacts\demo
mlp lineage downstream --graph artifacts\demo\lineage.json --resource demo-orders
mlp lineage access --graph artifacts\demo\lineage.json --resource User:producer-service
mlp lineage export --graph artifacts\demo\lineage.json --format graphml --output artifacts\demo\lineage.graphml
mlp lineage export --graph artifacts\demo\lineage.json --format excel --output artifacts\demo\lineage.xlsx
```

Run quality checks before generation as shown. A successful zero-result query does not prove that no Kafka traffic exists.

## Local visual explorer

Explore the `lineage.json` and `quality.json` files produced by the same run:

```powershell
mlp explore --results artifacts\demo
```

Open the displayed `http://127.0.0.1:8765/` address, then press `Ctrl+C` in the
terminal to stop the server. Use `--port 8766` if the default port is unavailable.
Search or filter resources, select a node to see its direct connections, and select
a relationship or quality finding to inspect its evidence and limitations. The graph
shows existing authorization edges; it does not traverse through principals or infer
topic-to-topic transformations. For large graphs, narrow the search or select a resource.

The explorer reads only the two local files at startup; it does not connect to Kafka or
Elasticsearch and does not update files. Restart it after a new run. These artifacts may
contain sensitive metadata. The server binds to loopback without authentication: other
local users able to connect can read the displayed data while it is running. An SSH
tunnel also grants access to whoever can connect to its local forwarded port.

## CLI

- `mlp metadata collect --config mlp.yaml [--output collection.json]` collects Kafka only, without Elasticsearch; writes contract JSON to stdout.
- `mlp metadata collect --config cluster.json` retains support for the legacy Kafka-only JSON configuration.
- `mlp metadata validate --input collection.json` rejects partial/failed snapshots.
- `mlp metadata publish --input collection.json --elasticsearch https://localhost:9200` publishes individually-addressable metadata documents.
- `mlp metadata publish --input collection.json --config mlp.yaml` uses the unified Elasticsearch configuration.
- `mlp registry install-templates --elasticsearch https://localhost:9200` installs keyword/date mappings before first publication (requires index-template privileges).
- `mlp registry install-templates --config mlp.yaml` uses the Elasticsearch settings in the unified file.
- `mlp lineage generate --input collection.json --output graph.json [--rules rules.json]`
- `mlp lineage upstream|downstream --graph graph.json --resource <id-or-name>`
- `mlp lineage access --graph graph.json --resource <topic-or-principal-id-or-name>` returns direct authorization evidence.
- `mlp lineage export --graph graph.json --format json|csv|excel|graphml|mermaid --output <path>`
- `mlp lineage publish --graph graph.json --elasticsearch <url>`
- `mlp lineage publish --graph graph.json --config mlp.yaml`
- `mlp quality check --input collection.json [--rules rules.json]`
- `mlp impact analyze --graph graph.json --scenario scenario.json --output impact.json`
- `mlp run --input collection.json --output-dir artifacts/run [--elasticsearch <url>]`
- `mlp run --config mlp.yaml` collects Kafka and publishes metadata and lineage.
- `mlp explore --results artifacts/run [--port 8765]` opens a read-only local explorer for a completed run.

Collection accepts a unified YAML file containing only the `kafka` section; Elasticsearch
is not required. The same Kafka CLI and `MLP_KAFKA_*` overrides as `mlp run` apply.
The legacy JSON collection config is an object with `cluster_name`, `bootstrap_servers`,
optional `ca_location`, and optional `timeout`; it accepts Kafka CLI overrides but does
not apply `MLP_KAFKA_*` overrides. Collection writes results to stdout and, when requested,
to `--output`, including partial or failed results; its exit codes are 0, 1, and 2 for
success, partial, and failed respectively. Incomplete results cannot be normalized or
published as authoritative snapshots. Protect all result files.

Publication using `--config` applies the Elasticsearch precedence described above; the
existing direct `--elasticsearch` commands remain available. Credentials are environment-only.
Explicit application resolution uses a JSON `principal_applications` map; the empty generic
and Infrabel configurations intentionally invent no ownership.

Elasticsearch authentication is configured with either `ELASTICSEARCH_API_KEY` or `ELASTICSEARCH_USERNAME` plus `ELASTICSEARCH_PASSWORD`. Credentials require an `https://` endpoint. Set `ELASTICSEARCH_CA_CERTS` for a private certificate authority; certificate verification stays enabled.

### Opt-in Elasticsearch integration test

The test writes synthetic data and creates two templates and two indices under a unique
`mlptest-<random>` prefix. It does not delete them; use an isolated test cluster and arrange
cleanup according to its operations policy. The API key needs `manage_index_templates` and
`create_index`, `index`, `read`, and `view_index_metadata` on `mlptest-*`.

```powershell
$env:MLP_ELASTICSEARCH_TEST_URL = "https://<test-cluster>:443"
python -m pytest -m integration -s
```

Configure authentication in the same process, as described above. Without the URL the
live test is skipped; never point it at a production cluster.

## Project decisions and delivery state

See [DECISIONS.md](DECISIONS.md), [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md), [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md), [CONTRIBUTING.md](CONTRIBUTING.md), [CHANGELOG.md](CHANGELOG.md), [ROADMAP.md](ROADMAP.md), [docs/architecture.md](docs/architecture.md), and [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md). The collector's original repository is not modified by this implementation.

