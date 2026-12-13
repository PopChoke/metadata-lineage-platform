"""Provider-independent CLI for offline workflows and Elasticsearch publication."""

import argparse
import importlib
import json
import logging
import os
from pathlib import Path
import sys
from typing import Any
from urllib.parse import urlsplit

from .config import elasticsearch_settings, kafka_settings, load_config, workflow_settings
from .explore import serve
from .exporters import graph_csv, graph_excel, graph_graphml, graph_json, graph_mermaid
from .graph_io import load_graph
from .impact import analyze_impact
from .ingest import normalize_collection
from .lineage import access_for_resource, generate_lineage, traverse
from .quality import findings_to_dict
from .registry import ElasticsearchRegistry
from .workflow import analyze_snapshot


def _read_json(path: str) -> Any:
    with Path(path).open(encoding="utf-8") as file:
        return json.load(file)


def _write_json(path: str, data: Any) -> None:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _load_rules(path: str | None) -> dict[str, str]:
    if not path:
        return {}
    payload = _read_json(path)
    mappings = payload.get("principal_applications", {})
    if not isinstance(mappings, dict) or any(
        not isinstance(key, str) or not isinstance(value, str) or not value
        for key, value in mappings.items()
    ):
        raise ValueError("principal_applications must map principal strings to non-empty names")
    return mappings


def _registry(
    url: str, index_prefix: str, *, ca_certs: str | None = None
) -> ElasticsearchRegistry:
    api_key = os.getenv("ELASTICSEARCH_API_KEY")
    username = os.getenv("ELASTICSEARCH_USERNAME")
    password = os.getenv("ELASTICSEARCH_PASSWORD")
    if bool(username) != bool(password):
        raise ValueError("Set both ELASTICSEARCH_USERNAME and ELASTICSEARCH_PASSWORD")
    if api_key and (username or password):
        raise ValueError("Configure either ELASTICSEARCH_API_KEY or basic authentication, not both")
    if (api_key or username) and urlsplit(url).scheme.lower() != "https":
        raise ValueError("Elasticsearch credentials require an https:// endpoint")
    options: dict[str, Any] = {
        "verify_certs": True,
        "request_timeout": 30,
    }
    if api_key:
        options["api_key"] = api_key
    elif username and password:
        options["basic_auth"] = (username, password)
    if ca_certs is None:
        ca_certs = os.getenv("ELASTICSEARCH_CA_CERTS")
    if ca_certs:
        options["ca_certs"] = ca_certs
    return ElasticsearchRegistry.from_url(
        url,
        index_prefix=index_prefix,
        **options,
    )


def _publication_registry(args: argparse.Namespace) -> ElasticsearchRegistry:
    if args.config:
        settings = elasticsearch_settings(load_config(args.config), args)
        return _registry(settings.url, settings.index_prefix, ca_certs=settings.ca_certs)
    if not args.elasticsearch:
        raise ValueError("Provide --elasticsearch or --config")
    return _registry(
        args.elasticsearch, args.index_prefix if args.index_prefix is not None else "mlp",
        ca_certs=args.elasticsearch_ca_certs,
    )


def _collect_kafka(config: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    from .collectors import kafka

    try:
        importlib.import_module("confluent_kafka.admin")
    except ImportError as exc:
        raise RuntimeError(
            "The Kafka client is unavailable; install MLP with the kafka or full extra"
        ) from exc
    settings = kafka.ConnectionConfig(
        cluster_name=config["cluster_name"],
        bootstrap_servers=config["bootstrap_servers"],
        username=os.environ.get("KAFKA_USERNAME", ""),
        password=os.environ.get("KAFKA_PASSWORD", ""),
        ca_location=config.get("ca_location"),
        timeout=float(config.get("timeout", 30)),
    )
    result = kafka.collect(settings)
    return result.status, result.to_dict()


def _run(args: argparse.Namespace) -> int:
    if args.command == "explore":
        serve(args.results, args.port)
        return 0

    if args.command == "metadata" and args.metadata_command == "validate":
        snapshot = normalize_collection(_read_json(args.input))
        print(
            json.dumps(
                {
                    "valid": True,
                    "run_id": snapshot.collection_id,
                    "cluster": snapshot.cluster,
                    "topics": len(snapshot.topics),
                    "acls": len(snapshot.acls),
                },
                indent=2,
            )
        )
        return 0

    if args.command == "metadata" and args.metadata_command == "publish":
        snapshot = normalize_collection(_read_json(args.input))
        print(json.dumps(_publication_registry(args).publish_metadata(snapshot)))
        return 0

    if args.command == "metadata" and args.metadata_command == "collect":
        if Path(args.config).suffix.lower() in {".yaml", ".yml"}:
            settings = kafka_settings(load_config(args.config), args)
            config = {
                "cluster_name": settings.cluster_name,
                "bootstrap_servers": settings.bootstrap_servers,
                "ca_location": settings.ca_location,
                "timeout": settings.timeout,
            }
        else:
            config = _read_json(args.config)
            if not isinstance(config, dict):
                raise ValueError("Collection config must be a JSON object")
            allowed = {"cluster_name", "bootstrap_servers", "ca_location", "timeout"}
            unknown = set(config) - allowed
            if unknown:
                raise ValueError(
                    f"Unsupported collection config keys: {', '.join(sorted(unknown))}; "
                    "credentials must come from environment variables"
                )
            for key, override in (
                ("cluster_name", args.cluster_name),
                ("bootstrap_servers", args.bootstrap_servers),
                ("ca_location", args.kafka_ca_location),
                ("timeout", args.kafka_timeout),
            ):
                if override is not None:
                    config[key] = override
        status, result = _collect_kafka(config)
        if args.output:
            _write_json(args.output, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return {"success": 0, "partial": 1, "failed": 2}[status]

    if args.command == "registry" and args.registry_command == "install-templates":
        config = load_config(args.config) if args.config else {
            "kafka": {}, "elasticsearch": {}, "execution": {}
        }
        settings = elasticsearch_settings(config, args)
        print(
            json.dumps(
                _registry(
                    settings.url, settings.index_prefix, ca_certs=settings.ca_certs
                ).install_templates(),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    if args.command == "lineage" and args.lineage_command == "generate":
        snapshot = normalize_collection(_read_json(args.input))
        graph = generate_lineage(
            snapshot,
            principal_applications=_load_rules(args.rules),
        )
        _write_json(args.output, graph.to_dict())
        print(json.dumps({"generation_id": graph.generation_id, "nodes": len(graph.nodes), "edges": len(graph.edges)}))
        return 0

    if args.command == "lineage" and args.lineage_command in {"upstream", "downstream"}:
        graph = load_graph(args.graph)
        node = next(
            (
                node
                for node in graph.nodes
                if node.id == args.resource or node.name == args.resource
            ),
            None,
        )
        if node is None:
            raise KeyError(f"No graph resource matches '{args.resource}'")
        result = [
            {**item, "node": item["node"].__dict__}
            for item in traverse(
                graph, node.id, direction=args.lineage_command, max_depth=args.max_depth
            )
        ]
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    if args.command == "lineage" and args.lineage_command == "access":
        graph = load_graph(args.graph)
        print(
            json.dumps(
                access_for_resource(graph, args.resource),
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0

    if args.command == "lineage" and args.lineage_command == "export":
        graph = load_graph(args.graph)
        if args.format == "json":
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            Path(args.output).write_text(graph_json(graph) + "\n", encoding="utf-8")
        elif args.format == "excel":
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            graph_excel(graph, args.output)
        elif args.format == "graphml":
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            Path(args.output).write_text(graph_graphml(graph), encoding="utf-8")
        elif args.format == "mermaid":
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            Path(args.output).write_text(graph_mermaid(graph), encoding="utf-8")
        else:
            output_dir = Path(args.output)
            output_dir.mkdir(parents=True, exist_ok=True)
            for name, content in graph_csv(graph).items():
                (output_dir / name).write_text(content, encoding="utf-8", newline="")
        return 0

    if args.command == "lineage" and args.lineage_command == "publish":
        print(json.dumps(_publication_registry(args).publish_lineage(load_graph(args.graph))))
        return 0

    if args.command == "quality":
        snapshot = normalize_collection(_read_json(args.input))
        _, findings = analyze_snapshot(
            snapshot,
            principal_applications=_load_rules(args.rules),
        )
        report = {"run_id": snapshot.collection_id, "findings": findings_to_dict(findings)}
        if args.output:
            _write_json(args.output, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 1 if any(item.severity == "error" for item in findings) else 0

    if args.command == "impact":
        graph = load_graph(args.graph)
        scenario = _read_json(args.scenario)
        if not isinstance(scenario, dict):
            raise ValueError("Impact scenario must be a JSON object")
        report = analyze_impact(
            graph,
            topics=set(scenario.get("topics", [])),
            applications=set(scenario.get("applications", [])),
            principals=set(scenario.get("principals", [])),
        )
        _write_json(args.output, report)
        print(json.dumps({"affected": len(report["affected_nodes"]), "output": args.output}))
        return 0

    if args.command == "run":
        registry = None
        collection = None
        if args.config:
            settings = workflow_settings(load_config(args.config), args)
            rules = _load_rules(settings.rules)
            registry = _registry(
                settings.elasticsearch.url,
                settings.elasticsearch.index_prefix,
                ca_certs=settings.elasticsearch.ca_certs,
            )
            status, collection = _collect_kafka(
                {
                    "cluster_name": settings.cluster_name,
                    "bootstrap_servers": settings.bootstrap_servers,
                    "ca_location": settings.kafka_ca_location,
                    "timeout": settings.kafka_timeout,
                }
            )
            if status != "success":
                raise ValueError(
                    f"Kafka collection status is {status}; incomplete collections cannot be published"
                )
            snapshot = normalize_collection(collection)
            output_dir = Path(settings.output_dir)
        else:
            if args.output_dir is None:
                raise ValueError("--output-dir is required when using --input")
            if any(
                option is not None
                for option in (
                    args.cluster_name, args.bootstrap_servers,
                    args.kafka_ca_location, args.kafka_timeout,
                )
            ):
                raise ValueError("Kafka collection options require --config")
            snapshot = normalize_collection(_read_json(args.input))
            rules = _load_rules(args.rules)
            output_dir = Path(args.output_dir)
            if args.elasticsearch:
                registry = _registry(
                    args.elasticsearch,
                    args.index_prefix if args.index_prefix is not None else "mlp",
                    ca_certs=args.elasticsearch_ca_certs,
                )
        output_dir.mkdir(parents=True, exist_ok=True)
        if collection is not None:
            _write_json(str(output_dir / "collection.json"), collection)

        graph, findings = analyze_snapshot(snapshot, principal_applications=rules)
        _write_json(str(output_dir / "quality.json"), {
            "run_id": snapshot.collection_id,
            "findings": findings_to_dict(findings),
        })
        _write_json(str(output_dir / "lineage.json"), graph.to_dict())
        summary: dict[str, Any] = {
            "run_id": snapshot.collection_id,
            "generation_id": graph.generation_id,
            "quality_findings": len(findings),
            "nodes": len(graph.nodes),
            "edges": len(graph.edges),
            "registry": "not requested",
        }
        if registry is not None:
            metadata_stats = registry.publish_metadata(snapshot)
            lineage_stats = registry.publish_lineage(graph)
            summary["registry"] = {
                "metadata": metadata_stats,
                "lineage": lineage_stats,
            }
        _write_json(str(output_dir / "run-summary.json"), summary)
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    raise ValueError("Unsupported command")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="mlp", description="Kafka metadata and lineage platform")
    parser.add_argument("--verbose", action="store_true")
    commands = parser.add_subparsers(dest="command", required=True)

    metadata = commands.add_parser("metadata")
    metadata_commands = metadata.add_subparsers(dest="metadata_command", required=True)
    collect = metadata_commands.add_parser("collect")
    collect.add_argument("--config", required=True)
    collect.add_argument("--output")
    collect.add_argument("--cluster-name")
    collect.add_argument("--bootstrap-servers")
    collect.add_argument("--kafka-ca-location")
    collect.add_argument("--kafka-timeout", type=float)
    validate = metadata_commands.add_parser("validate")
    validate.add_argument("--input", required=True)
    publish_metadata = metadata_commands.add_parser("publish")
    publish_metadata.add_argument("--input", required=True)
    publish_metadata.add_argument("--config")
    publish_metadata.add_argument("--elasticsearch")
    publish_metadata.add_argument("--index-prefix")
    publish_metadata.add_argument("--elasticsearch-ca-certs")

    lineage = commands.add_parser("lineage")
    lineage_commands = lineage.add_subparsers(dest="lineage_command", required=True)
    generate = lineage_commands.add_parser("generate")
    generate.add_argument("--input", required=True)
    generate.add_argument("--output", required=True)
    generate.add_argument("--rules")
    for direction in ("upstream", "downstream"):
        query = lineage_commands.add_parser(direction)
        query.add_argument("--graph", required=True)
        query.add_argument("--resource", required=True)
        query.add_argument("--max-depth", type=int, default=2)
    access = lineage_commands.add_parser("access")
    access.add_argument("--graph", required=True)
    access.add_argument("--resource", required=True, help="Topic or principal ID/name")
    export = lineage_commands.add_parser("export")
    export.add_argument("--graph", required=True)
    export.add_argument(
        "--format", choices=("json", "csv", "excel", "graphml", "mermaid"), required=True
    )
    export.add_argument("--output", required=True)
    publish_lineage = lineage_commands.add_parser("publish")
    publish_lineage.add_argument("--graph", required=True)
    publish_lineage.add_argument("--config")
    publish_lineage.add_argument("--elasticsearch")
    publish_lineage.add_argument("--index-prefix")
    publish_lineage.add_argument("--elasticsearch-ca-certs")

    quality = commands.add_parser("quality")
    quality.add_argument("check", nargs="?", choices=("check",), default="check")
    quality.add_argument("--input", required=True)
    quality.add_argument("--rules")
    quality.add_argument("--output")

    impact = commands.add_parser("impact")
    impact.add_argument("analyze", nargs="?", choices=("analyze",), default="analyze")
    impact.add_argument("--graph", required=True)
    impact.add_argument("--scenario", required=True)
    impact.add_argument("--output", required=True)

    registry = commands.add_parser("registry")
    registry_commands = registry.add_subparsers(dest="registry_command", required=True)
    install_templates = registry_commands.add_parser("install-templates")
    install_templates.add_argument("--config")
    install_templates.add_argument("--elasticsearch")
    install_templates.add_argument("--index-prefix")
    install_templates.add_argument("--elasticsearch-ca-certs")

    run = commands.add_parser("run")
    source = run.add_mutually_exclusive_group(required=True)
    source.add_argument("--input")
    source.add_argument("--config")
    run.add_argument("--output-dir")
    run.add_argument("--rules")
    run.add_argument("--elasticsearch")
    run.add_argument("--index-prefix")
    run.add_argument("--elasticsearch-ca-certs")
    run.add_argument("--cluster-name")
    run.add_argument("--bootstrap-servers")
    run.add_argument("--kafka-ca-location")
    run.add_argument("--kafka-timeout", type=float)

    explore = commands.add_parser("explore", help="View existing results in a local browser")
    explore.add_argument("--results", required=True, help="Directory containing lineage and quality JSON")
    explore.add_argument("--port", type=int, default=8765, help="Local port (default: 8765)")
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.DEBUG if argv and "--verbose" in argv else logging.INFO,
        format="%(levelname)s %(message)s",
        stream=sys.stderr,
    )
    try:
        return _run(_parser().parse_args(argv))
    except (OSError, ValueError, KeyError, RuntimeError, json.JSONDecodeError) as exc:
        print(f"mlp: error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

