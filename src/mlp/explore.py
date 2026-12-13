"""Loopback-only, read-only browser for existing lineage and quality artifacts."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
import json
import logging
from pathlib import Path
from urllib.parse import urlsplit

from .graph_io import parse_graph


def _read_object(path: Path) -> dict:
    with path.open(encoding="utf-8") as file:
        value = json.load(file)
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} must contain a JSON object")
    return value


def load_results(directory: str | Path) -> dict:
    """Load a matching graph and quality report without reading any other files."""
    root = Path(directory)
    graph = _read_object(root / "lineage.json")
    quality = _read_object(root / "quality.json")
    parse_graph(graph)
    if quality.get("run_id") != graph["run_id"]:
        raise ValueError("lineage.json and quality.json must belong to the same run")
    if not isinstance(quality.get("findings"), list):
        raise ValueError("quality.json must contain a findings array")

    for finding in quality["findings"]:
        if not isinstance(finding, dict) or any(
            not isinstance(finding.get(key), str) or not finding[key]
            for key in ("rule", "severity", "resource_id", "message")
        ):
            raise ValueError("quality.json contains an invalid finding")
        if not isinstance(finding.get("limitations"), list) or any(
            not isinstance(item, str) for item in finding["limitations"]
        ):
            raise ValueError("quality.json contains invalid finding limitations")
    return {"graph": graph, "quality": quality}


def create_server(directory: str | Path, port: int = 8765) -> ThreadingHTTPServer:
    """Bind the browser to IPv4 loopback; never expose arbitrary local files."""
    if not 0 <= port <= 65535:
        raise ValueError("port must be between 0 and 65535")
    data = json.dumps(load_results(directory), ensure_ascii=False).encode("utf-8")
    assets = files("mlp").joinpath("web_assets")
    routes = {
        "/": ("text/html; charset=utf-8", assets.joinpath("index.html").read_bytes()),
        "/app.css": ("text/css; charset=utf-8", assets.joinpath("app.css").read_bytes()),
        "/app.js": ("text/javascript; charset=utf-8", assets.joinpath("app.js").read_bytes()),
        "/api/results": ("application/json; charset=utf-8", data),
    }

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            host = f"127.0.0.1:{self.server.server_port}"
            if self.headers.get("Host") != host or self.headers.get("Origin") not in (
                None,
                f"http://{host}",
            ):
                self.send_error(403)
                return
            item = routes.get(urlsplit(self.path).path)
            if item is None:
                self.send_error(404)
                return
            content_type, content = item
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'self'; style-src 'self'; "
                "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
            )
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, format: str, *args: object) -> None:
            logging.getLogger(__name__).debug("Local explorer request: %s", self.command)

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def serve(directory: str | Path, port: int = 8765) -> None:
    """Serve existing results until interrupted; never modify the artifacts."""
    with create_server(directory, port) as server:
        print(
            f"Explorer: http://127.0.0.1:{server.server_port}/ "
            "(local access only; press Ctrl+C to stop)",
            flush=True,
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
