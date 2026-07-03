"""Serve the existing dashboard UI on a separate port through the FastAPI API."""
from __future__ import annotations

import mimetypes
import os
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import urllib.error
import urllib.parse
import urllib.request

HOST = "127.0.0.1"
PORT = 8110
ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parent
DASHBOARD_ROOT = REPO_ROOT / "dashboard"
DOCS_ROOT = REPO_ROOT / "docs"
API_BASE = os.getenv("ODS_API_BASE_URL", "http://127.0.0.1:8100")


class ApiSiteHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(DASHBOARD_ROOT), **kwargs)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path.startswith("/api/"):
            self.proxy_api(parsed)
            return
        if parsed.path.startswith("/docs/"):
            self.serve_docs(parsed.path)
            return
        super().do_GET()

    def end_headers(self) -> None:
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def guess_type(self, path: str) -> str:
        return mimetypes.guess_type(path)[0] or "application/octet-stream"

    def proxy_api(self, parsed: urllib.parse.ParseResult) -> None:
        target = f"{API_BASE}{parsed.path}"
        if parsed.query:
            target = f"{target}?{parsed.query}"
        try:
            with urllib.request.urlopen(target, timeout=60) as response:
                data = response.read()
                self.send_response(response.status)
                for key, value in response.headers.items():
                    if key.lower() in {"transfer-encoding", "connection", "content-length"}:
                        continue
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
        except urllib.error.HTTPError as exc:
            data = exc.read()
            self.send_response(exc.code)
            self.send_header("Content-Type", exc.headers.get("Content-Type", "application/json"))
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except Exception as exc:  # noqa: BLE001 - surface local setup errors.
            data = f'{{"error":"{str(exc)}"}}'.encode("utf-8")
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    def serve_docs(self, path: str) -> None:
        target = (REPO_ROOT / path.lstrip("/")).resolve()
        if not str(target).startswith(str(DOCS_ROOT.resolve())) or not target.is_file():
            self.send_error(404, "File not found")
            return
        data = target.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", self.guess_type(str(target)))
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), ApiSiteHandler)
    print(f"ODS dashboard via FastAPI: http://{HOST}:{PORT}/index.html")
    print(f"API target: {API_BASE}")
    server.serve_forever()


if __name__ == "__main__":
    main()
