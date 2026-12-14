"""Runnable HTTP/HTTPS API Gateway Server for the Spotify Distributed System.

Zero external dependencies required to start locally; supports TLS 1.3 when
TLS_CERT_FILE and TLS_KEY_FILE environment variables are set.

Start locally:
  python -m src.app
"""

from __future__ import annotations

import json
import os
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Tuple
from urllib.parse import parse_qs, urlparse

from src.common.security import Role, SecurityError
from src.config import DEFAULT_CONFIG
from src.services.api_gateway import RateLimitError, SpotifyDistributedPlatform

platform = SpotifyDistributedPlatform(DEFAULT_CONFIG)


def _extract_bearer_token(headers: Any) -> str:
    auth = headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        raise SecurityError("Missing or malformed Bearer token.")
    return auth[7:].strip()


class GatewayRequestHandler(BaseHTTPRequestHandler):
    """REST API handler exposing auth, streaming, recommendations, GDPR, and metrics."""

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        # Suppress default noisy stderr logging; audit logs use masked PII
        return

    def _read_json(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw)

    def _send_json(self, status: int, body: Dict[str, Any]) -> None:
        encoded = json.dumps(body, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        # Security headers
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
        self.end_headers()
        self.wfile.write(encoded)

    def _dispatch(self, method: str) -> Tuple[int, Dict[str, Any]]:
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)
        client_ip = self.client_address[0]

        if method == "GET" and path == "/health":
            return 200, {"status": "healthy", "environment": platform.config.environment}

        if method == "GET" and path == "/metrics":
            return 200, platform.get_metrics()

        if method == "GET" and path == "/catalog":
            return 200, {"tracks": platform.streaming_replicas[0].list_catalog()}

        if method == "GET" and path == "/trending":
            dp = qs.get("dp", ["false"])[0].lower() == "true"
            top_k = int(qs.get("limit", ["5"])[0])
            return 200, {"trending": platform.stream_processor.get_trending_tracks(top_k, dp)}

        if method == "POST" and path == "/auth/register":
            body = self._read_json()
            role = Role(body.get("role", "listener"))
            res = platform.auth_service.register_user(
                username=body["username"],
                password=body["password"],
                email=body["email"],
                country=body.get("country", "US"),
                role=role,
            )
            return 201, res

        if method == "POST" and path == "/auth/login":
            body = self._read_json()
            res = platform.auth_service.authenticate(
                username=body["username"],
                password=body["password"],
                client_ip=client_ip,
            )
            return 200, res

        if method == "POST" and path == "/stream":
            token = _extract_bearer_token(self.headers)
            body = self._read_json()
            res = platform.handle_stream_request(
                token=token,
                track_id=body["track_id"],
                chunk_index=int(body.get("chunk_index", 0)),
                action=body.get("action", "play"),
                region=body.get("region", "us-east"),
                device=body.get("device", "mobile"),
                client_ip=client_ip,
            )
            return 200, res

        if method == "GET" and path == "/recommendations":
            token = _extract_bearer_token(self.headers)
            limit = int(qs.get("limit", ["5"])[0])
            res = platform.handle_recommendations_request(token=token, limit=limit, client_ip=client_ip)
            return 200, res

        if method == "GET" and path == "/privacy/export":
            token = _extract_bearer_token(self.headers)
            return 200, platform.handle_gdpr_export(token)

        if method == "DELETE" and path == "/privacy/erase":
            token = _extract_bearer_token(self.headers)
            return 200, platform.handle_gdpr_erasure(token)

        return 404, {"error": f"Route {method} {path} not found."}

    def _handle(self, method: str) -> None:
        try:
            status, payload = self._dispatch(method)
        except SecurityError as exc:
            status, payload = 401, {"error": str(exc)}
        except RateLimitError as exc:
            status, payload = 429, {"error": str(exc)}
        except (KeyError, ValueError) as exc:
            status, payload = 400, {"error": str(exc)}
        except Exception as exc:
            status, payload = 500, {"error": str(exc)}
        self._send_json(status, payload)

    def do_GET(self) -> None:
        self._handle("GET")

    def do_POST(self) -> None:
        self._handle("POST")

    def do_DELETE(self) -> None:
        self._handle("DELETE")


def serve() -> None:
    host = DEFAULT_CONFIG.service_host
    port = DEFAULT_CONFIG.gateway_port
    server = ThreadingHTTPServer((host, port), GatewayRequestHandler)

    cert_file = os.getenv("TLS_CERT_FILE")
    key_file = os.getenv("TLS_KEY_FILE")
    scheme = "http"
    if cert_file and key_file:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        ctx.load_cert_chain(certfile=cert_file, keyfile=key_file)
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        scheme = "https"

    print(f"Spotify Distributed Gateway listening on {scheme}://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    serve()
