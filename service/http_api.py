"""Small JSON HTTP API, intended for private deployment or local operation."""
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import logging
import re
from urllib.parse import parse_qs, unquote, urlsplit

from .codec import MAX_BODY, decode, encode
from .domain.audit_sampling import AUDIT_ACTION_NAMES, AUDIT_MAX_BODY
from .errors import ServiceError

LOGGER = logging.getLogger(__name__)

AUDIT_COLLECTION_PATHS = frozenset({
    "/v1/audit-samples", "/v1/audit-sample", "/v1/audit-sampling",
    "/v1/audit/samples", "/v1/audit/sample", "/v1/audit/sampling",
    "/v1/audit-sampling-jobs",
})
AUDIT_ITEM_PATTERNS = (
    re.compile(r"^/v1/audit-samples/([^/]+)$"),
    re.compile(r"^/v1/audit/samples/([^/]+)$"),
)
AUDIT_BACKFILL_PATTERNS = (
    re.compile(r"^/v1/audit-samples/([^/]+)/backfill$"),
    re.compile(r"^/v1/audit/samples/([^/]+)/backfill$"),
)


def match_audit_item(path):
    for pattern in AUDIT_ITEM_PATTERNS:
        match = pattern.match(path)
        if match:
            return match.group(1)
    return None


def match_audit_backfill(path):
    for pattern in AUDIT_BACKFILL_PATTERNS:
        match = pattern.match(path)
        if match:
            return match.group(1)
    return None


class ApiServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 32

    def __init__(self, address, app):
        self.app = app
        super().__init__(address, Handler)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def setup(self):
        super().setup()
        self.connection.settimeout(8)

    def log_message(self, message, *args):
        LOGGER.info(message, *args)

    def log_request(self, code="-", size="-"):
        # Do not log query strings or bodies that may contain search terms.
        LOGGER.info("%s %s %s", self.command, urlsplit(self.path).path, code)

    def write_json(self, code, value):
        raw = encode(value).encode("utf-8")
        self.send_response(code, HTTPStatus(code).phrase)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def handle_route(self, route):
        try:
            status, result = route()
        except ServiceError as exc:
            status, result = exc.status, exc.response()
        except TimeoutError:
            status, result = 408, ServiceError(408, "timeout", "Timed out reading request").response()
        except Exception:
            LOGGER.exception("Unhandled request")
            status = 500
            result = ServiceError(500, "internal_error", "Unexpected service failure").response()
        try:
            self.write_json(status, result)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        self.handle_route(self.get_route)

    def do_POST(self):
        self.handle_route(self.post_route)

    def get_route(self):
        app = self.server.app
        target = urlsplit(self.path)
        if target.path == "/health":
            if not app.storage.ready():
                raise ServiceError(503, "not_ready", "Database did not respond")
            return 200, {"status": "ok", "journal": "wal"}
        if target.path == "/v1/actions":
            return 200, {"actions": sorted(app.actions)}
        if target.path == "/v1/audit":
            try:
                values = parse_qs(target.query, max_num_fields=4, keep_blank_values=True)
                if set(values) - {"limit"} or len(values.get("limit", [])) > 1:
                    raise ValueError("unexpected query")
                limit = int(values.get("limit", ["25"])[0])
                if not 1 <= limit <= 100:
                    raise ValueError("out of range")
            except ValueError as exc:
                raise ServiceError(400, "invalid_limit", "Use one limit between 1 and 100") from exc
            return 200, {"events": app.recent_actions(limit)}
        audit_get = self.audit_get_route(app, target)
        if audit_get is not None:
            return audit_get
        raise ServiceError(404, "not_found", "Unknown endpoint")

    def audit_get_route(self, app, target):
        """REST-style read-back for audit sampling plans; None when not matched."""
        path = target.path
        if path in AUDIT_COLLECTION_PATHS:
            values = parse_qs(target.query, max_num_fields=8, keep_blank_values=True)
            if set(values) - {"window", "window_key", "team", "plan_key", "key"}:
                raise ServiceError(400, "invalid_query",
                                   "Allowed query fields: window, window_key, team, plan_key")
            payload = {key: values[key][0] for key in values if values[key]}
            if not payload:
                return 200, app.dispatch("audit-sample-list", {})[0]
            action = "audit-sample-read"
            return 200, app.dispatch(action, payload)[0]
        item_key = match_audit_item(path)
        if item_key is not None:
            return 200, app.dispatch("audit-sample-read",
                                     {"window_key": unquote(item_key)})[0]
        return None

    def post_route(self):
        target = urlsplit(self.path)
        path = target.path
        backfill_key = match_audit_backfill(path)
        collection_match = path in AUDIT_COLLECTION_PATHS
        parts = path.split("/")
        action_name = unquote(parts[3]) if (
            len(parts) == 4 and parts[1:3] == ["v1", "actions"] and parts[3]) else None
        if backfill_key is None and not collection_match and action_name is None:
            raise ServiceError(404, "not_found", "Unknown endpoint")
        if target.query:
            raise ServiceError(404, "not_found", "Unknown endpoint")
        max_body = AUDIT_MAX_BODY if (
            collection_match or backfill_key is not None or action_name in AUDIT_ACTION_NAMES
        ) else MAX_BODY
        if self.headers.get_content_type() != "application/json":
            raise ServiceError(415, "unsupported_media_type", "Use application/json")
        if self.headers.get("Transfer-Encoding"):
            raise ServiceError(400, "invalid_framing", "Use a fixed Content-Length")
        lengths = self.headers.get_all("Content-Length", [])
        if len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal():
            raise ServiceError(400, "invalid_length", "Supply one nonnegative Content-Length")
        if len(lengths[0]) > 9 or int(lengths[0]) > max_body:
            raise ServiceError(413, "payload_too_large", f"JSON input exceeds {max_body} bytes")
        length = int(lengths[0])
        raw = self.rfile.read(length)
        if len(raw) != length:
            raise ServiceError(400, "incomplete_body", "Body did not match Content-Length")
        identifiers = self.headers.get_all("Idempotency-Key", [])
        if len(identifiers) > 1:
            raise ServiceError(400, "invalid_request_id", "Provide one Idempotency-Key")
        request_id = identifiers[0] if identifiers else None
        data = decode(raw, max_body=max_body)

        if backfill_key is not None:
            data.setdefault("window_key", unquote(backfill_key))
            result, _replayed = self.server.app.dispatch("audit-backfill", data, request_id)
            return 200, result
        if collection_match:
            result, _replayed = self.server.app.dispatch("audit-sample", data, request_id)
            return 200, result

        result, replayed = self.server.app.dispatch(action_name, data, request_id)
        return 200, {"result": result, "replayed": replayed}


def serve(app, host, port):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    with ApiServer((host, port), app) as server:
        LOGGER.info("Listening on %s:%s", *server.server_address)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            LOGGER.info("Server stopped")
