"""Test subscriber for local verification and load tests (not deployed).

POST /hook?status=NNN  -> responds NNN (default 200), counts X-HookShield-Delivery-ID
GET  /stats            -> {"requests": n, "unique": n, "duplicates": n, "by_status": {...}}
POST /reset            -> clears counters
"""
import json
import threading
from collections import Counter
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

lock = threading.Lock()
seen = Counter()
by_status = Counter()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/stats"):
            with lock:
                dups = sum(c - 1 for c in seen.values() if c > 1)
                self._send(200, {"requests": sum(seen.values()), "unique": len(seen),
                                 "duplicates": dups, "by_status": dict(by_status)})
        else:
            self._send(404, {})

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(length)
        url = urlparse(self.path)
        if url.path == "/reset":
            with lock:
                seen.clear(); by_status.clear()
            return self._send(200, {"reset": True})
        status = int(parse_qs(url.query).get("status", ["200"])[0])
        did = self.headers.get("X-HookShield-Delivery-ID", "none")
        with lock:
            by_status[str(status)] += 1
            if status < 300:
                seen[did] += 1
        self._send(status, {"status": status})


ThreadingHTTPServer(("0.0.0.0", 9000), Handler).serve_forever()
