"""Serve the separate frontend and proxy its /api requests to the backend."""

from __future__ import annotations

import os
import json
import threading
import time
import urllib.error
import urllib.request
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class RateLimiter:
    """Per-client token bucket: `rate` requests per second, bursts up to `burst`."""

    def __init__(self, rate: float, burst: int):
        self.rate, self.burst = rate, burst
        self.buckets: dict[str, tuple[float, float]] = {}
        self.lock = threading.Lock()

    def allow(self, client: str) -> bool:
        now = time.monotonic()
        with self.lock:
            if len(self.buckets) > 10000:
                self.buckets.clear()
            tokens, last = self.buckets.get(client, (self.burst, now))
            tokens = min(self.burst, tokens + (now - last) * self.rate)
            allowed = tokens >= 1
            self.buckets[client] = (tokens - 1 if allowed else tokens, now)
            return allowed


def make_handler(backend: str, timeout: float = 8, limiter: RateLimiter | None = None, trust_proxy: bool = False):
    directory = Path(__file__).resolve().parent

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(directory), **kwargs)

        def end_headers(self):
            self.send_header("Cache-Control", "no-store")
            super().end_headers()

        def do_GET(self):
            if self.path == "/healthz" or self.path.startswith("/api/"):
                self.proxy()
            else:
                super().do_GET()

        def do_PUT(self):
            self.proxy()

        def do_POST(self):
            self.proxy()

        def client(self) -> str:
            # Behind the HTTPS proxy every connection comes from 127.0.0.1;
            # the proxy appends the real client address to X-Forwarded-For.
            forwarded = self.headers.get("X-Forwarded-For", "") if trust_proxy else ""
            return forwarded.split(",")[-1].strip() or self.client_address[0]

        def proxy(self):
            if limiter and not limiter.allow(self.client()):
                payload = json.dumps({"error": "Too many requests. Slow down and try again."}).encode()
                self.send_response(429)
                self.send_header("Retry-After", "1")
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            size = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(size) if size else None
            request = urllib.request.Request(
                backend + self.path,
                data=body,
                headers={
                    key: value
                    for key, value in self.headers.items()
                    if key.lower() in ("accept", "content-type")
                },
                method=self.command,
            )
            try:
                with urllib.request.urlopen(request, timeout=timeout) as response:
                    status, content_type, payload = response.status, response.headers.get("Content-Type", "application/octet-stream"), response.read()
            except urllib.error.HTTPError as response:
                status, content_type, payload = response.code, response.headers.get("Content-Type", "application/json"), response.read()
            except (OSError, urllib.error.URLError) as exc:
                timed_out = isinstance(exc, TimeoutError) or isinstance(getattr(exc, "reason", None), TimeoutError)
                status = 504 if timed_out else 502
                message = "Backend request timed out. Try again." if timed_out else "Backend is unavailable. Check that it is running."
                content_type, payload = "application/json", json.dumps({"error": message}).encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)

    return Handler


def main() -> None:
    backend = os.environ.get("BACKEND_URL", "http://localhost:8080").rstrip("/")
    # FRONTEND_HOST=0.0.0.0 serves the UI to other machines (cloud deployment).
    host = os.environ.get("FRONTEND_HOST", "127.0.0.1")
    # RATE_LIMIT=<requests per second per client> turns on API rate limiting.
    rate = float(os.environ.get("RATE_LIMIT", "0"))
    limiter = RateLimiter(rate, int(os.environ.get("RATE_BURST", str(max(1, int(rate * 2)))))) if rate > 0 else None
    trust_proxy = os.environ.get("TRUST_PROXY", "") == "1"
    server = ThreadingHTTPServer((host, int(os.environ.get("FRONTEND_PORT", "3000"))), make_handler(backend, limiter=limiter, trust_proxy=trust_proxy))
    print(f"Frontend: http://localhost:{server.server_port} (API -> {backend})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
