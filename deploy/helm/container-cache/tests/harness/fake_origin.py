#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Request-counting fake origin for the container-cache hermetic harness (#1182).
#
# One process answers for both Hugging Face hosts, dispatching on the Host
# header, so the proxy can be pointed at it with plain hostname overrides
# (docker --add-host huggingface.co:<ip> --add-host cdn-lfs.hf.co:<ip>):
#
#   huggingface.co  GET /<repo>/resolve/<rev>/<file>
#                   -> 302 to a CDN URL whose X-Amz-Signature changes on every
#                      request, with Cache-Control: no-store (the real contract)
#   *.hf.co         GET /blobs/<file>?X-Amz-Signature=...
#                   -> 200 with the body, or 206 for a single byte range
#
# Control endpoints (any host, never counted):
#   GET  /__origin/counts            -> {"total": N, "by_path": {"host path": N}}
#   POST /__origin/reset             -> zero the counters and restore defaults
#   POST /__origin/config?status=429 -> answer every counted request with 429
#   POST /__origin/config?delay_ms=N -> hold each counted response N ms, so
#                                       concurrent cold requests overlap
#
# Every property the cache exists for reduces to "how many times did the proxy
# contact the origin", which this counter makes observable.
#
#   python3 fake_origin.py --port 18200 [--cert leaf.crt --key leaf.key]

import argparse
import json
import re
import secrets
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

HF_HOST = "huggingface.co"
CDN_HOST = "cdn-lfs.hf.co"
RESOLVE_RE = re.compile(r"^/(?P<repo>.+)/resolve/(?P<rev>[^/]+)/(?P<file>[^/]+)$")
RANGE_RE = re.compile(r"^bytes=(\d*)-(\d*)$")

# Deterministic content so a test can check exact bytes and lengths.
BLOBS = {
    "model.safetensors": bytes(range(256)) * 64,  # 16 KiB
    "config.json": b'{"hidden_size": 4096}',
}


def blob_body(name):
    """Known blobs, or 4 KiB derived from the name, so each harness scenario
    can use its own file and start from a cold cache."""
    if name in BLOBS:
        return BLOBS[name]
    seed = name.encode()
    return (seed * (4096 // len(seed) + 1))[:4096]


class OriginState:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        with self.lock:
            self.counts = {}
            self.force_status = None
            self.delay_ms = 0

    def record(self, host, path):
        key = f"{host} {path}"
        with self.lock:
            self.counts[key] = self.counts.get(key, 0) + 1

    def snapshot(self):
        with self.lock:
            return {"total": sum(self.counts.values()), "by_path": dict(self.counts)}


def make_handler(state):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def _send(self, status, body=b"", headers=None):
            self.send_response(status)
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _host(self):
            return (self.headers.get("Host") or "").split(":")[0].lower()

        def _control(self, path, query):
            if self.command == "GET" and path == "/__origin/counts":
                body = json.dumps(state.snapshot()).encode()
                return self._send(200, body, {"Content-Type": "application/json"})
            if self.command == "POST" and path == "/__origin/reset":
                state.reset()
                return self._send(204)
            if self.command == "POST" and path == "/__origin/config":
                with state.lock:
                    if "status" in query:
                        value = query["status"][0]
                        state.force_status = int(value) if value else None
                    if "delay_ms" in query:
                        state.delay_ms = int(query["delay_ms"][0])
                return self._send(204)
            return self._send(404)

        def _handle(self):
            parts = urlsplit(self.path)
            path, query = parts.path, parse_qs(parts.query)
            if path.startswith("/__origin/"):
                return self._control(path, query)

            host = self._host()
            state.record(host, path)
            with state.lock:
                force_status, delay_ms = state.force_status, state.delay_ms
            if delay_ms:
                time.sleep(delay_ms / 1000.0)
            if force_status is not None:
                # Real providers send rate-limit answers as no-store.
                return self._send(force_status, b"rate limited\n",
                                  {"Cache-Control": "no-store", "Retry-After": "1"})

            if host == HF_HOST:
                return self._resolve(path)
            if host.endswith(".hf.co"):
                return self._blob(path, query)
            return self._send(404)

        def _resolve(self, path):
            match = RESOLVE_RE.match(path)
            if not match:
                return self._send(404)
            # A fresh signature per request: two resolves of one file never
            # produce the same URL, exactly like a real presigned redirect.
            location = (f"https://{CDN_HOST}/blobs/{match['file']}"
                        f"?X-Amz-Expires=3600&X-Amz-Signature={secrets.token_hex(16)}")
            return self._send(302, headers={"Location": location,
                                            "Cache-Control": "no-store"})

        def _blob(self, path, query):
            name = path.rsplit("/", 1)[-1]
            if not path.startswith("/blobs/") or not name:
                return self._send(404)
            if "X-Amz-Signature" not in query:
                return self._send(403, b"missing signature\n")
            body = blob_body(name)
            headers = {"Accept-Ranges": "bytes",
                       "Content-Type": "application/octet-stream"}
            requested = self.headers.get("Range")
            if not requested:
                return self._send(200, body, headers)
            match = RANGE_RE.match(requested.strip())
            if not match or (match[1] == "" and match[2] == ""):
                # Tolerate a malformed Range the way the real CDN does.
                return self._send(200, body, headers)
            size = len(body)
            if match[1] == "":  # suffix range: last N bytes
                start, end = max(size - int(match[2]), 0), size - 1
            else:
                start = int(match[1])
                end = min(int(match[2]), size - 1) if match[2] else size - 1
            if start >= size or start > end:
                return self._send(416, headers={"Content-Range": f"bytes */{size}"})
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
            return self._send(206, body[start:end + 1], headers)

        do_GET = _handle
        do_HEAD = _handle
        do_POST = _handle

    return Handler


def serve(port, cert=None, key=None, bind="0.0.0.0"):
    state = OriginState()
    server = ThreadingHTTPServer((bind, port), make_handler(state))
    server.daemon_threads = True
    if cert:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, key)
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
    return server, state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=18200)
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--cert", help="PEM leaf certificate covering the HF host names")
    parser.add_argument("--key", help="PEM private key for --cert")
    args = parser.parse_args()
    server, _ = serve(args.port, args.cert, args.key, args.bind)
    server.serve_forever()


if __name__ == "__main__":
    main()
