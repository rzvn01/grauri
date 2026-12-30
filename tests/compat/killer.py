#!/usr/bin/env python3
"""Kills Grauri without a warning when chaos.py asks for it. Runs as a second container in
the pod, with a common process namespace and the same user. Only for tests.
GRAURI_API_KEY is the key. usage: killer.py <port>"""
import hmac, os, signal, sys
from http.server import BaseHTTPRequestHandler, HTTPServer

KEY = os.environ["GRAURI_API_KEY"]


def servers():
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            if open(f"/proc/{pid}/comm").read().strip() == "grauri":
                yield int(pid)
        except OSError:
            pass


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if not hmac.compare_digest(self.headers.get("api-key", ""), KEY):
            return self.send_error(401)
        found = list(servers())
        for pid in found:
            os.kill(pid, signal.SIGKILL)
        self.send_response(200 if found else 404)
        self.send_header("content-length", "0")
        self.end_headers()

    def log_message(self, *_):
        pass


HTTPServer(("", int(sys.argv[1])), Handler).serve_forever()
