#!/usr/bin/env python3
"""Stands in for the OpenAI embeddings API on port 7999."""
import base64, hashlib, http.server, json, struct


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        texts = body["input"] if isinstance(body["input"], list) else [body["input"]]
        rows = []
        for i, t in enumerate(texts):
            v = [0.0] * 64
            for w in t.lower().split():
                v[hashlib.md5(w.encode()).digest()[0] % 64] += 1
            packed = base64.b64encode(struct.pack("<64f", *v)).decode()
            rows.append({"object": "embedding", "index": i, "embedding": packed if body.get("encoding_format") == "base64" else v})
        out = json.dumps({"object": "list", "data": rows, "model": body["model"], "usage": {"prompt_tokens": 1, "total_tokens": 1}}).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *a):
        pass


http.server.ThreadingHTTPServer(("127.0.0.1", 7999), Handler).serve_forever()
