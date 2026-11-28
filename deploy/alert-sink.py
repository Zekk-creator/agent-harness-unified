"""Tiny webhook sink for local Alertmanager demos. Replace with Slack/Feishu/PagerDuty."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class AlertHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        try:
            payload = json.loads(body.decode("utf-8"))
            print("ALERT", json.dumps(payload, ensure_ascii=False), flush=True)
        except Exception:
            print("ALERT (non-json)", body.decode("utf-8", "replace"), flush=True)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *_args) -> None:
        return


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9099), AlertHandler).serve_forever()
