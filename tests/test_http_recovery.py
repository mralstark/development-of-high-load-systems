"""Real local HTTP: 503, interrupted stream, Last-Event-ID and duplicate replay."""
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector" / "src"))
from main import Collector
from test_collector import config
from jobs_helper import all_events


@unittest.skipUnless(os.name == "posix", "production lock uses Linux flock")
class HTTPRecoveryTests(unittest.TestCase):
    def test_source_failure_and_replay(self):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append(dict(self.headers))
                if len(requests) == 1:
                    self.send_response(503)
                    self.send_header("Retry-After", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                keys = ["a"] if len(requests) == 2 else ["a", "b"]
                for key in keys:
                    payload = {"meta": {"id": key, "dt": "2026-10-17T12:00:00Z"}, "wiki": "enwiki"}
                    self.wfile.write(f"id: cursor-{key}\ndata: {json.dumps(payload)}\n\n".encode())
                    self.wfile.flush()

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                raw = Path(tmp)
                cfg = replace(config(raw), url=f"http://127.0.0.1:{server.server_port}/events", max_events=2)
                collector = Collector(cfg)
                collector.run()
                self.assertCountEqual([e["event_key"] for e in all_events(raw)], ["a", "b"])
                self.assertEqual(collector.counts["duplicates"], 1)
                self.assertEqual(collector.metrics.errors["http"], 1)
                self.assertEqual(requests[2].get("Last-Event-Id"), "cursor-a")
        finally:
            server.shutdown()
            server.server_close()
