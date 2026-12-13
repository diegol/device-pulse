"""Local Events API v2 stub — POST /v2/enqueue -> 202 {dedup_key,status}.
Fault injection via --fail-code / --timeout-s for retry/failure-path tests.
Run: python -m pagerduty_connector.stub --port 8999"""

import argparse
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def make_handler(fail_code=None, timeout_s=None, log_path=None):
    class Stub(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/v2/enqueue":
                self.send_error(404)
                return
            body = self.rfile.read(int(self.headers["Content-Length"]))
            req = json.loads(body)
            if log_path:
                with open(log_path, "a") as f:
                    f.write(json.dumps(req) + "\n")
            if timeout_s:
                time.sleep(timeout_s)
            if fail_code:
                self.send_response(fail_code)
                self.end_headers()
                self.wfile.write(b"injected failure")
                return
            resp = json.dumps({"status": "success",
                               "message": "Event processed",
                               "dedup_key": req.get("dedup_key")}).encode()
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(resp)

        def log_message(self, *a):
            pass
    return Stub


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8999)
    ap.add_argument("--fail-code", type=int, default=None)
    ap.add_argument("--timeout-s", type=float, default=None)
    ap.add_argument("--log", default=None)
    a = ap.parse_args()
    ThreadingHTTPServer(("127.0.0.1", a.port),
                        make_handler(a.fail_code, a.timeout_s, a.log)
                        ).serve_forever()


if __name__ == "__main__":
    main()
