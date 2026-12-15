"""Load forecaster called by the predictive policy over HTTP.

POST /forecast
    request:  {"model": "naive" | "seasonal", "period": 30,
               "history": {"<shard>": [load_t-n, ..., load_t]}}
    response: {"forecast": {"<shard>": predicted_load_t+1}}

Uses only the standard library, so the container needs no dependencies.
"""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def forecast(model, history, period):
    # TODO(#15): "naive" returns the last value, "seasonal" the value one period ago.
    raise NotImplementedError(model)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/forecast":
            self.send_error(404)
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        try:
            result = forecast(body["model"], body["history"], body.get("period", 0))
        except NotImplementedError as e:
            self.send_error(501, f"model not implemented: {e}")
            return
        payload = json.dumps({"forecast": result}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 7000), Handler).serve_forever()
