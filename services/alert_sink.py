"""alert-sink: webhook receiver for Alertmanager. Logs every notification with its arrival time.

POST /alerts/<route>   Alertmanager webhook (route = critical | warning)
GET  /events?since=ts  JSON list of received notifications (used by the incident runner to measure MTTD)
"""
import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

LOG = os.getenv("SINK_LOG", "/data/alerts.jsonl")
logging.basicConfig(level=logging.INFO, format="%(asctime)s alert-sink %(message)s")
log = logging.getLogger("alert-sink")
events = []
lock = threading.Lock()


class H(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        now = time.time()
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        route = self.path.rsplit("/", 1)[-1]
        new = []
        for a in body.get("alerts", []):
            ev = {"received_at": now, "route": route, "status": a.get("status"),
                  "alertname": a.get("labels", {}).get("alertname"),
                  "severity": a.get("labels", {}).get("severity"),
                  "startsAt": a.get("startsAt"), "endsAt": a.get("endsAt"),
                  "summary": a.get("annotations", {}).get("summary")}
            new.append(ev)
            log.info("[%s] %s %s: %s", route, ev["status"].upper(), ev["alertname"], ev["summary"])
        with lock:
            events.extend(new)
            with open(LOG, "a", encoding="utf-8") as f:
                for ev in new:
                    f.write(json.dumps(ev, ensure_ascii=False) + "\n")
        self.reply({"ok": True})

    def do_GET(self):
        u = urlparse(self.path)
        if u.path != "/events":
            return self.reply({"error": "GET /events"}, 404)
        since = float(parse_qs(u.query).get("since", ["0"])[0])
        with lock:
            self.reply([e for e in events if e["received_at"] >= since])


if __name__ == "__main__":
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    if os.path.exists(LOG):
        with open(LOG, encoding="utf-8") as f:
            events.extend(json.loads(line) for line in f if line.strip())
    log.info("listening on :9099, %d events loaded", len(events))
    ThreadingHTTPServer(("0.0.0.0", 9099), H).serve_forever()
