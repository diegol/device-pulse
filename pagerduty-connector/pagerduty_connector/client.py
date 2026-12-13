"""PagerDuty Events API v2 client — bounded retry/backoff, pluggable base URL
so tests and POC runs target the local stub instead of events.pagerduty.com."""

import json
import time
import urllib.error
import urllib.request

DEFAULT_BASE = "https://events.pagerduty.com"
RETRYABLE_CODES = {408, 409, 429}


class DeliveryResult:
    def __init__(self, ok, status, dedup_key, error=None, attempts=1):
        self.ok = ok
        self.status = status
        self.dedup_key = dedup_key
        self.error = error
        self.attempts = attempts


def build_payload(event, routing_key, action):
    payload = {
        "routing_key": routing_key,
        "event_action": action,
        "dedup_key": event["event_id"],
        "links": [],
    }
    if action == "trigger":
        device_id = event.get("device_id") or \
            (event.get("dimensions") or {}).get("device_id")
        payload["payload"] = {
            "summary": (f"{event.get('description') or event['rule_id']} "
                        f"on {device_id}"),
            "source": device_id,
            "severity": {"warning": "warning", "critical": "error",
                         "info": "info"}.get(event.get("severity"), "warning"),
            "custom_details": event,
        }
    return payload


class EventsApiClient:
    """POST /v2/enqueue. max_attempts covers the initial call plus retries;
    backoff = base * 2**attempt, capped at max_backoff."""

    def __init__(self, base_url=DEFAULT_BASE, max_attempts=3,
                 backoff_base_s=0.5, max_backoff_s=8, timeout_s=10,
                 sleeper=time.sleep):
        self.base_url = base_url.rstrip("/")
        self.max_attempts = max_attempts
        self.backoff_base_s = backoff_base_s
        self.max_backoff_s = max_backoff_s
        self.timeout_s = timeout_s
        self.sleeper = sleeper

    def enqueue(self, payload):
        body = json.dumps(payload).encode()
        last_err = None
        for attempt in range(1, self.max_attempts + 1):
            req = urllib.request.Request(
                self.base_url + "/v2/enqueue", data=body,
                headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=self.timeout_s) as r:
                    resp = json.loads(r.read() or b"{}")
                    if r.status == 202:
                        return DeliveryResult(
                            True, resp.get("status", "success"),
                            resp.get("dedup_key") or payload["dedup_key"],
                            attempts=attempt)
                    last_err = f"unexpected status {r.status}"
            except urllib.error.HTTPError as e:
                last_err = f"HTTP {e.code}: {e.read()[:200]!r}"
                if e.code not in RETRYABLE_CODES and e.code < 500:
                    break  # permanent 4xx — no retry
            except Exception as e:  # timeout, conn reset — retryable
                last_err = f"{type(e).__name__}: {e}"
            if attempt < self.max_attempts:
                self.sleeper(min(self.backoff_base_s * (2 ** (attempt - 1)),
                                 self.max_backoff_s))
        return DeliveryResult(False, "failed",
                              payload["dedup_key"], error=last_err,
                              attempts=self.max_attempts)


def action_for(to_state):
    return {"ALARM": "trigger", "OK": "resolve"}.get(to_state)
