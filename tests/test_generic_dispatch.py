import json
import urllib.error

import generic_delivery as dispatch


class FakeStore:
    def __init__(self, rows):
        self.rows = rows
        self.delivered = []
        self.failed = []

    def claim_due(self, limit, lease_seconds):
        return self.rows[:limit]

    def mark_delivered(self, message_id):
        self.delivered.append(message_id)

    def mark_failed(self, row, error, permanent=False):
        self.failed.append((row["message_id"], error, permanent))


def row(target="UNG-HORUS"):
    return {
        "message_id": "evt-synthetic-001",
        "source": "UNG-DRACO",
        "target": target,
        "event_type": "synthetic.observation",
        "payload_json": json.dumps({
            "body": {"observation_id": "obs-synthetic-001"},
            "correlation_id": "corr-synthetic-001",
            "trace_id": "trace-synthetic-001",
            "schema_version": "1.0.0",
            "classification": "internal",
        }),
        "priority": 50,
        "attempts": 0,
        "max_attempts": 5,
        "status": "processing",
    }


class FakeResponse:
    status = 202

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def configure(monkeypatch, store, urls=None, tokens=None):
    monkeypatch.setattr(dispatch.core, "delivery_store", store)
    monkeypatch.setattr(dispatch, "LEASE_SECONDS", 30)
    monkeypatch.setenv("PULSAR_TARGET_URLS_JSON", json.dumps(urls or {}))
    monkeypatch.setenv("PULSAR_TARGET_TOKENS_JSON", json.dumps(tokens or {}))


def test_dispatch_sends_to_allowlisted_target_and_marks_delivered(monkeypatch):
    store = FakeStore([row()])
    configure(monkeypatch, store,
              {"UNG-HORUS": "https://horus.synthetic.invalid"},
              {"UNG-HORUS": "synthetic-janus-token"})
    captured = {}

    def accepted(request, timeout):
        captured["url"] = request.full_url
        captured["headers"] = dict(request.header_items())
        captured["body"] = json.loads(request.data.decode())
        return FakeResponse()

    monkeypatch.setattr(dispatch.urllib.request, "urlopen", accepted)

    assert dispatch.dispatch_once() == 1
    assert captured["url"] == "https://horus.synthetic.invalid/v1/nexus/inbound"
    assert captured["headers"]["Authorization"] == "Bearer synthetic-janus-token"
    assert captured["body"]["message_id"] == "evt-synthetic-001"
    assert captured["body"]["payload"]["observation_id"] == "obs-synthetic-001"
    assert store.delivered == ["evt-synthetic-001"]
    assert store.failed == []


def test_unallowlisted_target_is_dead_lettered_without_http(monkeypatch):
    store = FakeStore([row("UNG-UNLISTED")])
    configure(monkeypatch, store)
    calls = []
    monkeypatch.setattr(dispatch.urllib.request, "urlopen", lambda *a, **k: calls.append(a))

    assert dispatch.dispatch_once() == 1
    assert store.failed == [("evt-synthetic-001", "target_not_allowlisted", True)]
    assert calls == []


def test_missing_destination_token_is_permanent_failure(monkeypatch):
    store = FakeStore([row()])
    configure(monkeypatch, store, {"UNG-HORUS": "https://horus.synthetic.invalid"})

    assert dispatch.dispatch_once() == 1
    assert store.failed == [("evt-synthetic-001", "target_auth_not_configured", True)]


def test_transient_downstream_failure_is_scheduled_for_retry(monkeypatch):
    store = FakeStore([row()])
    configure(monkeypatch, store,
              {"UNG-HORUS": "https://horus.synthetic.invalid"},
              {"UNG-HORUS": "synthetic-janus-token"})

    def unavailable(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 503, "unavailable", {}, None)

    monkeypatch.setattr(dispatch.urllib.request, "urlopen", unavailable)

    assert dispatch.dispatch_once() == 1
    assert store.failed == [("evt-synthetic-001", "HTTPError", False)]


def test_unauthorized_destination_response_is_permanent_failure(monkeypatch):
    store = FakeStore([row()])
    configure(monkeypatch, store,
              {"UNG-HORUS": "https://horus.synthetic.invalid"},
              {"UNG-HORUS": "synthetic-janus-token"})

    def unauthorized(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 401, "unauthorized", {}, None)

    monkeypatch.setattr(dispatch.urllib.request, "urlopen", unauthorized)

    assert dispatch.dispatch_once() == 1
    assert store.failed == [("evt-synthetic-001", "destination_http_401", True)]
