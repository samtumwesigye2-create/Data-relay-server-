from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request

import app as core

POLL_SECONDS = max(0.5, float(os.getenv("PULSAR_DISPATCH_POLL_SECONDS", "1.0")))
DELIVERY_TIMEOUT = max(1.0, float(os.getenv("PULSAR_DISPATCH_TIMEOUT", "8.0")))
LEASE_SECONDS = max(10, int(os.getenv("PULSAR_DISPATCH_LEASE_SECONDS", "30")))
_started = False
_lock = threading.Lock()


def _json_env(name: str) -> dict:
    raw = os.getenv(name, "{}")
    try:
        value = json.loads(raw)
        return value if isinstance(value, dict) else {}
    except json.JSONDecodeError:
        return {}


def _target_config() -> dict[str, dict[str, str]]:
    urls = {str(k).upper(): str(v).rstrip("/") for k, v in _json_env("PULSAR_TARGET_URLS_JSON").items() if isinstance(v, str) and v.strip()}
    tokens = {str(k).upper(): str(v) for k, v in _json_env("PULSAR_TARGET_TOKENS_JSON").items() if isinstance(v, str) and v}
    # Backward-compatible explicit MACHINE-MIND endpoint; it still requires
    # a target-scoped NEXUS bearer token before it can receive deliveries.
    legacy_url = os.getenv("MACHINE_MIND_BASE_URL", "").rstrip("/")
    legacy_token = os.getenv("MACHINE_MIND_NEXUS_TOKEN", "")
    if legacy_url:
        urls.setdefault("MACHINE-MIND", legacy_url)
    if legacy_token:
        tokens.setdefault("MACHINE-MIND", legacy_token)
    return {target: {"url": url, "token": tokens.get(target, "")}
            for target, url in urls.items()}


def _delivery_envelope(row: dict) -> dict:
    metadata = json.loads(row.get("payload_json") or "{}")
    body = metadata.get("body") if isinstance(metadata, dict) else None
    if body is None:
        body = metadata
    return {
        "message_id": row["message_id"],
        "source_system": row["source"],
        "target_system": row["target"],
        "message_type": row["event_type"],
        "payload": body if isinstance(body, dict) else {"value": body},
        "correlation_id": metadata.get("correlation_id") if isinstance(metadata, dict) else None,
        "trace_id": metadata.get("trace_id") if isinstance(metadata, dict) else None,
        "schema_version": (metadata.get("schema_version") if isinstance(metadata, dict) else None) or "1.0",
        "priority": int(row.get("priority") or 50),
        "classification": (metadata.get("classification") if isinstance(metadata, dict) else None) or "internal",
    }


def _deliver(row: dict, config: dict[str, str]) -> None:
    if not config.get("token"):
        raise PermanentDeliveryError("target_auth_not_configured")
    target_url = config["url"] + "/v1/nexus/inbound"
    request = urllib.request.Request(
        target_url,
        data=json.dumps(_delivery_envelope(row), separators=(",", ":"), ensure_ascii=False).encode(),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + config["token"],
            "User-Agent": "UNG-PULSAR/generic-dispatch",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=DELIVERY_TIMEOUT) as response:
            if not 200 <= int(response.status) < 300:
                raise RuntimeError("destination_http_" + str(response.status))
    except urllib.error.HTTPError as exc:
        if exc.code not in (408, 429) and not 500 <= exc.code < 600:
            raise PermanentDeliveryError("destination_http_" + str(exc.code)) from exc
        raise


class PermanentDeliveryError(Exception):
    pass


def dispatch_once(limit: int = 50) -> int:
    """Claim and dispatch a bounded batch. Exposed for deterministic tests."""
    configs = _target_config()
    rows = core.delivery_store.claim_due(limit=limit, lease_seconds=LEASE_SECONDS)
    processed = 0
    for row in rows:
        target = str(row.get("target") or "").upper()
        config = configs.get(target)
        if not config:
            core.delivery_store.mark_failed(row, "target_not_allowlisted", permanent=True)
            processed += 1
            continue
        try:
            _deliver(row, config)
            core.delivery_store.mark_delivered(row["message_id"])
        except PermanentDeliveryError as exc:
            core.delivery_store.mark_failed(row, str(exc), permanent=True)
        except Exception as exc:
            core.delivery_store.mark_failed(row, type(exc).__name__)
        processed += 1
    return processed


def _run() -> None:
    while True:
        try:
            dispatch_once()
        except Exception as exc:
            print("PULSAR_GENERIC_DISPATCH error=" + type(exc).__name__, flush=True)
        time.sleep(POLL_SECONDS)


def start() -> None:
    global _started
    with _lock:
        if _started:
            return
        _started = True
        threading.Thread(target=_run, name="pulsar-generic-dispatch", daemon=True).start()
