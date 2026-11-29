import json

from durable_delivery import Delivery, DeliveryPlanner
from delivery_runtime import SQLiteDeliveryStore


def test_idempotency_key_survives_dead_letter(tmp_path):
    store = SQLiteDeliveryStore(str(tmp_path / "pulsar.db"))
    planner = DeliveryPlanner(store)
    first = Delivery("UNG-NEXUS", ["UNG-HORUS"], "orbit.pass", {"x": 1},
                     message_id="msg-first", idempotency_key="logical-operation-1")
    assert planner.enqueue(first) is True
    store.dead_letter(first)

    retry_with_new_transport_id = Delivery(
        "UNG-NEXUS", ["UNG-HORUS"], "orbit.pass", {"x": 1},
        message_id="msg-second", idempotency_key="logical-operation-1"
    )
    assert planner.enqueue(retry_with_new_transport_id) is False
    assert store.seen("logical-operation-1") is True


def test_atomic_save_rejects_same_key_with_different_message_id(tmp_path):
    store = SQLiteDeliveryStore(str(tmp_path / "pulsar.db"))
    first = Delivery("A", ["B"], "event", {}, message_id="one", idempotency_key="same")
    second = Delivery("A", ["B"], "event", {}, message_id="two", idempotency_key="same")
    store.save(first)
    from durable_delivery import DuplicateDelivery
    import pytest
    with pytest.raises(DuplicateDelivery):
        store.save(second)


def test_claim_due_leases_row_and_does_not_double_claim(tmp_path):
    store = SQLiteDeliveryStore(str(tmp_path / "pulsar.db"))
    delivery = Delivery("A", ["B"], "event", {}, message_id="lease-1")
    store.save(delivery)

    claimed = store.claim_due(limit=10, lease_seconds=60)
    assert [row["message_id"] for row in claimed] == ["lease-1"]
    assert store.claim_due(limit=10, lease_seconds=60) == []


def test_expired_processing_lease_can_be_reclaimed(tmp_path):
    store = SQLiteDeliveryStore(str(tmp_path / "pulsar.db"))
    delivery = Delivery("A", ["B"], "event", {}, message_id="lease-2")
    store.save(delivery)
    store.claim_due(limit=1, lease_seconds=60)
    c = store.c()
    c.execute("UPDATE delivery_queue SET lease_until='2000-01-01T00:00:00+00:00' WHERE message_id='lease-2'")
    c.close()

    claimed = store.claim_due(limit=1, lease_seconds=60)
    assert len(claimed) == 1
    assert claimed[0]["message_id"] == "lease-2"


def test_delivery_payload_metadata_survives_envelope_mapping():
    from generic_delivery import _delivery_envelope
    row = {
        "message_id": "m-1", "source": "UNG-DRACO", "target": "UNG-HORUS",
        "event_type": "observation.detected", "priority": 80,
        "payload_json": json.dumps({
            "body": {"observation_id": "obs-1"},
            "correlation_id": "corr-1", "trace_id": "trace-1",
            "schema_version": "1.2.0", "classification": "internal"
        })
    }
    event = _delivery_envelope(row)
    assert event["payload"] == {"observation_id": "obs-1"}
    assert event["correlation_id"] == "corr-1"
    assert event["trace_id"] == "trace-1"
    assert event["schema_version"] == "1.2.0"
    assert event["classification"] == "internal"
