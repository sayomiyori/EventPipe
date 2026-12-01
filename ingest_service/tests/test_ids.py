"""Canonical storage identity: stable per (tenant, canonical event id)."""

import uuid

from ingest_service.app.ids import canonical_event_id

TENANT = uuid.UUID(int=7)
OTHER_TENANT = uuid.UUID(int=8)
RELAY_ID = "6f1e5b1a-3c8d-4a2f-9a0b-7c2d1e4f5a6b"


def fallback() -> str:
    return str(uuid.uuid4())


def test_same_tenant_and_canonical_id_is_stable():
    first = canonical_event_id(tenant_id=TENANT, metadata={"relay_event_id": RELAY_ID},
                               payload={"event_id": RELAY_ID}, fallback=fallback())
    second = canonical_event_id(tenant_id=TENANT, metadata={"relay_event_id": RELAY_ID},
                                payload={"event_id": RELAY_ID}, fallback=fallback())
    assert first == second
    assert uuid.UUID(first).version == 5


def test_tenant_scopes_the_identity():
    first = canonical_event_id(tenant_id=TENANT, metadata={"relay_event_id": RELAY_ID},
                               payload={}, fallback=fallback())
    other = canonical_event_id(tenant_id=OTHER_TENANT, metadata={"relay_event_id": RELAY_ID},
                               payload={}, fallback=fallback())
    assert first != other


def test_metadata_key_wins_and_payload_is_the_fallback():
    via_metadata = canonical_event_id(tenant_id=TENANT, metadata={"relay_event_id": RELAY_ID},
                                      payload={"event_id": str(uuid.UUID(int=1))}, fallback=fallback())
    metadata_only = canonical_event_id(tenant_id=TENANT, metadata={"relay_event_id": RELAY_ID},
                                       payload={}, fallback=fallback())
    assert via_metadata == metadata_only

    via_payload = canonical_event_id(tenant_id=TENANT, metadata={},
                                     payload={"event_id": RELAY_ID}, fallback=fallback())
    assert via_payload == metadata_only


def test_non_uuid_keys_and_absent_keys_keep_the_random_id():
    for metadata, payload in (
        ({"relay_event_id": "not-a-uuid"}, {}),
        ({}, {"event_id": 42}),
        ({}, {"event_id": {"nested": True}}),
        ({}, {}),
    ):
        marker = fallback()
        assert canonical_event_id(tenant_id=TENANT, metadata=metadata, payload=payload,
                                  fallback=marker) == marker
