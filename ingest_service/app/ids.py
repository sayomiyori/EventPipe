"""Canonical storage identity for ingested events.

The storage id must be stable for a repeated delivery of the same logical event,
otherwise the consumer cannot deduplicate: a random id per POST always inserts a
second row and a second object. Producers that carry a canonical event id (the
root relay sets ``metadata.relay_event_id`` and mirrors it into
``payload.event_id``) therefore get a UUIDv5 derived from tenant plus that id.
Anything else keeps the historical random id.
"""

from uuid import NAMESPACE_URL, UUID, uuid5

CANONICAL_METADATA_KEY = "relay_event_id"
CANONICAL_PAYLOAD_KEY = "event_id"


def _canonical_key(metadata: dict[str, str], payload: dict) -> str | None:
    candidate = metadata.get(CANONICAL_METADATA_KEY)
    if candidate is None:
        candidate = payload.get(CANONICAL_PAYLOAD_KEY)
    if not isinstance(candidate, str):
        return None
    try:
        UUID(candidate)
    except ValueError:
        return None
    return candidate


def canonical_event_id(*, tenant_id, metadata: dict[str, str], payload: dict, fallback: str) -> str:
    key = _canonical_key(metadata, payload)
    if key is None:
        return fallback
    return str(uuid5(NAMESPACE_URL, f"eventpipe:{tenant_id or ''}:{key}"))
