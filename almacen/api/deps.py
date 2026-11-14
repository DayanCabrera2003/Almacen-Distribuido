# almacen/api/deps.py
"""FastAPI dependency providers and shared request-handling helpers."""
from __future__ import annotations

import uuid
from collections.abc import Callable

from fastapi import HTTPException, Request

from almacen.cluster.membership import Membership
from almacen.cluster.replication_client import ReplicationClient
from almacen.config import Settings
from almacen.domain.file_record import FileRecord
from almacen.domain.tags import InvalidTag, normalize_tag, parse_tag_list
from almacen.storage.blob_store import BlobStore
from almacen.storage.metadata_store import MetadataStore
from almacen.storage.protocols import MetadataStoreLike
from almacen.storage.tag_index import TagIndex


def get_blob_store(request: Request) -> BlobStore:
    return request.app.state.blob_store


def get_metadata_store(request: Request) -> MetadataStoreLike:
    return request.app.state.metadata_store


def get_node_id(request: Request) -> str:
    """This node's identity, which every CRDT mutation is attributed to."""
    return request.app.state.settings.node_id


def get_tag_index(request: Request) -> TagIndex:
    return request.app.state.tag_index


def get_replication_client(request: Request) -> ReplicationClient:
    return request.app.state.replication_client


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_membership(request: Request) -> Membership:
    return request.app.state.membership


def get_local_metadata_store(request: Request) -> MetadataStore:
    """The node's own replica, for reads that must not touch the network."""
    return request.app.state.local_metadata_store


def get_live_record(
    metadata_store: MetadataStoreLike, file_id: uuid.UUID
) -> FileRecord:
    """Look up a file, raising 404 if it's missing or tombstoned.

    A tombstoned file is indistinguishable from an unknown one via the API
    (docs/architecture.md §9).
    """
    record = metadata_store.get(file_id)
    if record is None or record.tombstone:
        raise HTTPException(status_code=404, detail="file not found")
    return record


def tag_or_422(raw: str) -> str:
    """Normalize one tag from a path or form value, or answer 422."""
    try:
        return normalize_tag(raw)
    except InvalidTag as error:
        raise HTTPException(status_code=422, detail=str(error)) from None


def tag_list_or_422(raw: str | None) -> set[str]:
    """Parse a comma-separated tag list from a form or query, or answer 422."""
    try:
        return parse_tag_list(raw)
    except InvalidTag as error:
        raise HTTPException(status_code=422, detail=str(error)) from None


class _RecordGone(Exception):
    """Raised inside a mutator when the record turned out not to be live."""


def mutate_live_record(
    metadata_store: MetadataStoreLike,
    file_id: uuid.UUID,
    mutator: Callable[[FileRecord], None],
) -> FileRecord:
    """Apply `mutator` to a live record atomically, or raise 404.

    Reading a record and writing it back in two separate calls loses concurrent
    updates, because the write replaces the whole stored value from a snapshot
    that may already be stale. Routing every read-modify-write through the
    store's `mutate` keeps the sequence under one lock.

    The liveness check happens *inside* the mutation, not before it, so a file
    deleted between the check and the write cannot be resurrected.
    """

    def guarded(record: FileRecord) -> None:
        if record.tombstone:
            raise _RecordGone
        mutator(record)

    try:
        updated = metadata_store.mutate(file_id, guarded)
    except _RecordGone:
        raise HTTPException(status_code=404, detail="file not found") from None

    if updated is None:
        raise HTTPException(status_code=404, detail="file not found")
    return updated
