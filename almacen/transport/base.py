"""The node-to-node plane, independent of how its messages travel.

The cluster logic (replication, metadata push, gossip) talks to peers only
through `PeerTransport`. Two implementations exist: gRPC
(`grpc_transport.py`, the default) and Ray actors (`ray_transport.py`). See
docs/architecture.md §18.
"""
from __future__ import annotations

from typing import Protocol

from almacen.config import Peer
from almacen.rpc import cluster_pb2 as cluster_pb


class PeerError(Exception):
    """A call to a peer did not succeed. Callers catch this base class.

    The message is a short reason, such as a status name (UNAVAILABLE), so
    that it can go straight into a log field.
    """


class PeerUnreachable(PeerError):
    """The peer could not be reached in time: down, partitioned, or too slow."""


class PeerRejected(PeerError):
    """The peer answered and refused the request (bad input, missing blob)."""


class HandlerRejected(Exception):
    """Raised inside a node when it refuses a peer's request.

    The Ray counterpart of a gRPC abort: the Ray transport turns it, and only
    it, into `PeerRejected` on the caller's side. Defined here, not beside the
    actor, so that `ray_transport` need not import the actor module.
    """


class PeerTransport(Protocol):
    """The calls one node makes to another.

    On failure every method raises only `PeerUnreachable` or `PeerRejected`
    (both `PeerError`); no transport-specific exception reaches the caller.
    """

    def put_blob(
        self, peer: Peer, content: bytes, content_hash: str, *, timeout: float
    ) -> None: ...

    def get_blob(self, peer: Peer, content_hash: str, *, timeout: float) -> bytes: ...

    def replicate_record(
        self, peer: Peer, message: cluster_pb.FileRecordMsg, *, timeout: float
    ) -> None: ...

    def ping(self, peer: Peer, from_node_id: str, *, timeout: float) -> None: ...

    def gossip(
        self, peer: Peer, request: cluster_pb.GossipDigest, *, timeout: float
    ) -> cluster_pb.GossipDelta: ...

    def close(self) -> None: ...
