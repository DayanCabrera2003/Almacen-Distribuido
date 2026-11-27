"""Node-to-node calls as method calls on each node's Ray actor.

Every node registers a named actor (`NodeActor`, named after its node id) in
the `almacen` namespace; calling a peer is calling its actor. See
docs/architecture.md §18.
"""
from __future__ import annotations

import threading

import ray
from ray.exceptions import GetTimeoutError, RayError, RayTaskError

from almacen.config import Peer
from almacen.rpc import cluster_pb2 as cluster_pb
from almacen.transport.base import HandlerRejected, PeerRejected, PeerUnreachable

NAMESPACE = "almacen"


class RayTransport:
    """`PeerTransport` over Ray actor calls, with cached actor handles."""

    def __init__(self, node_id: str, namespace: str = NAMESPACE) -> None:
        # Sent along with records, so the receiver's conflict log can name us.
        self._node_id = node_id
        self._namespace = namespace
        self._handles: dict[str, ray.actor.ActorHandle] = {}
        self._lock = threading.Lock()

    def put_blob(self, peer: Peer, content: bytes, content_hash: str, *, timeout: float) -> None:
        self._call(peer, "put_blob", content, content_hash, timeout=timeout)

    def get_blob(self, peer: Peer, content_hash: str, *, timeout: float) -> bytes:
        return self._call(peer, "get_blob", content_hash, timeout=timeout)

    def replicate_record(
        self, peer: Peer, message: cluster_pb.FileRecordMsg, *, timeout: float
    ) -> None:
        self._call(peer, "replicate_record", message, self._node_id, timeout=timeout)

    def ping(self, peer: Peer, from_node_id: str, *, timeout: float) -> None:
        self._call(peer, "ping", from_node_id, timeout=timeout)

    def gossip(
        self, peer: Peer, request: cluster_pb.GossipDigest, *, timeout: float
    ) -> cluster_pb.GossipDelta:
        return self._call(peer, "gossip", request, timeout=timeout)

    def close(self) -> None:
        with self._lock:
            self._handles.clear()

    def _call(self, peer: Peer, method: str, *args, timeout: float):
        handle = self._handle(peer)
        try:
            return ray.get(getattr(handle, method).remote(*args), timeout=timeout)
        except RayTaskError as error:
            # Checked first, because a RayTaskError is also a RayError. Only a
            # deliberate refusal is a rejection; any other exception in the
            # handler (a bug, a disk error) is, as under gRPC's UNKNOWN status,
            # a peer that could not answer.
            cause = getattr(error, "cause", None)
            if isinstance(cause, HandlerRejected):
                raise PeerRejected(str(cause)) from error
            raise PeerUnreachable(type(cause or error).__name__) from error
        except GetTimeoutError as error:
            # The call may still complete on the peer; like a gRPC deadline, the
            # caller just stops waiting for it.
            raise PeerUnreachable("DEADLINE_EXCEEDED") from error
        except RayError as error:
            # The actor is gone (node died, or was partitioned and declared dead
            # by the head). Forget the handle: if the node comes back it
            # registers a new actor under the same name.
            self._forget(peer)
            raise PeerUnreachable(type(error).__name__) from error

    def _handle(self, peer: Peer):
        with self._lock:
            handle = self._handles.get(peer.node_id)
        if handle is not None:
            return handle
        try:
            handle = ray.get_actor(peer.node_id, namespace=self._namespace)
        except ValueError as error:
            # No live actor holds that name: the node is down or not up yet.
            raise PeerUnreachable(f"no actor named {peer.node_id}") from error
        except (RayError, ConnectionError) as error:
            # The lookup goes through the head; if the head cannot be reached,
            # neither can the peer, as far as this node can tell. Callers only
            # handle PeerError, so nothing else may escape.
            raise PeerUnreachable(type(error).__name__) from error
        with self._lock:
            self._handles[peer.node_id] = handle
        return handle

    def _forget(self, peer: Peer) -> None:
        with self._lock:
            self._handles.pop(peer.node_id, None)
