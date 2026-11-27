"""Node-to-node calls over gRPC: the default transport.

See docs/architecture.md §4 (communication planes) and §18.
"""
from __future__ import annotations

from collections.abc import Iterator

import grpc

from almacen.cluster.channels import ChannelPool
from almacen.config import Peer
from almacen.observability import describe_error
from almacen.rpc import cluster_pb2 as cluster_pb
from almacen.rpc import cluster_pb2_grpc
from almacen.rpc import replication_pb2 as replication_pb
from almacen.rpc import replication_pb2_grpc
from almacen.rpc.replication_servicer import CHUNK_SIZE
from almacen.transport.base import PeerError, PeerRejected, PeerUnreachable

# Status codes the servicers set on purpose when they refuse a request. Any
# other status means the call did not get a considered answer.
_REFUSALS = frozenset({grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.NOT_FOUND})


def translate(error: grpc.RpcError) -> PeerError:
    """Map a gRPC failure to the transport-neutral error a caller handles."""
    status = None
    code = getattr(error, "code", None)
    if callable(code):
        try:
            status = code()
        except Exception:  # noqa: BLE001 - some RpcErrors carry no status
            status = None
    kind = PeerRejected if status in _REFUSALS else PeerUnreachable
    return kind(describe_error(error))


class GrpcTransport:
    """`PeerTransport` over a shared pool of long-lived gRPC channels."""

    def __init__(self, channels: ChannelPool | None = None) -> None:
        self.channels = channels or ChannelPool()

    def put_blob(
        self, peer: Peer, content: bytes, content_hash: str, *, timeout: float
    ) -> None:
        try:
            stub = replication_pb2_grpc.ReplicationStub(self.channels.channel(peer.address))
            stub.PutBlob(_chunks(content, content_hash), timeout=timeout)
        except grpc.RpcError as error:
            raise translate(error) from error

    def get_blob(self, peer: Peer, content_hash: str, *, timeout: float) -> bytes:
        try:
            stub = replication_pb2_grpc.ReplicationStub(self.channels.channel(peer.address))
            return b"".join(
                chunk.data
                for chunk in stub.GetBlob(
                    replication_pb.BlobRequest(content_hash=content_hash), timeout=timeout
                )
            )
        except grpc.RpcError as error:
            raise translate(error) from error

    def replicate_record(
        self, peer: Peer, message: cluster_pb.FileRecordMsg, *, timeout: float
    ) -> None:
        try:
            self._cluster(peer).ReplicateRecord(message, timeout=timeout)
        except grpc.RpcError as error:
            raise translate(error) from error

    def ping(self, peer: Peer, from_node_id: str, *, timeout: float) -> None:
        try:
            self._cluster(peer).Ping(
                cluster_pb.PingRequest(from_node_id=from_node_id), timeout=timeout
            )
        except grpc.RpcError as error:
            raise translate(error) from error

    def gossip(
        self, peer: Peer, request: cluster_pb.GossipDigest, *, timeout: float
    ) -> cluster_pb.GossipDelta:
        try:
            return self._cluster(peer).Gossip(request, timeout=timeout)
        except grpc.RpcError as error:
            raise translate(error) from error

    def close(self) -> None:
        self.channels.close()

    def _cluster(self, peer: Peer):
        # Looked up on the module at call time, so tests can substitute a stub.
        return cluster_pb2_grpc.ClusterStub(self.channels.channel(peer.address))


def _chunks(content: bytes, content_hash: str) -> Iterator[replication_pb.BlobChunk]:
    if not content:
        # An empty blob is still a blob. Without this, range() yields nothing and
        # the receiver sees a stream with no chunks, which it cannot distinguish
        # from a malformed request and therefore rejects — so every remote
        # replica would refuse an empty file and the write quorum would fail.
        yield replication_pb.BlobChunk(content_hash=content_hash, data=b"")
        return
    for offset in range(0, len(content), CHUNK_SIZE):
        yield replication_pb.BlobChunk(
            content_hash=content_hash, data=content[offset : offset + CHUNK_SIZE]
        )
