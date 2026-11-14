"""A peer connection that dies silently must not be used forever.

When a peer vanishes without closing its TCP connections — its address changed,
a cable was cut, a VM disappeared — nothing tells this node the connection is
gone. TCP only gives up after its retransmission limit (around fifteen minutes
on Linux), and until then gRPC considers the transport ready and keeps sending
every RPC into it. Each call times out, and the peer stays unreachable from this
node even once it is back at a new address.

The proxy below reproduces that: `freeze()` makes every open connection swallow
traffic without closing, while new connections are forwarded as usual — exactly
what a peer that moved to a new address looks like from the old connection.
"""
from __future__ import annotations

import socket
import threading
import time
from pathlib import Path

import grpc
import pytest

from almacen.cluster.channels import ChannelPool
from almacen.rpc import cluster_pb2 as cluster_pb
from almacen.rpc import cluster_pb2_grpc as cluster_grpc
from almacen.rpc.server import build_server
from almacen.storage.blob_store import BlobStore
from almacen.storage.metadata_store import MetadataStore
from tests.helpers import free_port


class BlackHoleProxy:
    """TCP forwarder whose open connections can be silently black-holed."""

    def __init__(self, target_port: int) -> None:
        self._target_port = target_port
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.port = self._listener.getsockname()[1]
        self._frozen: set[socket.socket] = set()
        self._open: list[socket.socket] = []
        self._lock = threading.Lock()
        self._closed = False
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def freeze(self) -> None:
        """Stop forwarding on every open connection, without closing any."""
        with self._lock:
            self._frozen.update(self._open)

    def close(self) -> None:
        self._closed = True
        self._listener.close()
        with self._lock:
            for sock in self._open:
                sock.close()

    def _accept_loop(self) -> None:
        while not self._closed:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            upstream = socket.create_connection(("127.0.0.1", self._target_port))
            with self._lock:
                self._open.extend([client, upstream])
            threading.Thread(target=self._pump, args=(client, upstream), daemon=True).start()
            threading.Thread(target=self._pump, args=(upstream, client), daemon=True).start()

    def _pump(self, source: socket.socket, sink: socket.socket) -> None:
        while True:
            try:
                data = source.recv(65536)
            except OSError:
                return
            if not data:
                return
            with self._lock:
                frozen = source in self._frozen
            if frozen:
                continue  # swallowed: the connection stays open but goes nowhere
            try:
                sink.sendall(data)
            except OSError:
                return


@pytest.fixture
def server_port(tmp_path: Path):
    port = free_port()
    server = build_server(
        blob_store=BlobStore(tmp_path / "blobs"),
        metadata_store=MetadataStore(tmp_path / "metadata.db"),
        node_id="node2",
        port=port,
    )
    server.start()
    yield port
    server.stop(0).wait()


def _ping(channel: grpc.Channel) -> bool:
    try:
        cluster_grpc.ClusterStub(channel).Ping(
            cluster_pb.PingRequest(from_node_id="node1"), timeout=0.5
        )
        return True
    except grpc.RpcError:
        return False


def test_pool_channel_recovers_from_a_silently_dead_connection(server_port: int):
    proxy = BlackHoleProxy(server_port)
    pool = ChannelPool(keepalive_time_ms=1000, keepalive_timeout_ms=1000)
    try:
        channel = pool.channel(f"127.0.0.1:{proxy.port}")
        assert _ping(channel)

        proxy.freeze()
        assert not _ping(channel)  # the old connection now goes nowhere

        # Keepalive detects the dead transport and the channel reconnects; the
        # new connection is forwarded normally.
        deadline = time.monotonic() + 10
        recovered = False
        while time.monotonic() < deadline and not recovered:
            recovered = _ping(channel)
        assert recovered, "channel kept using a dead connection"
    finally:
        pool.close()
        proxy.close()
