import hashlib
from pathlib import Path

import pytest

from almacen.config import Peer
from almacen.rpc import cluster_pb2 as pb
from almacen.rpc.server import build_server
from almacen.storage.blob_store import BlobStore
from almacen.storage.metadata_store import MetadataStore
from almacen.transport.base import PeerRejected, PeerUnreachable
from almacen.transport.grpc_transport import GrpcTransport
from tests.helpers import free_port


@pytest.fixture
def peer(tmp_path: Path):
    port = free_port()
    server = build_server(
        blob_store=BlobStore(tmp_path / "blobs"),
        metadata_store=MetadataStore(tmp_path / "metadata.db"),
        node_id="node2",
        port=port,
    )
    server.start()
    yield Peer("node2", f"127.0.0.1:{port}")
    server.stop(0).wait()


@pytest.fixture
def transport():
    t = GrpcTransport()
    yield t
    t.close()


def test_a_blob_round_trips(peer, transport):
    content = b"x" * (3 << 20)  # spans several chunks
    content_hash = hashlib.sha256(content).hexdigest()
    transport.put_blob(peer, content, content_hash, timeout=5)
    assert transport.get_blob(peer, content_hash, timeout=5) == content


def test_a_mismatched_hash_is_rejected(peer, transport):
    with pytest.raises(PeerRejected):
        transport.put_blob(peer, b"abc", "0" * 64, timeout=5)


def test_a_missing_blob_is_rejected(peer, transport):
    with pytest.raises(PeerRejected):
        transport.get_blob(peer, "0" * 64, timeout=5)


def test_ping_and_gossip_answer(peer, transport):
    transport.ping(peer, "node1", timeout=5)
    delta = transport.gossip(peer, pb.GossipDigest(from_node_id="node1"), timeout=5)
    assert isinstance(delta, pb.GossipDelta)


def test_a_closed_port_is_unreachable(transport):
    with pytest.raises(PeerUnreachable):
        transport.ping(Peer("node9", f"127.0.0.1:{free_port()}"), "node1", timeout=1)
