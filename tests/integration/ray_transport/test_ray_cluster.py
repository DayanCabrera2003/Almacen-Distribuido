"""Three nodes in one local Ray instance, talking only through RayTransport."""
import hashlib

import httpx
import pytest

ray = pytest.importorskip("ray")

from almacen.config import Peer, Settings  # noqa: E402
from almacen.rpc import cluster_pb2 as pb  # noqa: E402
from almacen.transport.base import PeerRejected, PeerUnreachable  # noqa: E402
from almacen.transport.ray_actor import NodeActor  # noqa: E402
from almacen.transport.ray_transport import NAMESPACE, RayTransport  # noqa: E402
from tests.helpers import free_port  # noqa: E402

pytestmark = pytest.mark.ray

NODES = ("node1", "node2", "node3")
# Addresses are not used by the Ray transport; placement only needs the ids.
PEERS = tuple(Peer(n, f"{n}:0") for n in NODES)


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    ray.init(
        num_cpus=2,
        namespace=NAMESPACE,
        include_dashboard=False,
        object_store_memory=100 * 1024 * 1024,
        log_to_driver=False,
    )
    base = tmp_path_factory.mktemp("ray")
    ports = {n: free_port() for n in NODES}
    actors = {
        n: NodeActor.options(name=n).remote(
            Settings(
                data_dir=base / n / "blobs",
                db_path=base / n / "metadata.db",
                node_id=n,
                peers=PEERS,
                # R < N, so some node must fetch content from a peer.
                replication_factor=2,
                write_quorum=2,
                transport="ray",
                http_port=ports[n],
                gossip_interval_seconds=0,
            )
        )
        for n in NODES
    }
    ray.get([a.ready.remote() for a in actors.values()], timeout=60)
    yield ports
    ray.get([a.shutdown.remote() for a in actors.values()], timeout=30)
    ray.shutdown()


@pytest.fixture
def transport(cluster):
    return RayTransport("node1")


def test_an_upload_is_readable_from_every_node(cluster):
    response = httpx.post(
        f"http://127.0.0.1:{cluster['node1']}/files",
        files={"file": ("a.txt", b"hello ray")},
        data={"tags": "demo"},
        timeout=30,
    )
    assert response.status_code == 201, response.text
    file_id = response.json()["file_id"]
    for node in NODES:
        read = httpx.get(f"http://127.0.0.1:{cluster[node]}/files/{file_id}", timeout=30)
        assert read.status_code == 200, (node, read.text)
        assert read.content == b"hello ray"


def test_a_blob_round_trips_through_an_actor(transport):
    content = b"direct"
    content_hash = hashlib.sha256(content).hexdigest()
    transport.put_blob(PEERS[1], content, content_hash, timeout=10)
    assert transport.get_blob(PEERS[1], content_hash, timeout=10) == content


def test_a_mismatched_hash_is_rejected(transport):
    with pytest.raises(PeerRejected):
        transport.put_blob(PEERS[1], b"abc", "0" * 64, timeout=10)


def test_a_missing_blob_is_rejected(transport):
    with pytest.raises(PeerRejected):
        transport.get_blob(PEERS[1], "0" * 64, timeout=10)


def test_an_unknown_node_is_unreachable(transport):
    with pytest.raises(PeerUnreachable):
        transport.ping(Peer("node9", "node9:0"), "node1", timeout=5)


def test_ping_and_gossip_answer(transport):
    transport.ping(PEERS[2], "node1", timeout=10)
    delta = transport.gossip(PEERS[2], pb.GossipDigest(from_node_id="node1"), timeout=10)
    assert isinstance(delta, pb.GossipDelta)
