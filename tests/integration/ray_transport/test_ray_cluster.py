"""Three nodes in one local Ray instance, talking only through RayTransport."""
import hashlib

import httpx
import pytest

ray = pytest.importorskip("ray")

from almacen.config import Peer  # noqa: E402
from almacen.rpc import cluster_pb2 as pb  # noqa: E402
from almacen.transport.base import PeerRejected, PeerUnreachable  # noqa: E402
from almacen.transport.ray_actor import NodeActor  # noqa: E402
from almacen.transport.ray_transport import RayTransport  # noqa: E402
from tests.integration.ray_transport.nodes import (  # noqa: E402
    node_settings,
    start,
    stop,
    wait_until_name_free,
)

pytestmark = pytest.mark.ray

NODES = ("node1", "node2", "node3")
# Addresses are not used by the Ray transport; placement only needs the ids.
PEERS = tuple(Peer(n, f"{n}:0") for n in NODES)


@pytest.fixture(scope="module")
def cluster(ray_instance, tmp_path_factory):
    base = tmp_path_factory.mktemp("ray")
    settings = {
        n: node_settings(
            base,
            n,
            PEERS,
            # R < N, so some node must fetch content from a peer.
            replication_factor=2,
            write_quorum=2,
        )
        for n in NODES
    }
    actors = []
    try:
        # Created together and awaited together, so the nodes start in parallel.
        actors = [NodeActor.options(name=n).remote(settings[n]) for n in NODES]
        ray.get([a.ready.remote() for a in actors], timeout=60)
        yield {n: settings[n].http_port for n in NODES}
    finally:
        stop(actors)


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


def test_a_killed_actor_is_unreachable_until_its_node_returns(cluster, transport, tmp_path):
    # Outside PEERS on purpose: losing it does not disturb the shared cluster.
    peer = Peer("node4", "node4:0")
    actor = start(node_settings(tmp_path / "first", "node4", ()))
    replacement = None
    try:
        transport.ping(peer, "node1", timeout=10)

        ray.kill(actor)
        with pytest.raises(PeerUnreachable):
            transport.ping(peer, "node1", timeout=10)

        # A new incarnation of the node registers under the same name. The
        # same transport must reach it, so the dead handle cannot have stayed
        # cached.
        wait_until_name_free("node4")
        replacement = start(node_settings(tmp_path / "second", "node4", ()))
        transport.ping(peer, "node1", timeout=10)
    finally:
        stop([a for a in (actor, replacement) if a is not None])


def test_a_call_past_its_deadline_is_unreachable(transport):
    # No actor call can come back in zero seconds: it has to cross to another
    # process and run there, so ray.get gives up at once.
    with pytest.raises(PeerUnreachable, match="DEADLINE_EXCEEDED"):
        transport.ping(PEERS[1], "node1", timeout=0)
    # A deadline says nothing about the peer's health: it stays reachable.
    transport.ping(PEERS[1], "node1", timeout=10)
