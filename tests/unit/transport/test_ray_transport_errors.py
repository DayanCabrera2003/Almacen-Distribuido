"""RayTransport's error mapping when the actor lookup itself fails.

No Ray instance is started: `ray.get_actor` is replaced, because the point is
what the transport does with each kind of lookup failure.
"""
import pytest

pytest.importorskip("ray")

from ray.exceptions import RaySystemError  # noqa: E402

from almacen.config import Peer  # noqa: E402
from almacen.transport import ray_transport  # noqa: E402
from almacen.transport.base import PeerUnreachable  # noqa: E402
from almacen.transport.ray_transport import RayTransport  # noqa: E402

PEER = Peer("node2", "node2:0")


@pytest.mark.parametrize(
    "error",
    [
        ValueError("no actor"),
        RaySystemError("head unreachable"),
        ConnectionError("connection refused"),
    ],
    ids=["missing", "ray-error", "connection-error"],
)
def test_a_failed_lookup_is_an_unreachable_peer(monkeypatch, error):
    def fail(*_args, **_kwargs):
        raise error

    monkeypatch.setattr(ray_transport.ray, "get_actor", fail)
    with pytest.raises(PeerUnreachable):
        RayTransport("node1").ping(PEER, "node1", timeout=1)
