"""Gossip running inside node actors, over the Ray transport."""
import time

import httpx
import pytest

ray = pytest.importorskip("ray")

from almacen.config import Peer  # noqa: E402
from tests.integration.ray_transport.nodes import node_settings, start, stop  # noqa: E402

pytestmark = pytest.mark.ray

PEERS = (Peer("gossip1", "gossip1:0"), Peer("gossip2", "gossip2:0"))
CONVERGENCE_TIMEOUT_SECONDS = 20.0


def _settings(base, node_id):
    return node_settings(
        base,
        node_id,
        PEERS,
        # W=1, so a write succeeds while the other node does not exist yet.
        replication_factor=2,
        write_quorum=1,
        gossip_interval_seconds=0.5,
        rpc_timeout_seconds=2,
    )


def test_a_node_that_missed_a_write_gets_it_by_gossip(ray_instance, tmp_path):
    first = _settings(tmp_path, "gossip1")
    second = _settings(tmp_path, "gossip2")
    actors = []
    try:
        actors.append(start(first))
        # gossip2 has no actor yet, so the write's push to it fails: the only
        # way it can learn of this file later is anti-entropy.
        response = httpx.post(
            f"http://127.0.0.1:{first.http_port}/files",
            files={"file": ("late.txt", b"missed the push")},
            timeout=30,
        )
        assert response.status_code == 201, response.text
        file_id = response.json()["file_id"]

        actors.append(start(second))
        url = f"http://127.0.0.1:{second.http_port}/files/{file_id}"
        deadline = time.monotonic() + CONVERGENCE_TIMEOUT_SECONDS
        while True:
            read = httpx.get(url, timeout=10)
            if read.status_code == 200 or time.monotonic() > deadline:
                break
            time.sleep(0.2)
        assert read.status_code == 200, read.text
        assert read.content == b"missed the push"
    finally:
        stop(actors)
