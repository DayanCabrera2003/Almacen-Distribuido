"""Starting and stopping NodeActors for the Ray integration tests."""
import time
from pathlib import Path

import ray

from almacen.config import Peer, Settings
from almacen.transport.ray_actor import NodeActor
from almacen.transport.ray_transport import NAMESPACE
from tests.helpers import free_port

READY_TIMEOUT_SECONDS = 60
SHUTDOWN_TIMEOUT_SECONDS = 30


def node_settings(base: Path, node_id: str, peers: tuple[Peer, ...], **overrides) -> Settings:
    values = dict(
        data_dir=base / node_id / "blobs",
        db_path=base / node_id / "metadata.db",
        node_id=node_id,
        peers=peers,
        transport="ray",
        http_port=free_port(),
        gossip_interval_seconds=0,
    )
    values.update(overrides)
    return Settings(**values)


def start(settings: Settings):
    """Create the named actor for `settings` and wait until it serves HTTP."""
    actor = NodeActor.options(name=settings.node_id).remote(settings)
    ray.get(actor.ready.remote(), timeout=READY_TIMEOUT_SECONDS)
    return actor


def stop(actors) -> None:
    """Shut actors down cleanly, then make sure they are gone.

    A failed shutdown (the actor already died) must not keep the others up.
    """
    for actor in actors:
        try:
            ray.get(actor.shutdown.remote(), timeout=SHUTDOWN_TIMEOUT_SECONDS)
        except ray.exceptions.RayError:
            pass
        ray.kill(actor)


def wait_until_name_free(name: str, timeout: float = 10.0) -> None:
    """Ray releases a dead actor's name asynchronously; wait for it."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            ray.get_actor(name, namespace=NAMESPACE)
        except ValueError:
            return
        time.sleep(0.1)
    raise TimeoutError(f"actor name {name!r} still taken after {timeout} s")
