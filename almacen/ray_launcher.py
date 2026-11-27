"""Container entry point for a node running on the Ray transport.

`ray start` has already joined this container to the Ray cluster (see
docker/ray-entrypoint.sh). This process creates the node's actor on this
container's Ray node, waits until it serves HTTP, and then stays alive as its
owner: the actor is not detached, so it ends when this process does. See
docs/deployment.md, "Running on Ray".
"""
from __future__ import annotations

import os
import signal
import sys
import threading
import time
from typing import NoReturn

import ray
import structlog
from ray.exceptions import RayError
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from almacen.config import Settings
from almacen.observability import configure_logging_from_env
from almacen.transport.ray_actor import NodeActor
from almacen.transport.ray_transport import NAMESPACE

READY_TIMEOUT_SECONDS = 60.0
READY_POLL_SECONDS = 0.5
HEALTH_INTERVAL_SECONDS = 2.0
HEALTH_TIMEOUT_SECONDS = 10.0
STALE_NAME_WAIT_SECONDS = 10.0
# Above the actor's own shutdown bound (ray_actor.SHUTDOWN_JOIN_SECONDS), so
# a clean stop is waited for in full, and under docker stop's default 10 s grace.
SHUTDOWN_TIMEOUT_SECONDS = 8.0

log = structlog.get_logger(__name__)


def _evict_stale(name: str) -> None:
    """Kill an actor still holding this node's name from a previous run.

    A non-detached actor dies with its owner, but Ray notices the owner is gone
    asynchronously; a quick restart can find the name still taken.
    """
    try:
        stale = ray.get_actor(name, namespace=NAMESPACE)
    except ValueError:
        return
    log.warning("stale_node_actor_killed", node_id=name)
    ray.kill(stale)
    deadline = time.monotonic() + STALE_NAME_WAIT_SECONDS
    while time.monotonic() < deadline:
        try:
            ray.get_actor(name, namespace=NAMESPACE)
        except ValueError:
            return
        time.sleep(0.2)
    raise RuntimeError(f"actor name {name!r} still taken after killing it")


def main() -> int:
    configure_logging_from_env()
    # Installed before anything slow: `docker stop` can arrive while Ray
    # connects or the actor starts, and the default SIGTERM action would kill
    # this process without stopping the node cleanly.
    stop = threading.Event()
    _on_stop_signals(stop)

    settings = Settings.from_env()
    if settings.transport != "ray":
        log.error("wrong_transport", transport=settings.transport)
        return 2

    ray.init(address="auto", namespace=NAMESPACE)
    # ray.init replaces the SIGTERM handler with Ray's own, which logs the
    # signal and kills the process, so the node would never be shut down.
    _on_stop_signals(stop)
    _evict_stale(settings.node_id)
    if stop.is_set():
        # Nothing of this node exists yet, so there is nothing to stop.
        log.info("node_stopped_during_startup", node_id=settings.node_id)
        return 0
    # Pinned to this container's Ray node: the actor binds the HTTP port that
    # this container publishes, and its data directory is this container's volume.
    here = ray.get_runtime_context().get_node_id()
    actor = NodeActor.options(
        name=settings.node_id,
        scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=here, soft=False),
    ).remote(settings)
    if not _wait_ready(actor, stop):
        # Stopped before the node finished starting; the actor may already
        # hold the stores and the HTTP port, so it is still shut down.
        _shutdown(actor)
        log.info("node_stopped_during_startup", node_id=settings.node_id)
        return 0
    log.info("node_actor_ready", node_id=settings.node_id, http_port=settings.http_port)

    while not stop.wait(HEALTH_INTERVAL_SECONDS):
        try:
            serving = ray.get(actor.alive.remote(), timeout=HEALTH_TIMEOUT_SECONDS)
        except RayError as error:
            log.error("node_actor_lost", node_id=settings.node_id, error=type(error).__name__)
            _exit_without_ray_shutdown(1)
        if not serving:
            log.error("node_http_stopped", node_id=settings.node_id)
            return 1

    _shutdown(actor)
    log.info("node_stopped", node_id=settings.node_id)
    return 0


def _exit_without_ray_shutdown(code: int) -> NoReturn:
    """End the process at once, skipping the ray.shutdown that runs at exit.

    The actor is usually lost because this container cannot reach the Ray
    head. ray.shutdown then blocks on the unreachable head until a TCP timeout
    (about two minutes), keeping a node that is already cut off from the
    cluster running. The actor and Ray's processes end with the container.
    """
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


def _on_stop_signals(stop: threading.Event) -> None:
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())


def _wait_ready(actor, stop: threading.Event) -> bool:
    """Wait for the actor to serve HTTP; False if `stop` was set first.

    Polled in short slices rather than one blocking ray.get, because a signal
    handler only sets the event: the main thread has to come back and look.
    """
    pending = actor.ready.remote()
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while not stop.is_set():
        done, _ = ray.wait([pending], timeout=READY_POLL_SECONDS)
        if done:
            ray.get(pending)
            return True
        if time.monotonic() > deadline:
            raise TimeoutError(f"node actor not ready after {READY_TIMEOUT_SECONDS} s")
    return False


def _shutdown(actor) -> None:
    try:
        ray.get(actor.shutdown.remote(), timeout=SHUTDOWN_TIMEOUT_SECONDS)
    except RayError:
        pass


if __name__ == "__main__":
    sys.exit(main())
