"""The shutdown timeouts of a Ray node must nest inside each other."""
import pytest

pytest.importorskip("ray")

from almacen import ray_launcher  # noqa: E402
from almacen.transport import ray_actor  # noqa: E402

# How long `docker stop` waits after SIGTERM before it sends SIGKILL.
DOCKER_STOP_GRACE_SECONDS = 10


def test_each_shutdown_stage_fits_inside_the_one_that_waits_for_it():
    assert (
        ray_actor.GRACEFUL_SHUTDOWN_SECONDS
        < ray_actor.SHUTDOWN_JOIN_SECONDS
        < ray_launcher.SHUTDOWN_TIMEOUT_SECONDS
        < DOCKER_STOP_GRACE_SECONDS
    )
