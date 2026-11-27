"""One local Ray instance for every test in this package.

Session-scoped because starting Ray costs seconds; each module starts its own
actors on it.
"""
import pytest


@pytest.fixture(scope="session")
def ray_instance():
    ray = pytest.importorskip("ray")
    from almacen.transport.ray_transport import NAMESPACE

    ray.init(
        num_cpus=2,
        namespace=NAMESPACE,
        include_dashboard=False,
        object_store_memory=100 * 1024 * 1024,
        log_to_driver=False,
    )
    try:
        yield ray
    finally:
        ray.shutdown()
