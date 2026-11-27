"""The Ray actor that is one node of the cluster.

Under the Ray transport the actor hosts the whole node: it builds the FastAPI
app and serves it with uvicorn on a thread of its own, and it answers peers'
calls with the same servicers the gRPC server uses. One process holds the
stores, the membership view and the gossip loop, so peer calls and HTTP
requests see the same state. See docs/architecture.md §18.
"""
from __future__ import annotations

import threading
import time
from datetime import timedelta

import grpc
import ray
import uvicorn

from almacen.config import Settings
from almacen.main import create_app
from almacen.rpc import cluster_pb2 as cluster_pb
from almacen.rpc import replication_pb2 as replication_pb
from almacen.rpc.cluster_servicer import ClusterServicer
from almacen.rpc.replication_servicer import ReplicationServicer
from almacen.transport.base import HandlerRejected

READY_POLL_SECONDS = 0.05
# In-flight requests get GRACEFUL_SHUTDOWN_SECONDS to finish, and the join
# allows one more for the lifespan to stop gossip and close the stores. Both
# stay under the launcher's SHUTDOWN_TIMEOUT_SECONDS, which in turn stays under
# the 10 s that `docker stop` waits before killing the container.
GRACEFUL_SHUTDOWN_SECONDS = 5
SHUTDOWN_JOIN_SECONDS = 6.0
# Peer calls and HTTP requests run concurrently; one slow peer must not hold up
# every other call to this node.
MAX_CONCURRENT_CALLS = 16


class _CallContext:
    """The two things the servicers ask of a gRPC context, for a Ray call."""

    def __init__(self, sender: str = "unknown") -> None:
        self._sender = sender

    def peer(self) -> str:
        return self._sender

    def abort(self, code: grpc.StatusCode, details: str):
        raise HandlerRejected(f"{code.name}: {details}")


@ray.remote(num_cpus=0, max_concurrency=MAX_CONCURRENT_CALLS)
class NodeActor:
    def __init__(self, settings: Settings) -> None:
        self._app = create_app(settings)
        state = self._app.state
        self._replication = ReplicationServicer(state.blob_store)
        # The local store, as in build_server: records from peers must not be
        # pushed back out.
        self._cluster = ClusterServicer(
            state.local_metadata_store,
            node_id=settings.node_id,
            membership=state.membership,
            grace_ttl=timedelta(seconds=settings.grace_ttl_seconds),
        )
        # log_config=None keeps uvicorn from replacing the node's logging setup.
        # Off the main thread, uvicorn installs no signal handlers; the
        # launcher stops the server through shutdown().
        self._server = uvicorn.Server(
            uvicorn.Config(
                self._app,
                host="0.0.0.0",
                port=settings.http_port,
                log_config=None,
                timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_SECONDS,
            )
        )
        self._thread = threading.Thread(target=self._server.run, name="http", daemon=True)
        self._thread.start()

    # Lifecycle, called by the launcher.

    def ready(self, timeout: float = 30.0) -> bool:
        """Block until HTTP is being served (which also means the lifespan ran)."""
        deadline = time.monotonic() + timeout
        while not self._server.started:
            if not self._thread.is_alive() or time.monotonic() > deadline:
                raise RuntimeError("the node's HTTP server did not start")
            time.sleep(READY_POLL_SECONDS)
        return True

    def alive(self) -> bool:
        return self._thread.is_alive()

    def shutdown(self) -> None:
        """Stop serving; the app's lifespan stops gossip and closes the stores."""
        self._server.should_exit = True
        self._thread.join(SHUTDOWN_JOIN_SECONDS)

    # Peer calls, one per PeerTransport method.

    def put_blob(self, content: bytes, content_hash: str) -> None:
        chunk = replication_pb.BlobChunk(content_hash=content_hash, data=content)
        self._replication.PutBlob(iter([chunk]), _CallContext())

    def get_blob(self, content_hash: str) -> bytes:
        request = replication_pb.BlobRequest(content_hash=content_hash)
        return b"".join(c.data for c in self._replication.GetBlob(request, _CallContext()))

    def replicate_record(self, message: cluster_pb.FileRecordMsg, sender: str) -> None:
        self._cluster.ReplicateRecord(message, _CallContext(sender))

    def ping(self, from_node_id: str) -> None:
        self._cluster.Ping(cluster_pb.PingRequest(from_node_id=from_node_id), _CallContext())

    def gossip(self, request: cluster_pb.GossipDigest) -> cluster_pb.GossipDelta:
        return self._cluster.Gossip(request, _CallContext())
