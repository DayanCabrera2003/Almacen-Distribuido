# almacen/config.py
"""Node configuration: local storage plus static cluster membership."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_GRPC_PORT = 50051
DEFAULT_NODE_ID = "node1"
# Ceiling on how long one replicated write waits on an unresponsive peer, and
# therefore on how long a client request can take when a peer is black-holed.
DEFAULT_RPC_TIMEOUT_SECONDS = 5.0
DEFAULT_GOSSIP_INTERVAL_SECONDS = 5.0
DEFAULT_SUSPICION_TIMEOUT_SECONDS = 15.0
DEFAULT_GOSSIP_FANOUT = 2
DEFAULT_BLOB_CATCHUP_BUDGET = 8
# 24 hours. This is the safety margin that stops a deleted file being resurrected
# by a node returning from a partition, so the production default is deliberately
# long; the demo deployment overrides it to seconds.
DEFAULT_GRACE_TTL_SECONDS = 86400.0
DEFAULT_GC_BUDGET = 32
DEFAULT_HTTP_PORT = 8000
TRANSPORTS = ("grpc", "ray")


@dataclass(frozen=True)
class Peer:
    """One node in the cluster. `address` is used by the gRPC transport only."""

    node_id: str
    address: str  # "host:port"

    @classmethod
    def parse(cls, raw: str) -> "Peer":
        """Parse a `node_id@host:port` entry from ALMACEN_PEERS."""
        node_id, _, address = raw.strip().partition("@")
        if not node_id or not address:
            raise ValueError(
                f"malformed peer entry {raw!r}: expected 'node_id@host:port'"
            )
        return cls(node_id=node_id, address=address)


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    db_path: Path
    node_id: str = DEFAULT_NODE_ID
    grpc_port: int = DEFAULT_GRPC_PORT
    # Every node in the cluster, including this one. Empty means "just me",
    # which is how single-node development and most tests run.
    peers: tuple[Peer, ...] = field(default_factory=tuple)
    replication_factor: int = 3
    write_quorum: int = 2
    rpc_timeout_seconds: float = DEFAULT_RPC_TIMEOUT_SECONDS
    # Zero or less disables the background gossip loop entirely. That is
    # load-bearing, not a convenience: without it every multi-node test fixture
    # would start real gossip threads on a real clock, and teardown would block
    # on rounds already in flight against servers that have stopped.
    gossip_interval_seconds: float = DEFAULT_GOSSIP_INTERVAL_SECONDS
    suspicion_timeout_seconds: float = DEFAULT_SUSPICION_TIMEOUT_SECONDS
    gossip_fanout: int = DEFAULT_GOSSIP_FANOUT
    blob_catchup_budget: int = DEFAULT_BLOB_CATCHUP_BUDGET
    grace_ttl_seconds: float = DEFAULT_GRACE_TTL_SECONDS
    gc_budget: int = DEFAULT_GC_BUDGET
    # Which node-to-node plane to use; see docs/architecture.md §18.
    transport: str = "grpc"
    # Only read when the node is started by the Ray launcher, which serves HTTP
    # itself; under plain uvicorn the port is uvicorn's --port.
    http_port: int = DEFAULT_HTTP_PORT

    def __post_init__(self) -> None:
        if self.replication_factor < 1:
            raise ValueError(
                f"replication_factor must be >= 1, got {self.replication_factor}"
            )
        if self.write_quorum < 1:
            raise ValueError(f"write_quorum must be >= 1, got {self.write_quorum}")
        if self.rpc_timeout_seconds <= 0:
            raise ValueError(
                f"rpc_timeout_seconds must be > 0, got {self.rpc_timeout_seconds}"
            )
        if self.suspicion_timeout_seconds <= 0:
            raise ValueError(
                "suspicion_timeout_seconds must be > 0, got "
                f"{self.suspicion_timeout_seconds}"
            )
        if self.gossip_fanout < 1:
            raise ValueError(f"gossip_fanout must be >= 1, got {self.gossip_fanout}")
        if self.blob_catchup_budget < 1:
            raise ValueError(
                f"blob_catchup_budget must be >= 1, got {self.blob_catchup_budget}"
            )
        if self.grace_ttl_seconds <= 0:
            raise ValueError(
                f"grace_ttl_seconds must be > 0, got {self.grace_ttl_seconds}"
            )
        if self.gc_budget < 1:
            raise ValueError(f"gc_budget must be >= 1, got {self.gc_budget}")
        if not 0 < self.http_port < 65536:
            raise ValueError(f"http_port must be in 1..65535, got {self.http_port}")
        if self.transport not in TRANSPORTS:
            raise ValueError(
                f"transport must be one of {TRANSPORTS}, got {self.transport!r}"
            )
        if self.write_quorum > self.replication_factor:
            raise ValueError(
                f"write_quorum ({self.write_quorum}) cannot exceed "
                f"replication_factor ({self.replication_factor})"
            )
        if self.peers and self.node_id not in {p.node_id for p in self.peers}:
            raise ValueError(
                f"node_id {self.node_id!r} does not appear in the peer list "
                f"{[p.node_id for p in self.peers]}"
            )

    @property
    def gossip_enabled(self) -> bool:
        return self.gossip_interval_seconds > 0

    @property
    def node_ids(self) -> list[str]:
        """Every node id in the cluster, for placement decisions."""
        return [p.node_id for p in self.peers] if self.peers else [self.node_id]

    @property
    def remote_peers(self) -> tuple[Peer, ...]:
        """Every peer except this node."""
        return tuple(p for p in self.peers if p.node_id != self.node_id)

    def peer(self, node_id: str) -> Peer | None:
        """The peer with this node id, or None if it is not in the cluster."""
        return next((p for p in self.peers if p.node_id == node_id), None)

    def peer_address(self, node_id: str) -> str | None:
        peer = self.peer(node_id)
        return peer.address if peer else None

    @classmethod
    def from_env(cls) -> "Settings":
        base_dir = Path(os.environ.get("ALMACEN_DATA_DIR", "./data"))
        raw_peers = os.environ.get("ALMACEN_PEERS", "").strip()
        peers = tuple(
            Peer.parse(entry) for entry in raw_peers.split(",") if entry.strip()
        )
        return cls(
            data_dir=base_dir / "blobs",
            db_path=base_dir / "metadata.db",
            node_id=os.environ.get("ALMACEN_NODE_ID", DEFAULT_NODE_ID),
            grpc_port=int(os.environ.get("ALMACEN_GRPC_PORT", DEFAULT_GRPC_PORT)),
            peers=peers,
            replication_factor=int(os.environ.get("ALMACEN_REPLICATION_FACTOR", 3)),
            write_quorum=int(os.environ.get("ALMACEN_WRITE_QUORUM", 2)),
            rpc_timeout_seconds=float(
                os.environ.get("ALMACEN_RPC_TIMEOUT_SECONDS", DEFAULT_RPC_TIMEOUT_SECONDS)
            ),
            gossip_interval_seconds=float(
                os.environ.get(
                    "ALMACEN_GOSSIP_INTERVAL_SECONDS", DEFAULT_GOSSIP_INTERVAL_SECONDS
                )
            ),
            suspicion_timeout_seconds=float(
                os.environ.get(
                    "ALMACEN_SUSPICION_TIMEOUT_SECONDS",
                    DEFAULT_SUSPICION_TIMEOUT_SECONDS,
                )
            ),
            gossip_fanout=int(
                os.environ.get("ALMACEN_GOSSIP_FANOUT", DEFAULT_GOSSIP_FANOUT)
            ),
            blob_catchup_budget=int(
                os.environ.get(
                    "ALMACEN_BLOB_CATCHUP_BUDGET", DEFAULT_BLOB_CATCHUP_BUDGET
                )
            ),
            grace_ttl_seconds=float(
                os.environ.get("ALMACEN_GRACE_TTL_SECONDS", DEFAULT_GRACE_TTL_SECONDS)
            ),
            gc_budget=int(os.environ.get("ALMACEN_GC_BUDGET", DEFAULT_GC_BUDGET)),
            transport=os.environ.get("ALMACEN_TRANSPORT", "grpc"),
            http_port=int(os.environ.get("ALMACEN_HTTP_PORT", DEFAULT_HTTP_PORT)),
        )
