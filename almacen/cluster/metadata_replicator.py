# almacen/cluster/metadata_replicator.py
"""Pushes metadata records to every peer.

Metadata is replicated in full to every node; see docs/architecture.md §4.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import structlog

from almacen.cluster.channels import ChannelPool
from almacen.cluster.membership import Membership, NodeState
from almacen.config import Settings
from almacen.domain.file_record import FileRecord
from almacen.observability import describe_error
from almacen.rpc.record_codec import record_to_message
from almacen.transport.base import PeerError, PeerTransport
from almacen.transport.grpc_transport import GrpcTransport


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class MetadataReplicator:
    """Best-effort push of a record to all peers.

    Deliberately best-effort: unlike content (where W acks are a durability
    guarantee, docs/architecture.md §13), metadata replication failing must not turn a
    successful local write into a client-visible error. A peer that misses a push
    diverges, and nothing here repairs it — that is exactly the gap push-pull
    anti-entropy (`gossip.py`) closes.

    Peers the failure detector has declared dead are skipped. The push is
    awaited, so a write would otherwise wait out a full RPC timeout on every
    unreachable peer, on every write, for as long as the partition lasts.
    Suspects are still pushed to: suspicion is not death. A peer that is back
    but still believed dead misses the push until gossip revives it, and
    anti-entropy delivers the record in the meantime.
    """

    def __init__(
        self,
        settings: Settings,
        channels: ChannelPool | None = None,
        membership: Membership | None = None,
        *,
        transport: PeerTransport | None = None,
    ) -> None:
        self._settings = settings
        # `channels` is shorthand for a gRPC transport over that pool; the app
        # passes `transport` explicitly so it can choose gRPC or Ray.
        self._transport = transport if transport is not None else GrpcTransport(channels)
        self._membership = membership
        self._log = structlog.get_logger(__name__, node_id=settings.node_id)

    def replicate(self, record: FileRecord) -> None:
        peers = [
            peer for peer in self._settings.remote_peers if not self._is_dead(peer.node_id)
        ]
        if not peers:
            return

        message = record_to_message(record)
        with ThreadPoolExecutor(max_workers=len(peers)) as pool:
            # list() forces every push to complete; exceptions are handled inside
            # _push, so nothing escapes to the caller.
            list(pool.map(lambda peer: self._push(peer, message), peers))

    def _is_dead(self, node_id: str) -> bool:
        return (
            self._membership is not None
            and self._membership.state_of(node_id, _utcnow()) is NodeState.DEAD
        )

    def _push(self, peer, message) -> None:
        try:
            self._transport.replicate_record(
                peer, message, timeout=self._settings.rpc_timeout_seconds
            )
        except PeerError as error:
            self._log.warning(
                "record_replication_failed",
                peer=peer.node_id,
                file_id=message.file_id,
                error=describe_error(error),
            )

    def close(self) -> None:
        """Close the transport.

        Only safe when this replicator owns it. When a transport is shared with
        other clients — as it is in `create_app` — the owner closes it instead,
        or this would disconnect the others too.
        """
        self._transport.close()
