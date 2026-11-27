# almacen/cluster/gossip.py
"""One push-pull gossip round, and the loop that drives it.

See docs/architecture.md §11.
"""
from __future__ import annotations

import random
import threading
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import structlog

from almacen.cluster.channels import ChannelPool
from almacen.cluster.conflicts import log_if_concurrent
from almacen.cluster.gc import collect, is_expired_tombstone
from almacen.cluster.membership import Membership
from almacen.cluster.placement import replica_set
from almacen.cluster.reconciliation import build_digest
from almacen.cluster.replication_client import ReplicationClient
from almacen.config import Peer, Settings
from almacen.observability import describe_error
from almacen.rpc import cluster_pb2 as pb
from almacen.rpc.gossip_codec import (
    decode_membership,
    encode_digest,
    encode_membership,
)
from almacen.rpc.record_codec import message_to_record, record_to_message
from almacen.storage.blob_store import BlobStore
from almacen.storage.gc_state import BlobGCState
from almacen.storage.metadata_store import MetadataStore
from almacen.transport.base import PeerError, PeerTransport
from almacen.transport.grpc_transport import GrpcTransport

logger = structlog.get_logger(__name__)

# A dead peer is probed with a cheap Ping on the gossip thread, so its timeout
# bounds how long one tick can stall on a peer that is really gone.
PROBE_TIMEOUT_SECONDS = 1.0


def _resolve(
    transport: PeerTransport | None, channels: ChannelPool | None
) -> PeerTransport:
    """The transport to use: the one given, or a gRPC one over `channels`."""
    if transport is not None:
        return transport
    if channels is not None:
        return GrpcTransport(channels)
    raise TypeError("pass either transport or channels")


def gossip_once(
    peer: Peer,
    *,
    settings: Settings,
    store: MetadataStore,
    membership: Membership,
    channels: ChannelPool | None = None,
    transport: PeerTransport | None = None,
    now: datetime,
) -> bool:
    """Run one push-pull exchange with `peer`. Returns whether it succeeded.

    Failure is reported, never raised. An unreachable peer is the normal case
    gossip exists to handle, and the caller is a background thread: an
    exception escaping here would stop that node gossiping for good, silently.
    """
    transport = _resolve(transport, channels)
    log = logger.bind(node_id=settings.node_id, peer=peer.node_id)
    local_records = store.list_all()
    request = pb.GossipDigest(
        from_node_id=settings.node_id,
        entries=encode_digest(build_digest(local_records)),
        membership=encode_membership(membership.snapshot(now)),
    )

    try:
        delta = transport.gossip(peer, request, timeout=settings.rpc_timeout_seconds)
    except PeerError as error:
        log.info("gossip_round_failed", stage="exchange", error=describe_error(error))
        membership.record_unreachable(peer.node_id, now)
        return False

    membership.record_reachable(peer.node_id, now)

    # Everything below can fail too, and all of it runs on the gossip thread.
    # A decode error, or a peer that dies between answering the digest and
    # receiving the pushes — the exact scenario gossip exists for — would
    # otherwise propagate out of the thread target.
    try:
        membership.merge(decode_membership(delta.membership), now)

        # Pull: merge what the peer is ahead on — except a tombstone this node
        # has already purged, or would purge on its next round anyway.
        grace = timedelta(seconds=settings.grace_ttl_seconds)
        for message in delta.records:
            incoming = message_to_record(message)
            log_if_concurrent(
                log, store.get(incoming.file_id), incoming, sender=peer.node_id
            )
            store.merge_remote(
                incoming,
                refuse_unknown=lambda r: is_expired_tombstone(r, now, grace),
            )

        # Push: send back what the peer said it is behind on. ReplicateRecord
        # already merges on the far side, so no new transfer path is needed.
        wanted = {uuid.UUID(raw) for raw in delta.wanted_file_ids}
        pushed = 0
        for record in local_records:
            if record.file_id in wanted:
                transport.replicate_record(
                    peer,
                    record_to_message(record),
                    timeout=settings.rpc_timeout_seconds,
                )
                pushed += 1
    except (PeerError, ValueError) as error:
        log.warning(
            "gossip_round_failed", stage="reconcile", error=describe_error(error)
        )
        return False

    log.info("gossip_round_completed", pulled=len(delta.records), pushed=pushed)
    return True


def catch_up_blobs(
    *,
    settings: Settings,
    store: MetadataStore,
    blob_store: BlobStore,
    replication_client: ReplicationClient,
    budget: int,
    should_stop: Callable[[], bool] = lambda: False,
) -> int:
    """Fetch up to `budget` blobs this node should hold but does not.

    Driven by placement, not by "fetch whatever I am missing": a node pulls only
    the content rendezvous hashing makes it a replica for. Fetching everything
    would make every node store the whole corpus and quietly undo the sharding.

    Bounded on purpose. This runs on the gossip thread and each fetch is a
    blocking transfer, so a node healing from a long partition could otherwise
    spend minutes inside a single tick — which is what would actually defeat
    the loop's shutdown join. Whatever is left over is picked up next tick:
    anti-entropy is a loop, not a one-shot.
    """
    fetched = 0
    for record in store.list_live():
        if fetched >= budget or should_stop():
            break
        replicas = replica_set(
            record.content_hash, settings.node_ids, settings.replication_factor
        )
        if settings.node_id not in replicas:
            continue
        if blob_store.exists(record.content_hash):
            continue
        content = replication_client.get_blob(record.content_hash)
        if content is not None:
            blob_store.put(content)
            fetched += 1
            logger.info(
                "blob_caught_up",
                node_id=settings.node_id,
                content_hash=record.content_hash[:12],
            )
    return fetched


class GossipLoop:
    """Runs gossip rounds on a timer until stopped.

    Deliberately thin: it owns the clock and the peer choice and nothing else.
    All the protocol lives in `membership.py` and `reconciliation.py`, which take
    time and peers as parameters — which is why none of the gossip tests need
    to sleep.
    """

    def __init__(
        self,
        *,
        settings: Settings,
        store: MetadataStore,
        blob_store: BlobStore,
        gc_state: BlobGCState,
        membership: Membership,
        channels: ChannelPool | None = None,
        transport: PeerTransport | None = None,
        replication_client: ReplicationClient,
        choose_peers: Callable[[datetime], list[Peer]] | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._settings = settings
        self._store = store
        self._blob_store = blob_store
        self._gc_state = gc_state
        self._membership = membership
        self._transport = _resolve(transport, channels)
        self._replication_client = replication_client
        # Injected in tests. Random selection needs up to 23 rounds to converge
        # five nodes, so a test using it would be flaky at any round count fast
        # enough to be worth running.
        self._choose_peers = choose_peers or self._random_live_peers
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _random_live_peers(self, now: datetime) -> list[Peer]:
        live = set(self._membership.live_peers(now))
        candidates = [p for p in self._settings.remote_peers if p.node_id in live]
        if not candidates:
            return []
        return random.sample(candidates, min(self._settings.gossip_fanout, len(candidates)))

    def _probe_a_dead_peer(self, now: datetime) -> None:
        """Ping one peer believed dead; revive it if it answers.

        Gossip only goes to live peers, and a dead peer is revived only by
        hearing from it. After a partition longer than the suspicion timeout
        both sides hold each other dead, so without a probe reaching across
        neither would ever learn the network is back. One peer per tick, with a
        short timeout, so a peer that really is gone costs little.
        """
        live = set(self._membership.live_peers(now))
        dead = [p for p in self._settings.remote_peers if p.node_id not in live]
        if not dead:
            return
        peer = random.choice(dead)
        try:
            self._transport.ping(
                peer,
                self._settings.node_id,
                timeout=min(self._settings.rpc_timeout_seconds, PROBE_TIMEOUT_SECONDS),
            )
        except PeerError:
            return
        self._membership.record_reachable(peer.node_id, now)

    def run_once(self) -> None:
        """One tick: gossip with the chosen peers, catch up on blobs, collect.

        Catch-up runs before collection on purpose: the other order would let
        a node delete a blob in the same tick it was about to fetch a record
        that references it.
        """
        now = self._now()
        self._probe_a_dead_peer(now)
        for peer in self._choose_peers(now):
            if self._stop.is_set():
                # Re-checked between peers so a shutdown during a fanout does
                # not have to wait out every peer's timeout.
                return
            try:
                gossip_once(
                    peer,
                    settings=self._settings,
                    store=self._store,
                    membership=self._membership,
                    transport=self._transport,
                    now=now,
                )
            except Exception:  # noqa: BLE001 - nothing may escape the thread
                # gossip_once already handles the expected failures; this is the
                # backstop for the unexpected. One bad peer must not end the
                # loop, and an escaped exception would do exactly that.
                logger.exception(
                    "gossip_round_crashed",
                    node_id=self._settings.node_id,
                    peer=peer.node_id,
                )

        if self._stop.is_set():
            return
        try:
            catch_up_blobs(
                settings=self._settings,
                store=self._store,
                blob_store=self._blob_store,
                replication_client=self._replication_client,
                budget=self._settings.blob_catchup_budget,
                should_stop=self._stop.is_set,
            )
        except Exception:  # noqa: BLE001
            logger.exception("blob_catchup_crashed", node_id=self._settings.node_id)

        if self._stop.is_set():
            return
        try:
            result = collect(
                store=self._store,
                blob_store=self._blob_store,
                gc_state=self._gc_state,
                now=now,
                grace=timedelta(seconds=self._settings.grace_ttl_seconds),
                budget=self._settings.gc_budget,
                should_stop=self._stop.is_set,
            )
        except Exception:  # noqa: BLE001
            logger.exception("gc_round_crashed", node_id=self._settings.node_id)
            return
        # Idle rounds are the norm and stay silent; only real removals log.
        if result and (result.purged or result.blobs_deleted):
            logger.info(
                "gc_round_completed",
                node_id=self._settings.node_id,
                purged=result.purged,
                blobs_deleted=result.blobs_deleted,
            )

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("gossip loop already started")
        self._thread = threading.Thread(
            target=self._run, name="gossip", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        # Waits before the first tick rather than after. Ticking at startup
        # would make every app construction do a round of network I/O before
        # anything asked it to.
        while not self._stop.wait(self._settings.gossip_interval_seconds):
            self.run_once()

    def stop(self, timeout: float = 5.0) -> None:
        """Signal the thread and wait for it, raising if it does not finish.

        Returning silently on a failed join is how a leaked thread becomes a
        failure attributed to whatever test runs next.
        """
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is None:
            return
        thread.join(timeout=timeout)
        if thread.is_alive():
            raise RuntimeError(f"gossip loop did not stop within {timeout}s")
