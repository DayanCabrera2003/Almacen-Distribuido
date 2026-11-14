# almacen/cluster/channels.py
"""Shared, reusable gRPC channels to peer nodes."""
from __future__ import annotations

import threading

import grpc

# How often an idle connection to a peer is probed with an HTTP/2 ping, and how
# long the ping may go unanswered before the connection is declared dead. Their
# sum bounds how long a silently dead connection stays in use; see ChannelPool.
DEFAULT_KEEPALIVE_TIME_MS = 5_000
DEFAULT_KEEPALIVE_TIMEOUT_MS = 5_000

# Longest wait between reconnection attempts to a peer that is down. gRPC's
# default grows the wait up to two minutes, so a peer back from a long outage
# could stay unreachable from here for that long after it returned (measured:
# 11 s after a 60 s outage, growing with the outage). Attempts are only made
# when a call needs the channel, and the failure detector already limits calls
# to dead peers to one probe per gossip tick, so a short cap costs little.
MAX_RECONNECT_BACKOFF_MS = 2_000


class ChannelPool:
    """Caches one long-lived gRPC channel per peer address.

    gRPC channels are designed to be created once and reused: each one manages
    its own connection state and reconnects on its own. Creating a channel per
    request would add a TCP/HTTP2 handshake to every replicated write.

    Reconnecting on its own only works if the channel notices its connection is
    gone. A peer that disappears without closing the connection — it came back
    at a new address, or the network dropped its packets — leaves the socket
    open on this side, and TCP keeps retransmitting into it for around fifteen
    minutes before giving up. Until then gRPC treats the transport as ready and
    sends every RPC into it, so the peer looks unreachable from here even while
    it is up and every other node can reach it. Keepalive pings close that gap:
    a connection that does not answer one within the timeout is torn down, and
    the next call opens a new one, resolving the peer's name afresh.

    Pings are sent even with no RPC in flight. Inter-node calls are short and
    bounded by the RPC timeout, so pinging only during a call would almost
    never fire; and peers accept that rate (see `SERVER_KEEPALIVE_OPTIONS`).
    """

    def __init__(
        self,
        keepalive_time_ms: int = DEFAULT_KEEPALIVE_TIME_MS,
        keepalive_timeout_ms: int = DEFAULT_KEEPALIVE_TIMEOUT_MS,
    ) -> None:
        self._options = [
            ("grpc.keepalive_time_ms", keepalive_time_ms),
            ("grpc.keepalive_timeout_ms", keepalive_timeout_ms),
            # A keepalive ping due while another ping is unanswered (gRPC also
            # pings to estimate bandwidth) waits for that one instead, under the
            # generic ping timeout, which defaults to a minute. Without this the
            # keepalive timeout would not bound detection.
            ("grpc.http2.ping_timeout_ms", keepalive_timeout_ms),
            ("grpc.keepalive_permit_without_calls", 1),
            # By default a client stops pinging after two pings with no data in
            # between, which would end keepalive on an idle connection.
            ("grpc.http2.max_pings_without_data", 0),
            ("grpc.max_reconnect_backoff_ms", MAX_RECONNECT_BACKOFF_MS),
        ]
        self._channels: dict[str, grpc.Channel] = {}
        # Guards the dict: FastAPI serves sync handlers from a thread pool, so
        # two requests can ask for the same peer's channel at the same time and
        # would otherwise each create one, leaking all but the last.
        self._lock = threading.Lock()

    def channel(self, address: str) -> grpc.Channel:
        with self._lock:
            channel = self._channels.get(address)
            if channel is None:
                channel = grpc.insecure_channel(address, options=self._options)
                self._channels[address] = channel
            return channel

    def close(self) -> None:
        with self._lock:
            for channel in self._channels.values():
                channel.close()
            self._channels.clear()


# Server-side counterpart of the client keepalive. By default a gRPC server
# treats pings on a connection with no active call as abuse and, after two of
# them, closes the connection with "too many pings" — which would turn every
# keepalive ping from a peer into a dropped connection. Peers are other nodes of
# the same cluster, so their pings are accepted at any rate.
SERVER_KEEPALIVE_OPTIONS = [
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.http2.max_ping_strikes", 0),
]
