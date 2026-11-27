"""Chooses the node-to-node transport from the node's settings."""
from __future__ import annotations

from almacen.cluster.channels import ChannelPool
from almacen.config import Settings
from almacen.transport.base import PeerTransport
from almacen.transport.grpc_transport import GrpcTransport


def build_transport(settings: Settings, channels: ChannelPool) -> PeerTransport:
    if settings.transport == "ray":
        # Imported only when chosen: Ray is an optional dependency.
        from almacen.transport.ray_transport import RayTransport

        return RayTransport(settings.node_id)
    return GrpcTransport(channels)
