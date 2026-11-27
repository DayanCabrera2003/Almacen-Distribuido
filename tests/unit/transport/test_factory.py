from almacen.cluster.channels import ChannelPool
from almacen.config import Settings
from almacen.transport.factory import build_transport
from almacen.transport.grpc_transport import GrpcTransport


def test_grpc_is_built_over_the_given_pool(tmp_path):
    pool = ChannelPool()
    transport = build_transport(Settings(data_dir=tmp_path, db_path=tmp_path / "m.db"), pool)
    assert isinstance(transport, GrpcTransport)
    assert transport.channels is pool
    pool.close()
