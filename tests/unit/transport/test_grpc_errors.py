import grpc

from almacen.transport.base import PeerRejected, PeerUnreachable
from almacen.transport.grpc_transport import translate


class FakeRpcError(grpc.RpcError):
    def __init__(self, status):
        self._status = status

    def code(self):
        return self._status


def test_a_refusal_by_the_handler_is_a_rejection():
    for status in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.NOT_FOUND):
        error = translate(FakeRpcError(status))
        assert isinstance(error, PeerRejected)
        assert str(error) == status.name


def test_a_transport_failure_is_unreachable():
    for status in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
        assert isinstance(translate(FakeRpcError(status)), PeerUnreachable)


def test_an_rpc_error_without_a_status_is_unreachable():
    error = translate(grpc.RpcError("peer went away"))
    assert isinstance(error, PeerUnreachable)
    assert str(error) == "peer went away"
