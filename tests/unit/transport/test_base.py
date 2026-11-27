from almacen.observability import describe_error
from almacen.transport.base import PeerError, PeerRejected, PeerUnreachable


def test_both_failure_kinds_are_peer_errors():
    assert issubclass(PeerUnreachable, PeerError)
    assert issubclass(PeerRejected, PeerError)


def test_a_peer_error_logs_as_its_reason():
    # Log assertions elsewhere filter on values such as "UNAVAILABLE"; the
    # transports put that reason in the message, and describe_error reads it.
    assert describe_error(PeerUnreachable("UNAVAILABLE")) == "UNAVAILABLE"
