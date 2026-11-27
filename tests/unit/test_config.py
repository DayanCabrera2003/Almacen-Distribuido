from pathlib import Path

import pytest

from almacen.config import Peer, Settings


def test_defaults_describe_a_single_node_cluster():
    settings = Settings(data_dir=Path("/tmp/blobs"), db_path=Path("/tmp/m.db"))
    assert settings.node_id == "node1"
    assert settings.node_ids == ["node1"]
    assert settings.replication_factor == 3
    assert settings.write_quorum == 2


def test_from_env_parses_the_peer_list(monkeypatch):
    monkeypatch.setenv("ALMACEN_NODE_ID", "node2")
    monkeypatch.setenv("ALMACEN_GRPC_PORT", "50052")
    monkeypatch.setenv(
        "ALMACEN_PEERS", "node1@node1:50051,node2@node2:50051,node3@node3:50051"
    )
    monkeypatch.setenv("ALMACEN_REPLICATION_FACTOR", "3")
    monkeypatch.setenv("ALMACEN_WRITE_QUORUM", "2")

    settings = Settings.from_env()

    assert settings.node_id == "node2"
    assert settings.grpc_port == 50052
    assert settings.node_ids == ["node1", "node2", "node3"]
    assert settings.peer_address("node3") == "node3:50051"


def test_from_env_tolerates_whitespace_in_the_peer_list(monkeypatch):
    monkeypatch.setenv("ALMACEN_PEERS", " node1@node1:50051 , node2@node2:50051 ")
    settings = Settings.from_env()
    assert settings.node_ids == ["node1", "node2"]


def test_remote_peers_excludes_self():
    peers = (Peer("node1", "node1:50051"), Peer("node2", "node2:50051"))
    settings = Settings(
        data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db"), node_id="node1", peers=peers
    )
    assert [p.node_id for p in settings.remote_peers] == ["node2"]


def test_rejects_write_quorum_larger_than_replication_factor():
    with pytest.raises(ValueError, match="write_quorum"):
        Settings(
            data_dir=Path("/tmp/b"),
            db_path=Path("/tmp/m.db"),
            replication_factor=2,
            write_quorum=3,
        )


def test_rejects_node_id_missing_from_the_peer_list():
    with pytest.raises(ValueError, match="node_id"):
        Settings(
            data_dir=Path("/tmp/b"),
            db_path=Path("/tmp/m.db"),
            node_id="ghost",
            peers=(Peer("node1", "node1:50051"),),
        )


def test_rejects_a_malformed_peer_entry(monkeypatch):
    monkeypatch.setenv("ALMACEN_PEERS", "node1-no-at-sign")
    with pytest.raises(ValueError, match="peer"):
        Settings.from_env()


def test_rpc_timeout_defaults_and_is_configurable(monkeypatch):
    assert Settings(
        data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db")
    ).rpc_timeout_seconds == 5.0

    monkeypatch.setenv("ALMACEN_RPC_TIMEOUT_SECONDS", "1.5")
    assert Settings.from_env().rpc_timeout_seconds == 1.5


def test_rejects_a_non_positive_rpc_timeout():
    with pytest.raises(ValueError, match="rpc_timeout_seconds"):
        Settings(
            data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db"), rpc_timeout_seconds=0
        )


def test_gossip_settings_have_defaults_and_read_the_environment(monkeypatch):
    defaults = Settings(data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db"))
    assert defaults.gossip_interval_seconds == 5.0
    assert defaults.suspicion_timeout_seconds == 15.0
    assert defaults.gossip_fanout == 2
    assert defaults.blob_catchup_budget == 8
    assert defaults.gossip_enabled is True

    monkeypatch.setenv("ALMACEN_GOSSIP_INTERVAL_SECONDS", "2")
    monkeypatch.setenv("ALMACEN_SUSPICION_TIMEOUT_SECONDS", "6")
    monkeypatch.setenv("ALMACEN_GOSSIP_FANOUT", "3")
    monkeypatch.setenv("ALMACEN_BLOB_CATCHUP_BUDGET", "4")
    from_env = Settings.from_env()
    assert from_env.gossip_interval_seconds == 2.0
    assert from_env.suspicion_timeout_seconds == 6.0
    assert from_env.gossip_fanout == 3
    assert from_env.blob_catchup_budget == 4


def test_a_non_positive_gossip_interval_disables_the_loop():
    # Not a convenience: every multi-node fixture relies on it to avoid starting
    # real gossip threads inside the test suite.
    settings = Settings(
        data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db"), gossip_interval_seconds=0
    )
    assert settings.gossip_enabled is False


def test_rejects_non_positive_gossip_parameters():
    for field, value in (
        ("suspicion_timeout_seconds", 0),
        ("gossip_fanout", 0),
        ("blob_catchup_budget", 0),
    ):
        with pytest.raises(ValueError, match=field):
            Settings(
                data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db"), **{field: value}
            )


def test_gc_settings_have_defaults_and_read_the_environment(monkeypatch):
    defaults = Settings(data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db"))
    # Asserted as a literal on purpose. The grace TTL is the margin that stops a
    # partitioned node resurrecting a deleted file; a default quietly shortened
    # to suit a demo would ship that bug to every real deployment.
    assert defaults.grace_ttl_seconds == 24 * 60 * 60
    assert defaults.gc_budget == 32

    monkeypatch.setenv("ALMACEN_GRACE_TTL_SECONDS", "20")
    monkeypatch.setenv("ALMACEN_GC_BUDGET", "5")
    from_env = Settings.from_env()
    assert from_env.grace_ttl_seconds == 20.0
    assert from_env.gc_budget == 5


def test_rejects_non_positive_gc_parameters():
    for field, value in (("grace_ttl_seconds", 0), ("gc_budget", 0)):
        with pytest.raises(ValueError, match=field):
            Settings(
                data_dir=Path("/tmp/b"), db_path=Path("/tmp/m.db"), **{field: value}
            )


def test_transport_defaults_to_grpc_and_http_port_to_8000(tmp_path):
    settings = Settings(data_dir=tmp_path, db_path=tmp_path / "m.db")
    assert settings.transport == "grpc"
    assert settings.http_port == 8000


def test_an_unknown_transport_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="transport"):
        Settings(data_dir=tmp_path, db_path=tmp_path / "m.db", transport="carrier-pigeon")


@pytest.mark.parametrize("port", [0, -1, 65536])
def test_an_out_of_range_http_port_is_rejected(tmp_path, port):
    with pytest.raises(ValueError, match="http_port"):
        Settings(data_dir=tmp_path, db_path=tmp_path / "m.db", http_port=port)


def test_transport_and_http_port_come_from_the_environment(monkeypatch):
    monkeypatch.setenv("ALMACEN_TRANSPORT", "ray")
    monkeypatch.setenv("ALMACEN_HTTP_PORT", "8123")
    settings = Settings.from_env()
    assert settings.transport == "ray"
    assert settings.http_port == 8123


def test_peer_finds_a_node_by_id(tmp_path):
    peers = (Peer("node1", "node1:50051"), Peer("node2", "node2:50051"))
    settings = Settings(data_dir=tmp_path, db_path=tmp_path / "m.db", node_id="node1", peers=peers)
    assert settings.peer("node2") == peers[1]
    assert settings.peer("node9") is None
