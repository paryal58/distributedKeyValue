import json

import pytest

from distributed_key_value_store.config import (
    load_cluster_config,
    validate_cluster_config,
)
from distributed_key_value_store.server.main import main


def valid_config():
    return {
        "nodes": {
            "n1": {"host": "127.0.0.1", "port": 5001},
            "n2": {"host": "127.0.0.1", "port": 5002},
            "n3": {"host": "127.0.0.1", "port": 5003},
        }
    }


def test_config_defaults_are_applied_without_mutating_input():
    config = valid_config()

    validated = validate_cluster_config(config)

    assert validated["heartbeat_interval"] == 0.1
    assert validated["request_timeout"] == 3.0
    assert validated["snapshot_threshold"] == 1000
    assert validated["max_client_sessions"] == 10000
    assert "heartbeat_interval" not in config


@pytest.mark.parametrize(
    ("change", "error"),
    [
        (lambda c: c.update(nodes=[]), "nodes must be a non-empty object"),
        (lambda c: c.update(nodes={}), "nodes must be a non-empty object"),
        (lambda c: c.update(extra=True), "unknown cluster configuration field"),
        (lambda c: c.update(election_timeout_min=True), "finite positive number"),
        (lambda c: c.update(election_timeout_max=float("inf")), "finite positive number"),
        (lambda c: c.update(election_timeout_min=0.6), "must be less than election_timeout_max"),
        (lambda c: c.update(heartbeat_interval=0.3), "heartbeat_interval must be less"),
        (lambda c: c.update(request_timeout=0), "request_timeout must be a finite positive number"),
        (lambda c: c.update(snapshot_threshold=True), "snapshot_threshold must be a positive integer"),
        (lambda c: c.update(max_client_sessions=0), "max_client_sessions must be a positive integer"),
        (lambda c: c["nodes"]["n1"].update(port=True), "port must be an integer"),
        (lambda c: c["nodes"]["n1"].update(port=65536), "port must be an integer"),
        (lambda c: c["nodes"]["n2"].update(port=5001), "duplicate node endpoint"),
        (lambda c: c["nodes"]["n1"].update(host=" "), "host must be a non-empty"),
        (lambda c: c["nodes"]["n1"].update(unexpected=True), "unknown field"),
    ],
)
def test_rejects_invalid_cluster_config(change, error):
    config = valid_config()
    change(config)

    with pytest.raises(ValueError, match=error):
        validate_cluster_config(config)


def test_load_cluster_config_reads_and_validates_file(tmp_path):
    path = tmp_path / "cluster.json"
    path.write_text(json.dumps(valid_config()))

    assert load_cluster_config(str(path))["nodes"]["n1"]["port"] == 5001


def test_load_cluster_config_rejects_non_strict_json(tmp_path):
    path = tmp_path / "cluster.json"
    path.write_text('{"nodes":{},"request_timeout":NaN}')

    with pytest.raises(ValueError, match="invalid JSON constant"):
        load_cluster_config(str(path))


def test_node_startup_rejects_invalid_config_before_creating_storage(tmp_path, capsys):
    path = tmp_path / "cluster.json"
    path.write_text(json.dumps({"nodes": {}}))
    data_dir = tmp_path / "node-data"

    with pytest.raises(SystemExit) as exc:
        main(["--id", "n1", "--config", str(path), "--data-dir", str(data_dir)])

    assert exc.value.code == 2
    assert "invalid cluster config" in capsys.readouterr().err
    assert not data_dir.exists()
