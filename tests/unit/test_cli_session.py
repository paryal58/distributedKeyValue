import hashlib
import json

import pytest

from distributed_key_value_store.client.cli import _cli_session


def session_path(tmp_path, config_path):
    identity = hashlib.sha256(str(config_path.resolve()).encode()).hexdigest()[:24]
    return tmp_path / ".distributed-key-value-store" / f"{identity}.json"


def test_missing_cli_session_starts_cleanly(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    config_path = tmp_path / "cluster.json"
    config_path.write_text("{}")

    client_id, seq, save_sequence = _cli_session(str(config_path))

    assert client_id.startswith("cli-")
    assert seq == 0
    save_sequence(3)
    saved = json.loads(session_path(tmp_path, config_path).read_text())
    assert saved == {"client_id": client_id, "seq": 3}


@pytest.mark.parametrize(
    "contents",
    [
        "{",
        "[]",
        '{"client_id":"client-1"}',
        '{"client_id":"","seq":1}',
        '{"client_id":"client-1","seq":true}',
        '{"client_id":"client-1","seq":-1}',
        '{"client_id":"client-1","seq":1,"seq":2}',
    ],
)
def test_corrupt_cli_session_recovers_with_fresh_identity(
        tmp_path, monkeypatch, contents):
    monkeypatch.setenv("HOME", str(tmp_path))
    config_path = tmp_path / "cluster.json"
    config_path.write_text("{}")
    path = session_path(tmp_path, config_path)
    path.parent.mkdir(parents=True)
    path.write_text(contents)

    client_id, seq, save_sequence = _cli_session(str(config_path))

    assert client_id.startswith("cli-")
    assert seq == 0
    save_sequence(1)
    assert json.loads(path.read_text())["client_id"] == client_id
    assert json.loads(path.read_text())["seq"] == 1


def test_valid_cli_session_is_restored(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    config_path = tmp_path / "cluster.json"
    config_path.write_text("{}")
    path = session_path(tmp_path, config_path)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"client_id": "existing-client", "seq": 7}))

    client_id, seq, save_sequence = _cli_session(str(config_path))

    assert client_id == "existing-client"
    assert seq == 7
    save_sequence(8)
    assert json.loads(path.read_text()) == {
        "client_id": "existing-client",
        "seq": 8,
    }


@pytest.mark.parametrize("next_seq", [-1, True, 1.5, "2", None])
def test_save_sequence_rejects_invalid_sequence(tmp_path, monkeypatch, next_seq):
    monkeypatch.setenv("HOME", str(tmp_path))
    config_path = tmp_path / "cluster.json"
    config_path.write_text("{}")
    _, _, save_sequence = _cli_session(str(config_path))

    with pytest.raises(ValueError, match="non-negative integer"):
        save_sequence(next_seq)
