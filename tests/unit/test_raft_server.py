import threading

from distributed_key_value_store.raft.node import LEADER
from distributed_key_value_store.server.server import RaftServer


class FakeLog:
    @staticmethod
    def term_at(_index):
        return 7


class FakeNode:
    role = LEADER
    leader_id = "n1"
    last_applied = 0
    log = FakeLog()

    def __init__(self):
        self.on_apply = None
        self.proposed = threading.Event()

    def propose(self, _command, _now):
        self.proposed.set()
        return 1, 7

    @staticmethod
    def drain():
        return []


def test_write_result_survives_cache_eviction_while_waiting_for_commit():
    node = FakeNode()
    server = RaftServer(node, transport=None)
    responses = []
    writer = threading.Thread(target=lambda: responses.append(server.write({}, timeout=2)))
    writer.start()
    assert node.proposed.wait(1)

    expected = {"ok": False, "error": "session_limit", "limit": 10}
    with server.cond:
        assert 1 in server.pending_results
        server._on_apply(1, {"term": 7}, expected)
        for index in range(2, server.RESULT_CACHE + 2):
            server._on_apply(index, {"term": 7}, {"ok": True})
        node.last_applied = server.RESULT_CACHE + 1
        server.cond.notify_all()

    writer.join(2)
    assert not writer.is_alive()
    assert responses == [("ok", expected)]
    assert len(server.results) == server.RESULT_CACHE


def test_write_rejects_not_leader_immediately():
    node = FakeNode()
    node.role = "follower"
    node.leader_id = "n2"
    server = RaftServer(node, transport=None)

    assert server.write({"op": "put", "key": "a", "value": 1}, timeout=1) == (
        "not_leader",
        "n2",
    )
