# Distributed Key-Value Store

A small Raft-based key-value store for learning and demos. Run a cluster, write and read values
through the CLI, Python client, or HTTP API, and try node failures to see recovery in action.
This is not a production-hardened database.

## Get started

Requires Python 3.9+. From the project directory:

```bash
pip install -e ".[dev]"
scripts/start_cluster.sh 3
distributed-key-value-store put name Mbappe
distributed-key-value-store get name
distributed-key-value-store delete name
distributed-key-value-store status
```

Wait for `status` to show a leader before sending requests. Use `status --watch` to monitor
elections and node availability. Stop the cluster with `scripts/stop_cluster.sh`; node data is kept
so it can recover when restarted.

The CLI also supports `leader`. `put` stores its value as text; use the Python client or HTTP JSON
envelope below when you need numbers, booleans, or objects. To try five nodes, run
`scripts/start_cluster.sh 5`; the CLI uses that config automatically. For a different config, pass
`--config <path>` before the command, for example:

```bash
distributed-key-value-store --config config/local-5.json status
```

Use `--timeout <seconds>` before the command to wait longer for the cluster, such as during an
election. A missing key prints `(not found)` and exits with status 1.

## Use the Python client

The client discovers the current leader and retries through node changes:

```python
from distributed_key_value_store.client import Client

client = Client.from_config("config/local-3.json")
client.put("profile", {"name": "Mbappe", "goals": 3})

profile = client.get("profile")
print(profile)  # {"name": "Mbappe", "goals": 3}
deleted = client.delete("profile")  # True if it existed
```

`get()` returns `None` for a missing key or a stored JSON `null`; use the HTTP response's `found`
field if you need to tell those apart. The client follows leader changes; if it cannot reach a
working cluster before its timeout, it raises `ClusterUnavailable`.

## Use the HTTP API

Use the current leader's port for direct HTTP requests; check `/status` to find it. The Python
client handles leader discovery for you. `/status` reports the node's role and known leader. A
request sent to a follower returns HTTP 421 with the leader ID. Examples below assume node 1 is
the leader:

```bash
curl -i localhost:5001/status
curl -i -X PUT localhost:5001/kv/profile \
  -H 'Content-Type: application/json' \
  --data '{"value":{"name":"Mbappe","goals":3}}'
curl -i localhost:5001/kv/profile
curl -i -X DELETE localhost:5001/kv/profile
```

GET returns JSON with `found` and `value` fields. Add `?stale=1` to read that node's local copy,
which may be out of date. Request bodies are limited to 1 MiB, Raft peer messages to 64 MiB, and
keys to 1,024 characters.

## Configure and operate

Cluster settings and node addresses are in `config/local-3.json` and `config/local-5.json`. Every
node in a cluster must use the same config. Generate a local config with
`python scripts/gen_config.py --nodes 5 --mode local`. Config is validated when a node starts.

A majority of nodes must be available to accept writes and serve consistent reads: three nodes
tolerate one failure; five tolerate two. Data is persisted under `data/`. Snapshots are made every
1,000 applied operations by default; up to 10,000 client sessions are retained for safe retries.
These limits can be changed with `snapshot_threshold` and `max_client_sessions`.

To experiment with failures, `scripts/kill_node.sh node2 pause` freezes a node;
`scripts/kill_node.sh node2 resume` restores it. Membership is fixed after startup; adding or
removing nodes is not supported. Persisted state is checked on restart; invalid files stop startup,
while an incomplete final log record is discarded.

There is no authentication or encrypted transport. Use only on a trusted network.

## If something goes wrong

- **No leader / `NO QUORUM`:** check that a majority of configured nodes are running, then retry
  after election. `status --watch` shows when a leader appears.
- **A node does not start:** inspect `data/logs/node1.log` (use that node's ID) for config or
  persisted-data errors.
- **Cluster already running:** stop it with `scripts/stop_cluster.sh` before starting another
  local cluster.
- **Need a clean demo cluster:** stop the nodes, then run `scripts/stop_cluster.sh --clean` to
  remove local node data as well as stop them. This permanently deletes the saved cluster state.

## Docker and tests

```bash
docker compose up --build
CLUSTER=5 docker compose --profile five up --build
make test-fast
make test
make chaos
```

Docker data is stored under `data/docker/`. `make test` includes real local node processes;
`make chaos` runs a longer fault-injection test.
