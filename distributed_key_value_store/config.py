"""Loading and validation for cluster configuration files."""
from __future__ import annotations

import math
from typing import Any

from .json_utils import load

DEFAULTS = {
    "election_timeout_min": 0.3,
    "election_timeout_max": 0.6,
    "heartbeat_interval": 0.1,
    "request_timeout": 3.0,
    "snapshot_threshold": 1000,
    "max_client_sessions": 10000,
}
_CONFIG_KEYS = {"nodes", *DEFAULTS}
_NODE_KEYS = {"host", "port"}


def _positive_number(config: dict, key: str) -> None:
    value = config[key]
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value <= 0):
        raise ValueError(f"{key} must be a finite positive number")


def _positive_integer(config: dict, key: str) -> None:
    value = config[key]
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"{key} must be a positive integer")


def validate_cluster_config(config: Any) -> dict:
    """Validate and apply defaults to a cluster config, returning a detached dict."""
    if not isinstance(config, dict):
        raise ValueError("cluster configuration must be a JSON object")
    unknown = config.keys() - _CONFIG_KEYS
    if unknown:
        raise ValueError(f"unknown cluster configuration field(s): {', '.join(sorted(unknown))}")

    validated = {**DEFAULTS, **config}
    nodes = validated.get("nodes")
    if not isinstance(nodes, dict) or not nodes:
        raise ValueError("nodes must be a non-empty object")

    endpoints = set()
    for node_id, node in nodes.items():
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("node IDs must be non-empty strings")
        if not isinstance(node, dict):
            raise ValueError(f"nodes.{node_id} must be an object")
        unknown_node_fields = node.keys() - _NODE_KEYS
        if unknown_node_fields:
            fields = ", ".join(sorted(unknown_node_fields))
            raise ValueError(f"unknown field(s) in nodes.{node_id}: {fields}")
        host, port = node.get("host"), node.get("port")
        if not isinstance(host, str) or not host or host != host.strip() or any(c.isspace() for c in host):
            raise ValueError(f"nodes.{node_id}.host must be a non-empty hostname or IP address")
        if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
            raise ValueError(f"nodes.{node_id}.port must be an integer from 1 to 65535")
        endpoint = (host.casefold(), port)
        if endpoint in endpoints:
            raise ValueError(f"duplicate node endpoint {host}:{port}")
        endpoints.add(endpoint)

    for key in ("election_timeout_min", "election_timeout_max",
                "heartbeat_interval", "request_timeout"):
        _positive_number(validated, key)
    if validated["election_timeout_min"] >= validated["election_timeout_max"]:
        raise ValueError("election_timeout_min must be less than election_timeout_max")
    if validated["heartbeat_interval"] >= validated["election_timeout_min"]:
        raise ValueError("heartbeat_interval must be less than election_timeout_min")

    for key in ("snapshot_threshold", "max_client_sessions"):
        _positive_integer(validated, key)

    validated["nodes"] = {node_id: dict(node) for node_id, node in nodes.items()}
    return validated


def load_cluster_config(path: str) -> dict:
    """Load a strict-JSON cluster config and validate its supported fields."""
    with open(path) as stream:
        return validate_cluster_config(load(stream))
