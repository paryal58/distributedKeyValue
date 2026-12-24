"""Durable storage for the state Raft must persist: currentTerm, votedFor, and the log.

FileStorage layout (one directory per node):
    meta.json   - {"term": int, "voted_for": str|null}, replaced atomically
    snapshot.json - last included index/term and state machine, replaced atomically
    log.jsonl   - a base-index header followed by retained JSON log entries
"""
from __future__ import annotations

import copy
import os
from json import JSONDecodeError

from ..json_utils import StrictJSONError, dumps, load, loads


class MemoryStorage:
    """In-memory storage for tests. A 'restart' is a new node built on the same object."""

    def __init__(self):
        self.term = 0
        self.voted_for = None
        self.entries: list[dict] = []
        self.log_base_index = 0
        self.snapshot = None

    def load(self):
        return self.term, self.voted_for, copy.deepcopy(self.entries)

    def load_snapshot(self):
        return copy.deepcopy(self.snapshot)

    def save_meta(self, term, voted_for):
        self.term, self.voted_for = term, voted_for

    def append(self, entries):
        self.entries.extend(copy.deepcopy(entries))

    def rewrite(self, entries, base_index=None):
        if base_index is not None:
            self.log_base_index = base_index
        self.entries = copy.deepcopy(entries)

    def save_snapshot(self, snapshot, entries):
        self.snapshot = copy.deepcopy(snapshot)
        self.rewrite(entries, snapshot["last_included_index"])

    def close(self):
        pass


class FileStorage:
    MAX_KEY_LENGTH = 1024
    MAX_CLIENT_ID_LENGTH = 128

    def __init__(self, directory: str, fsync: bool = True):
        self.dir = directory
        self.fsync = fsync
        os.makedirs(directory, exist_ok=True)
        self.meta_path = os.path.join(directory, "meta.json")
        self.snapshot_path = os.path.join(directory, "snapshot.json")
        self.log_path = os.path.join(directory, "log.jsonl")
        self._log_fh = None

    # ---- loading -------------------------------------------------------
    def load(self):
        term, voted_for = 0, None
        if os.path.exists(self.meta_path):
            meta = self._load_json_file(self.meta_path, "metadata")
            self._validate_meta(meta)
            term, voted_for = meta["term"], meta["voted_for"]

        snapshot = None
        if os.path.exists(self.snapshot_path):
            snapshot = self._load_json_file(self.snapshot_path, "snapshot")
            self._validate_snapshot(snapshot)
        snapshot_index = snapshot["last_included_index"] if snapshot else 0
        snapshot_term = snapshot["last_included_term"] if snapshot else 0

        entries = []
        base_index = 0
        rewrite_log = False
        if os.path.exists(self.log_path):
            with open(self.log_path, "rb") as f:
                contents = f.read()
            lines = contents.split(b"\n")
            has_final_newline = contents.endswith(b"\n")
            first_record = True
            for i, line in enumerate(lines):
                if not line:
                    continue
                try:
                    value = loads(line)
                except (JSONDecodeError, UnicodeDecodeError) as exc:
                    if i == len(lines) - 1 and not has_final_newline:
                        rewrite_log = True
                        break
                    raise ValueError(f"invalid JSON in log record at line {i + 1}") from exc
                except StrictJSONError as exc:
                    raise ValueError(
                        f"invalid strict JSON in log record at line {i + 1}"
                    ) from exc
                if (first_record and isinstance(value, dict)
                        and "_base_index" in value):
                    self._validate_log_header(value, i + 1)
                    base_index = value["_base_index"]
                else:
                    self._validate_log_entry(value, i + 1)
                    entries.append(value)
                first_record = False
                if i == len(lines) - 1 and not has_final_newline:
                    rewrite_log = True
        should_rewrite = rewrite_log
        if base_index > snapshot_index:
            raise ValueError("log base index is newer than the durable snapshot")
        if base_index < snapshot_index:
            skip = snapshot_index - base_index
            if skip > len(entries):
                raise ValueError("durable snapshot is ahead of the persisted log")
            if entries[skip - 1]["term"] != snapshot_term:
                raise ValueError("snapshot term does not match the persisted log boundary")
            entries = entries[skip:]
            base_index = snapshot_index
            should_rewrite = True
        if snapshot_term > term:
            raise ValueError("snapshot term is newer than persisted current term")
        previous_term = snapshot_term
        for offset, entry in enumerate(entries, start=1):
            entry_term = entry["term"]
            if entry_term < previous_term:
                raise ValueError(
                    f"log terms decrease at index {base_index + offset}"
                )
            if entry_term > term:
                raise ValueError(
                    f"log entry at index {base_index + offset} has a term newer "
                    "than persisted current term"
                )
            previous_term = entry_term
        if should_rewrite:
            self.rewrite(entries, base_index)
        self.log_base_index = base_index
        self.snapshot = snapshot
        return term, voted_for, entries

    @staticmethod
    def _load_json_file(path: str, label: str):
        try:
            with open(path) as stream:
                return load(stream)
        except (OSError, ValueError) as exc:
            raise ValueError(f"invalid {label} file {path}: {exc}") from exc

    @staticmethod
    def _is_nonnegative_int(value) -> bool:
        return isinstance(value, int) and not isinstance(value, bool) and value >= 0

    @staticmethod
    def _validate_meta(meta) -> None:
        if not isinstance(meta, dict) or set(meta) != {"term", "voted_for"}:
            raise ValueError("invalid metadata: expected exactly term and voted_for")
        if not FileStorage._is_nonnegative_int(meta["term"]):
            raise ValueError("invalid metadata: term must be a non-negative integer")
        voted_for = meta["voted_for"]
        if voted_for is not None and (not isinstance(voted_for, str) or not voted_for):
            raise ValueError("invalid metadata: voted_for must be a non-empty string or null")
        if voted_for is not None and meta["term"] == 0:
            raise ValueError("invalid metadata: a vote cannot be recorded in term zero")

    @classmethod
    def _validate_snapshot(cls, snapshot) -> None:
        if (not isinstance(snapshot, dict)
                or set(snapshot) != {"last_included_index", "last_included_term", "state"}):
            raise ValueError(
                "invalid snapshot: expected last_included_index, "
                "last_included_term, and state"
            )
        index, term, state = (
            snapshot["last_included_index"],
            snapshot["last_included_term"],
            snapshot["state"],
        )
        if not cls._is_nonnegative_int(index) or index == 0:
            raise ValueError("invalid snapshot: last_included_index must be a positive integer")
        if not cls._is_nonnegative_int(term) or term == 0:
            raise ValueError("invalid snapshot: last_included_term must be a positive integer")
        if not isinstance(state, dict) or set(state) != {"data", "sessions"}:
            raise ValueError("invalid snapshot: state must contain exactly data and sessions")
        data, sessions = state["data"], state["sessions"]
        if not isinstance(data, dict) or not isinstance(sessions, dict):
            raise ValueError("invalid snapshot: data and sessions must be objects")
        if any(not cls._valid_key(key) for key in data):
            raise ValueError("invalid snapshot: data contains an invalid key")
        for client_id, record in sessions.items():
            if (not cls._valid_client_id(client_id)
                    or not isinstance(record, list) or len(record) != 2
                    or not isinstance(record[0], int) or isinstance(record[0], bool)
                    or record[0] <= 0
                    or not cls._valid_cached_result(record[1])):
                raise ValueError("invalid snapshot: malformed client session record")

    @staticmethod
    def _valid_key(key) -> bool:
        return isinstance(key, str) and 0 < len(key) <= FileStorage.MAX_KEY_LENGTH

    @staticmethod
    def _valid_client_id(client_id) -> bool:
        return (
            isinstance(client_id, str)
            and 0 < len(client_id) <= FileStorage.MAX_CLIENT_ID_LENGTH
        )

    @staticmethod
    def _valid_cached_result(result) -> bool:
        if not isinstance(result, dict) or result.get("ok") is not True:
            return False
        if set(result) == {"ok"}:
            return True
        return set(result) == {"ok", "existed"} and isinstance(result["existed"], bool)

    @classmethod
    def _validate_log_header(cls, header, line_number: int) -> None:
        if (not isinstance(header, dict) or set(header) != {"_base_index"}
                or not cls._is_nonnegative_int(header["_base_index"])):
            raise ValueError(f"invalid log header at line {line_number}")

    @classmethod
    def _validate_log_entry(cls, entry, line_number: int) -> None:
        if (not isinstance(entry, dict) or set(entry) != {"term", "command"}
                or not cls._is_nonnegative_int(entry.get("term"))
                or entry["term"] == 0
                or not isinstance(entry.get("command"), dict)):
            raise ValueError(f"invalid log entry at line {line_number}")
        command = entry["command"]
        op = command.get("op")
        if op == "noop":
            valid = set(command) == {"op"}
        elif op == "put":
            valid = (
                set(command) <= {"op", "key", "value", "client_id", "seq"}
                and {"op", "key", "value"} <= set(command)
                and cls._valid_key(command.get("key"))
            )
        elif op == "delete":
            valid = (
                set(command) <= {"op", "key", "client_id", "seq"}
                and {"op", "key"} <= set(command)
                and cls._valid_key(command.get("key"))
            )
        else:
            valid = False
        if valid and op in ("put", "delete"):
            has_client_id = "client_id" in command
            has_seq = "seq" in command
            if has_client_id != has_seq:
                valid = False
            elif has_client_id:
                client_id, seq = command["client_id"], command["seq"]
                valid = (
                    (client_id is None and seq is None)
                    or (
                        cls._valid_client_id(client_id)
                        and isinstance(seq, int)
                        and not isinstance(seq, bool)
                        and seq > 0
                    )
                )
        if not valid:
            raise ValueError(f"invalid log entry command at line {line_number}")

    def load_snapshot(self):
        return self.snapshot

    # ---- writing -------------------------------------------------------
    def save_meta(self, term, voted_for):
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w") as f:
            f.write(dumps({"term": term, "voted_for": voted_for}))
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        os.replace(tmp, self.meta_path)
        self._fsync_dir()

    def append(self, entries):
        fh = self._handle()
        for e in entries:
            fh.write(dumps(e, separators=(",", ":")).encode() + b"\n")
        fh.flush()
        if self.fsync:
            os.fsync(fh.fileno())

    def rewrite(self, entries, base_index=None):
        if base_index is not None:
            self.log_base_index = base_index
        if self._log_fh:
            self._log_fh.close()
            self._log_fh = None
        tmp = self.log_path + ".tmp"
        with open(tmp, "wb") as f:
            header = {"_base_index": self.log_base_index}
            f.write(dumps(header, separators=(",", ":")).encode() + b"\n")
            for e in entries:
                f.write(dumps(e, separators=(",", ":")).encode() + b"\n")
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        os.replace(tmp, self.log_path)
        self._fsync_dir()

    def save_snapshot(self, snapshot, entries):
        tmp = self.snapshot_path + ".tmp"
        with open(tmp, "w") as f:
            f.write(dumps(snapshot, separators=(",", ":")))
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        os.replace(tmp, self.snapshot_path)
        self._fsync_dir()
        self.rewrite(entries, snapshot["last_included_index"])

    def close(self):
        if self._log_fh:
            self._log_fh.close()
            self._log_fh = None

    def _handle(self):
        if self._log_fh is None:
            self._log_fh = open(self.log_path, "ab")
            if os.fstat(self._log_fh.fileno()).st_size == 0:
                header = {"_base_index": self.log_base_index}
                self._log_fh.write(dumps(header, separators=(",", ":")).encode() + b"\n")
        return self._log_fh

    def _fsync_dir(self):
        if not self.fsync:
            return
        fd = os.open(self.dir, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
