"""Strict JSON parsing and serialization helpers."""
from __future__ import annotations

import json
import math
from typing import IO, Any


class StrictJSONError(ValueError):
    """Raised when JSON is syntactically valid but outside the strict JSON subset."""


def _reject_constant(value: str):
    raise StrictJSONError(f"invalid JSON constant: {value}")


def _parse_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise StrictJSONError("JSON number is outside the finite float range")
    return parsed


def _reject_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise StrictJSONError(f"duplicate JSON object key: {key}")
        result[key] = value
    return result


def _reject_surrogates(value: Any) -> None:
    if isinstance(value, str):
        if any(0xD800 <= ord(char) <= 0xDFFF for char in value):
            raise StrictJSONError("JSON strings must not contain Unicode surrogate code points")
        return
    if isinstance(value, list):
        for item in value:
            _reject_surrogates(item)
        return
    if isinstance(value, dict):
        for key, item in value.items():
            _reject_surrogates(key)
            _reject_surrogates(item)


def loads(text: str | bytes | bytearray) -> Any:
    if isinstance(text, (bytes, bytearray)) and bytes(text).startswith(b"\xef\xbb\xbf"):
        raise StrictJSONError("JSON text must not begin with a UTF-8 BOM")
    value = json.loads(
        text,
        parse_constant=_reject_constant,
        parse_float=_parse_float,
        object_pairs_hook=_reject_duplicate_keys,
    )
    _reject_surrogates(value)
    return value


def load(stream: IO[str]) -> Any:
    return loads(stream.read())


def dumps(value: Any, **kwargs) -> str:
    _reject_surrogates(value)
    kwargs.setdefault("allow_nan", False)
    return json.dumps(value, **kwargs)
