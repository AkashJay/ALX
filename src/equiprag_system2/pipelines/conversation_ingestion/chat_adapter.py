"""Pure parser for actual application snapshots; no fabricated CDC or consent."""

import json
from typing import Any

from equiprag_system2.common.state import digest, dumps
from equiprag_system2.contracts.events import utc_timestamp

ADAPTER_VERSION = "chat-snapshot-v1"


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("DUPLICATE_JSON_KEY")
        result[key] = value
    return result


def adapt(raw: str, stream: str, namespace: str = "equiprag") -> dict[str, Any]:
    """Keep raw outside this result. Reject a whole invalid row without guessing fields."""
    result: dict[str, Any] = {
        "adapter_version": ADAPTER_VERSION,
        "message": None,
        "reason": None,
        "warnings": [],
    }
    if stream not in ("text", "voice") or not namespace.strip():
        raise ValueError("INVALID_SOURCE_CONFIGURATION")
    try:
        value = json.loads(
            raw,
            object_pairs_hook=_unique,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError()),
        )
    except (ValueError, TypeError):
        result["reason"] = "MALFORMED_JSON"
        return result
    try:
        if not isinstance(value, dict):
            raise ValueError("INVALID_OBJECT")
        for key in ("project_id", "session_id", "message_id", "timestamp_utc"):
            if not isinstance(value.get(key), str) or not value[key].strip():
                raise ValueError("MISSING_OR_INVALID_IDENTIFIER_TIMESTAMP")
        try:
            utc_timestamp(value["timestamp_utc"])
        except (ValueError, TypeError):
            raise ValueError("INVALID_UTC_TIMESTAMP") from None
        if value.get("role") not in ("user", "assistant", "system", "tool"):
            raise ValueError("INVALID_ROLE")
        if not isinstance(value.get("content"), str):
            raise ValueError("INVALID_CONTENT")
        for key in ("message_index", "turn_index"):
            if type(value.get(key)) is not int or value[key] < 1:
                raise ValueError("INVALID_SOURCE_INDEX")
        for key in ("response_latency_ms", "first_speech_ms", "content_chars"):
            if value.get(key) is not None and (type(value[key]) is not int or value[key] < 0):
                raise ValueError("INVALID_NONNEGATIVE_MEASURE")
        for key in ("citations", "images", "source_refs"):
            entries = value.get(key)
            if entries is not None and (
                not isinstance(entries, list) or any(not isinstance(x, dict) for x in entries)
            ):
                raise ValueError("INVALID_REFERENCE_ARRAY")
        for key in ("tools_used", "spoken_segments"):
            entries = value.get(key)
            if entries is not None and (
                not isinstance(entries, list) or any(not isinstance(x, str) for x in entries)
            ):
                raise ValueError("INVALID_STRING_ARRAY")
        if value.get("procedure") is not None and not isinstance(value["procedure"], dict):
            raise ValueError("INVALID_PROCEDURE")
        for key in ("input_mode", "spoken_text", "source_match"):
            if value.get(key) is not None and not isinstance(value[key], str):
                raise ValueError("INVALID_OPTIONAL_TEXT")
        if value.get("diagram_closed") is not None and type(value["diagram_closed"]) is not bool:
            raise ValueError("INVALID_BOOLEAN")
        if value.get("content_chars") is not None and value["content_chars"] != len(
            value["content"]
        ):
            result["warnings"].append("CONTENT_LENGTH_MISMATCH")
        scope = [namespace, value["project_id"], value["session_id"]]
        result["message"] = {
            "conversation_key": digest(scope),
            "message_key": digest([*scope, value["message_id"]]),
            "turn_key": digest([*scope, value["turn_index"]]),
            "project_id": value["project_id"],
            "session_id": value["session_id"],
            "message_id": value["message_id"],
            "export_stream": stream,
            "created_at": value["timestamp_utc"],
            "sequence_no": value["message_index"],
            "turn_index": value["turn_index"],
            "role": value["role"],
            "payload_hash": digest(value),
            "source_payload": value,
        }
    except ValueError as error:
        result["reason"] = str(error)
    return result


def adapt_json(raw: str, stream: str, namespace: str) -> str:
    """Stable JSON boundary for Spark's pure scalar UDF."""
    return dumps(adapt(raw, stream, namespace))
