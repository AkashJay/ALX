"""Raw receipt envelopes and explicit watermark comparison."""

import base64
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from equiprag_system2.common.state import digest
from equiprag_system2.pipelines.universal_ingestion.http import IngestionError


def select(value, path: str | None, default=None):
    if path in (None, ""):
        return value if path == "" else default
    assert path is not None
    for part in path.split("."):
        if isinstance(value, dict) and part in value:
            value = value[part]
        else:
            return default
    return value


def watermark(value, kind):
    try:
        if kind == "integer":
            if isinstance(value, bool) or str(int(value)) != str(value):
                raise ValueError()
            return int(value)
        result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if result.tzinfo is None or result.utcoffset() != timedelta(0):
            raise ValueError()
        return result
    except (ValueError, TypeError, OverflowError):
        raise IngestionError("INVALID_WATERMARK") from None


def cursor_text(value):
    return value.isoformat().replace("+00:00", "Z") if isinstance(value, datetime) else value


def lower_bound(value, incremental):
    parsed = watermark(value, incremental.value_type)
    return cursor_text(
        parsed
        - (
            timedelta(seconds=incremental.lookback)
            if isinstance(parsed, datetime)
            else incremental.lookback
        )
    )


def json_value(value):
    if isinstance(value, dict):
        return {k: json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    if isinstance(value, Decimal):
        return {"$decimal": str(value)}
    if isinstance(value, (bytes, bytearray)):
        return {"$binary_base64": base64.b64encode(value).decode()}
    if isinstance(value, datetime):
        # Spark timestamp values are returned as naive datetime in some clients.
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.isoformat()
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise IngestionError("UNSUPPORTED_SOURCE_TYPE")


def envelope(record, keys, version=None, delete_field=None, delete_value=True):
    if not isinstance(record, dict):
        raise IngestionError("RECORD_MUST_BE_OBJECT")
    identity = [select(record, key) for key in keys]
    if any(v is None or isinstance(v, (dict, list)) for v in identity):
        raise IngestionError("MISSING_OR_INVALID_SOURCE_KEY")
    deleted = bool(delete_field and select(record, delete_field) == delete_value)
    return {
        "record_key": digest(identity),
        "source_keys": identity,
        "operation": "DELETE" if deleted else "UPSERT",
        "payload": record,
        "source_version": select(record, version),
        "payload_hash": digest(record),
    }
