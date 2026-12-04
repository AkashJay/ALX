import json
import sqlite3
from pathlib import Path

import pytest

from equiprag_system2.pipelines.conversation_ingestion.chat_adapter import adapt
from equiprag_system2.pipelines.conversation_ingestion.chat_bronze import (
    ChatBronzeSettings,
    ingest_cloud,
    ingest_local,
    load_settings,
)


def message(**changes):
    return dict(
        project_id="p",
        session_id="s",
        message_id="m",
        turn_index=1,
        message_index=1,
        timestamp_utc="2026-01-01T00:00:00Z",
        role="user",
        content="Synthetic question",
        citations=None,
        **changes,
    )


def test_snapshot_preservation_and_identity():
    value = message(
        input_mode="text_injected",
        extra={"new": [1, 2]},
        procedure={"phase_number": 1},
        source_refs=[{"page": 7}],
    )
    parsed = adapt(json.dumps(value), "voice")
    assert parsed["reason"] is None
    canonical = parsed["message"]
    assert canonical["source_payload"] == value
    assert "source_revision" not in canonical
    assert "content_permission" not in canonical
    assert canonical["message_key"] == adapt(json.dumps(value), "text")["message"]["message_key"]
    other = dict(value, project_id="other")
    assert canonical["message_key"] != adapt(json.dumps(other), "voice")["message"]["message_key"]


@pytest.mark.parametrize(
    "change",
    [
        {"turn_index": True},
        {"message_index": 0},
        {"role": "invalid"},
        {"timestamp_utc": "2026-01-01T00:00:00"},
        {"response_latency_ms": -1},
        {"citations": "bad"},
        {"tools_used": [3]},
        {"procedure": []},
        {"content": None},
        {"project_id": ""},
        {"diagram_closed": "false"},
    ],
)
def test_invalid_rows(change):
    value = message()
    value.update(change)
    assert adapt(json.dumps(value), "text")["reason"]


@pytest.mark.parametrize("raw", ["{", "null", "[]", '{"x":NaN}', '{"x":1,"x":2}'])
def test_malformed(raw):
    assert adapt(raw, "text")["reason"]


def test_durable_replay_and_raw_quarantine(tmp_path):
    directory = tmp_path / "landing/text"
    directory.mkdir(parents=True)
    path = directory / "batch.jsonl"
    raw = json.dumps(message())
    path.write_text(raw + "\n{broken\n" + raw + "\n")
    db = tmp_path / "state.sqlite"
    assert ingest_local(db, tmp_path / "landing") == {
        "received": 3,
        "accepted": 2,
        "quarantined": 1,
    }
    assert ingest_local(db, tmp_path / "landing")["received"] == 0
    with sqlite3.connect(db) as connection:
        assert connection.execute("SELECT count(*) FROM chat_receipts").fetchone()[0] == 3
        assert (
            connection.execute("SELECT raw FROM chat_receipts WHERE reason IS NOT NULL").fetchone()[
                0
            ]
            == "{broken"
        )
    (directory / "reexport.jsonl").write_text(raw + "\n")
    assert ingest_local(db, tmp_path / "landing")["received"] == 1
    path.write_text("changed")
    with pytest.raises(ValueError, match="IMMUTABLE"):
        ingest_local(db, tmp_path / "landing")


def test_changed_payload_retained_for_later_conflict_resolution():
    a = message()
    b = dict(a, content="Changed")
    left, right = [adapt(json.dumps(x), "text")["message"] for x in (a, b)]
    assert left["message_key"] == right["message_key"]
    assert left["payload_hash"] != right["payload_hash"]


def test_configuration_and_write_gate():
    cfg = load_settings(
        Path(__file__).resolve().parents[2],
        "dev",
        {
            "catalog": "workspace",
            "landing_root": "/Volumes/workspace/raw/landing/chat_exports",
            "checkpoint_root": "/Volumes/workspace/ops/checkpoints/actual_chat",
        },
    )
    with pytest.raises(ValueError, match="WRITES_DISABLED"):
        ingest_cloud(None, cfg)
    with pytest.raises(ValueError):
        ChatBronzeSettings.model_validate(dict(cfg.model_dump(), checkpoint_root=cfg.landing_root))
    with pytest.raises(ValueError):
        ChatBronzeSettings.model_validate(dict(cfg.model_dump(), catalog="bad;sql"))


def test_utf8_quarantine_preserves_bytes(tmp_path):
    directory = tmp_path / "text"
    directory.mkdir()
    (directory / "bad.jsonl").write_bytes(b"\xff\n")
    db = tmp_path / "state.sqlite"
    assert ingest_local(db, tmp_path)["quarantined"] == 1
    with sqlite3.connect(db) as connection:
        value = json.loads(connection.execute("SELECT adapted FROM chat_receipts").fetchone()[0])
    assert value["reason"] == "INVALID_UTF8"
    assert value["raw_bytes_hex"] == "ff"


def test_cloud_separate_checkpoint_and_targets(monkeypatch):
    from equiprag_system2.pipelines.conversation_ingestion import chat_bronze

    calls = []

    class Writer:
        @property
        def writeStream(self):
            return self

        def format(self, value):
            assert value == "delta"
            return self

        def outputMode(self, value):
            assert value == "append"
            return self

        def option(self, name, value):
            calls.append((name, value))
            return self

        def trigger(self, **kwargs):
            assert kwargs == {"availableNow": True}
            return self

        def toTable(self, name):
            calls.append(("table", name))
            return self

        def awaitTermination(self):
            calls.append(("await", True))

        def exception(self):
            return None

    class Spark:
        def sql(self, statement):
            calls.append(("sql", statement))

    monkeypatch.setattr(chat_bronze, "read_stream", lambda *_: Writer())
    cfg = ChatBronzeSettings(
        catalog="workspace",
        allow_writes=True,
        landing_root="/Volumes/workspace/raw/landing/chat_exports",
        checkpoint_root="/Volumes/workspace/ops/checkpoints/actual_chat",
    )
    result = ingest_cloud(Spark(), cfg)
    assert result["status"] == "SUCCEEDED"
    checkpoints = [v for k, v in calls if k == "checkpointLocation"]
    assert len(set(checkpoints)) == 2
    assert checkpoints[0].endswith("/chat_text")
    assert checkpoints[1].endswith("/chat_voice")
    assert len([1 for k, _ in calls if k == "await"]) == 2
    sql = [v for k, v in calls if k == "sql"][0]
    assert sql.count("quarantine_reason IS NOT NULL") == 2
