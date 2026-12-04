import json
from types import SimpleNamespace

import pytest

from equiprag_system2.pipelines.conversation_ingestion.chat_adapter import adapt
from equiprag_system2.pipelines.silver_processing.chat_manual import (
    ChatSilverSettings,
    publication,
    run,
)
from equiprag_system2.pipelines.silver_processing.chat_snapshots import canonicalize_chat


def receipt(mid="m1", content="Synthetic", **changes):
    payload = dict(
        project_id="p1",
        session_id="s1",
        message_id=mid,
        turn_index=1,
        message_index=1,
        role="user",
        content=content,
        timestamp_utc="2026-01-01T00:00:00Z",
        citations=None,
    )
    payload.update(changes)
    return {"source_filename": "file1.jsonl", "adapted": adapt(json.dumps(payload), "text")}


def test_duplicates_order_and_scoping():
    a = receipt()
    b = receipt(project_id="p2")
    extra = dict(a, source_filename="file2.jsonl")
    output = canonicalize_chat([a, b, extra])
    assert output == canonicalize_chat([extra, b, a])
    assert output["metrics"]["canonical_message_count"] == 2
    assert output["metrics"]["conversation_count"] == 2
    assert sorted(m["observation_count"] for m in output["messages"]) == [1, 2]
    assert len(output["conversations"]) == 2


def test_conflicts_block_all_variants_and_do_not_choose_last():
    rows = [receipt(), receipt(content="Different")]
    output = canonicalize_chat(rows)
    assert output == canonicalize_chat(rows[::-1])
    assert output["messages"] == []
    assert output["conflicts"][0]["variant_count"] == 2
    assert output["conversations"][0]["first_observed_at"] is None
    assert output["conversations"][0]["conflicted_message_count"] == 1


def test_metadata_null_empty_and_children():
    row = receipt(
        citations=[],
        source_refs=[{"doc_id": "d1", "page": 7}],
        tools_used=["search", "search"],
        images=[{"image_id": "i1"}],
        procedure={"is_terminal": False},
        input_mode="text_injected",
        first_speech_ms=12,
        spoken_segments=["Synthetic"],
        custom_field={"x": 1},
    )
    result = canonicalize_chat([row, row])
    assert len(result["tools"]) == len(result["references"]) == len(result["images"]) == 1
    assert len(result["procedures"]) == 1
    source = result["messages"][0]["source_payload"]
    assert source["citations"] == []
    assert source["custom_field"] == {"x": 1}
    assert "channel" not in result["messages"][0]
    view = publication(result)
    assert json.loads(view["messages"][0]["source_payload_json"]) == source


def test_order_issues_and_observed_span():
    rows = [
        receipt(),
        receipt(mid="m2", message_index=1, role="assistant", timestamp_utc="2026-01-01T00:00:02Z"),
    ]
    result = canonicalize_chat(rows)
    assert "AMBIGUOUS_MESSAGE_ORDER" in {x["reason"] for x in result["issues"]}
    assert result["conversations"][0]["observed_duration_seconds"] == 2
    assert result["conversations"][0]["observed_turn_count"] == 1
    assert "ended_at" not in result["conversations"][0]


def test_quarantine_and_unknown_adapter():
    bad = {"source_filename": "bad", "adapted": adapt("{", "text")}
    unknown = receipt()
    unknown["adapted"]["adapter_version"] = "future"
    output = canonicalize_chat([bad, unknown])
    assert output["metrics"]["rejected_receipt_count"] == 2
    assert output["messages"] == []


def test_hash_integrity():
    bad = receipt()
    bad["adapted"]["message"]["source_payload"]["content"] = "tampered"
    with pytest.raises(ValueError, match="HASH_MISMATCH"):
        canonicalize_chat([bad])


def test_no_inferred_deletes():
    # Bronze retains all previous observations, even when a later export contains fewer messages.
    a, b = receipt(), receipt(mid="m2", message_index=2)
    assert canonicalize_chat([a, b, a])["metrics"]["canonical_message_count"] == 2


class FakeSpark:
    def __init__(self, receipts):
        self.receipts, self.calls = receipts, []

    def sql(self, text, **kwargs):
        self.calls.append((text, kwargs))
        return self

    def limit(self, n):
        self.n = n
        return self

    def toLocalIterator(self):
        return iter(
            [
                SimpleNamespace(
                    source_filename=x["source_filename"], adapted_json=json.dumps(x["adapted"])
                )
                for x in self.receipts[: self.n]
            ]
        )


def test_cloud_bounds_before_any_write_and_atomic_publication():
    cfg = ChatSilverSettings(catalog="workspace", allow_writes=True, max_receipts=1)
    spark = FakeSpark([receipt(), receipt(mid="m2")])
    with pytest.raises(ValueError, match="LIMIT_EXCEEDED"):
        run(spark, cfg)
    assert len(spark.calls) == 1
    spark = FakeSpark([receipt()])
    assert run(spark, cfg)["canonical_message_count"] == 1
    merges = [(s, args) for s, args in spark.calls if s.startswith("MERGE")]
    assert len(merges) == 1
    assert "snapshot_hash<>s.snapshot_hash" in merges[0][0]
    assert "Synthetic" not in merges[0][0]  # data bound as parameters, not SQL interpolation
    assert json.loads(merges[0][1]["args"]["payload"])["metrics"]["canonical_message_count"] == 1


def test_read_only_gate():
    with pytest.raises(ValueError, match="WRITES_DISABLED"):
        run(None, ChatSilverSettings(catalog="workspace"))


def test_byte_bound_preserves_existing_publication():
    spark = FakeSpark([receipt()])
    with pytest.raises(ValueError, match="LIMIT_EXCEEDED"):
        run(spark, ChatSilverSettings(catalog="workspace", allow_writes=True, max_input_bytes=1))
    assert len(spark.calls) == 1


def test_missing_and_null_metadata_remain_distinct():
    a = receipt()
    b = receipt(mid="m2", message_index=2)
    del b["adapted"]["message"]["source_payload"]["citations"]
    from equiprag_system2.common.state import digest

    b["adapted"]["message"]["payload_hash"] = digest(b["adapted"]["message"]["source_payload"])
    rows = canonicalize_chat([a, b])["messages"]
    values = {r["message_id"]: r["source_payload"] for r in rows}
    assert values["m1"]["citations"] is None
    assert "citations" not in values["m2"]


def test_sequence_gaps_do_not_infer_missing_messages():
    output = canonicalize_chat([receipt(message_index=1000000000000)])
    assert output["metrics"]["canonical_message_count"] == 1
    assert output["issues"][0]["reason"] == "OBSERVED_SEQUENCE_GAP"
