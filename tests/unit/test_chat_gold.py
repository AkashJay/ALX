import json
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

from equiprag_system2.common.state import digest, dumps
from equiprag_system2.pipelines.conversation_ingestion.chat_adapter import adapt
from equiprag_system2.pipelines.gold_processing.chat_analytics import build
from equiprag_system2.pipelines.gold_processing.chat_manual import ChatGoldSettings, contract, run
from equiprag_system2.pipelines.gold_processing.chat_metrics import metrics, percentile
from equiprag_system2.pipelines.interaction_processing.chat_context import build_chat_interactions
from equiprag_system2.pipelines.llm_enrichment.chat_context import MockChatProvider
from equiprag_system2.pipelines.llm_enrichment.chat_labels import load_aliases
from equiprag_system2.pipelines.silver_processing.chat_manual import publication
from equiprag_system2.pipelines.silver_processing.chat_snapshots import canonicalize_chat

ROOT = Path(__file__).resolve().parents[2]


def fixture():
    receipts = []
    for t in range(3):
        for j, role in enumerate(("user", "assistant")):
            p = dict(
                project_id="test-project",
                session_id="s",
                message_id=f"{t}-{j}",
                message_index=t * 2 + j + 1,
                turn_index=t + 1,
                role=role,
                content="synthetic pump" if role == "user" else "RESTRICTED_RESPONSE_TEXT",
                timestamp_utc=f"2026-01-01T00:00:{t * 10 + j * (t + 1):02d}Z",
            )
            if role == "assistant":
                if t == 0:
                    p["citations"] = [dict(doc_id="doc", filename="manual.pdf", page=1)] * 3
                    p["source_refs"] = [dict(doc_id="doc", filename="manual.pdf", page=1)]
                    p["tools_used"] = ["search"]
                    p["images"] = [dict(image_id="image", asset_url="SECRET_URL")]
                elif t == 1:
                    p["citations"] = []
                if t < 2:
                    p["procedure"] = dict(
                        procedure_id="procedure",
                        phase_number=1,
                        phase_step_number=1,
                        is_terminal=False,
                    )
            receipts.append(
                {"source_filename": "test.jsonl", "adapted": adapt(json.dumps(p), "text")}
            )
    silver = canonicalize_chat(receipts)
    ep = build_chat_interactions(silver)
    aliases = load_aliases(ROOT)
    prov = dict(
        model="mock",
        model_revision="mock-v1",
        policy_revision="chat-evidence-v5",
        label_alias_hash=digest(aliases),
    )
    ep.update(silver_hash=digest(publication(silver)), provenance=prov)
    requests = []
    for index, i in enumerate(ep["interactions"]):
        key = digest([i["interaction_id"], i["source_content_hash"], prov])
        next(o for o in ep["observations"] if o["interaction_id"] == i["interaction_id"])[
            "request_key"
        ] = key
        requests.append(
            dict(
                key=key,
                input=i,
                provenance=prov,
                status="VALIDATED" if index < 2 else "RETRYABLE_FAILED",
                candidate=MockChatProvider().generate(i).candidate,
                validation=[],
                attempts=1,
            )
        )
    return publication(silver), ep, requests, aliases


def overall(rows):
    return next(r for r in rows if r["scope"] == "ALL")


def test_partial_enrichment_facts_privacy_and_fanout():
    silver, ep, requests, aliases = fixture()
    gold = build(silver, ep, requests, aliases)
    assert len(gold["fact_conversation"]) == 1
    assert len(gold["fact_message"]) == 6
    assert len(gold["fact_interaction_observation"]) == 3
    assert len(gold["fact_interaction"]) == 2
    assert len(gold["bridge_interaction_message"]) == 6
    assert len(gold["bridge_message_document"]) == 2  # within-kind duplicates removed
    assert len(gold["dim_document"]) == 1
    assert "RESTRICTED_RESPONSE_TEXT" not in dumps(gold)
    assert "SECRET_URL" not in dumps(gold)
    assert '"evidence"' not in dumps(gold)
    kpis = metrics(gold, silver["metrics"])
    assert overall(kpis["kpi_overview"])["enrichment_coverage"] == pytest.approx(2 / 3)
    timing = overall(kpis["kpi_response_experience"])
    assert timing["median_response_seconds"] == 2
    assert timing["p95_response_seconds"] == pytest.approx(2.9)
    doc = overall(kpis["kpi_documentation"])
    assert doc["assistant_messages"] == 3
    assert doc["messages_with_references"] == 1
    assert doc["known_reference_metadata"] == 2
    assert doc["unknown_reference_metadata"] == 1
    assert doc["reference_rate_among_known"] == 0.5
    signal = overall(kpis["kpi_signals"])
    assert signal["true_rate_among_assessed"] is None
    assert signal["unknown_validated_count"] == 2 and signal["unvalidated_count"] == 1
    assert overall(kpis["kpi_procedures"])["repeated_step_observations"] == 1
    assert build(silver, ep, list(reversed(requests)), aliases) == gold


def test_dimension_keys_and_declared_fields():
    silver, ep, requests, aliases = fixture()
    gold = build(silver, ep, requests, aliases)
    gold.update(metrics(gold, silver["metrics"]))
    schemas = contract(ROOT)["tables"]
    for name, rows in gold.items():
        for row in rows:
            assert set(row) == set(schemas[name]), name
    projects = {r["project_key"] for r in gold["dim_project"]}
    equipment = {r["equipment_key"] for r in gold["dim_equipment"]}
    for row in gold["fact_interaction"]:
        assert row["project_key"] in projects
        assert row["equipment_key"] in equipment


@pytest.mark.parametrize(
    "mutation,error",
    [
        ("stale", "GOLD_STALE_REQUEST"),
        ("duplicate", "GOLD_DUPLICATE_KEY"),
        ("missing", "GOLD_MISSING_CURRENT_REQUEST"),
        ("evidence", "GOLD_INVALID_VALIDATED_CANDIDATE"),
        ("bridge", "GOLD_BRIDGE_DUPLICATE_MEMBERSHIP"),
    ],
)
def test_fail_closed(mutation, error):
    silver, ep, requests, aliases = fixture()
    if mutation == "stale":
        requests[0]["input"]["source_content_hash"] = "different"
    elif mutation == "duplicate":
        requests.append(deepcopy(requests[0]))
    elif mutation == "missing":
        requests.clear()
    elif mutation == "evidence":
        requests[0]["candidate"]["evidence"][0]["excerpt"] = "invented"
    elif mutation == "bridge":
        ep["bridge"].append(deepcopy(ep["bridge"][0]))
    with pytest.raises(ValueError, match=error):
        build(silver, ep, requests, aliases)


def test_empty_and_percentiles():
    assert percentile([], 0.95) is None
    assert percentile([4], 0.95) == 4
    assert percentile([1, 2, 9, 10], 0.5) == 5.5
    k = metrics({}, {})
    assert overall(k["kpi_overview"])["enrichment_coverage"] is None
    assert overall(k["kpi_response_experience"])["median_response_seconds"] is None


def test_publication_replay_and_guards(monkeypatch):
    from equiprag_system2.pipelines.gold_processing import chat_manual

    silver, ep, requests, _ = fixture()
    monkeypatch.setattr(chat_manual, "read_inputs", lambda *_: (silver, ep, requests))
    calls = []
    spark = SimpleNamespace(sql=lambda query, **kwargs: calls.append((query, kwargs)))
    cfg = ChatGoldSettings(catalog="workspace", allow_writes=True)
    first = run(spark, ROOT, cfg)
    assert first["counts"]["fact_interaction"] == 2
    assert run(spark, ROOT, cfg)["snapshot_hash"] == first["snapshot_hash"]
    merge = next(q for q, _ in calls if q.startswith("MERGE"))
    assert "WHEN MATCHED AND t.snapshot_hash<>s.snapshot_hash" in merge
    assert all("RESTRICTED_RESPONSE_TEXT" not in str(kwargs) for _, kwargs in calls)
    with pytest.raises(ValueError, match="WRITES_DISABLED"):
        run(spark, ROOT, cfg.model_copy(update={"allow_writes": False}))
    counter = [0]

    def unstable(*_):
        counter[0] += 1
        return silver, ep, requests if counter[0] == 1 else []

    monkeypatch.setattr(chat_manual, "read_inputs", unstable)
    with pytest.raises(ValueError, match="GOLD_SOURCE_CHANGED_RETRY"):
        run(spark, ROOT, cfg)


def test_signals_false_unknown_and_rate_denominators():
    gold = {
        "fact_interaction_observation": [
            dict(
                conversation_key="c",
                project_key="p",
                date_key="2026-01-01",
                response_latency_seconds=x,
                enrichment_status="VALIDATED" if x < 3 else "RETRYABLE_FAILED",
                status="COMPLETE",
            )
            for x in range(4)
        ],
        "fact_interaction": [],
    }
    from equiprag_system2.pipelines.llm_enrichment.chat_context import SIGNALS

    for value in (True, False, None):
        gold["fact_interaction"].append(
            {
                "conversation_key": "c",
                "project_key": "p",
                "date_key": "2026-01-01",
                **{k: value for k in SIGNALS},
                "topic_key": None,
                "equipment_key": None,
                "intent_key": None,
            }
        )
    signal = overall(metrics(gold, {})["kpi_signals"])
    assert signal["true_count"] == signal["false_count"] == 1
    assert signal["assessed_count"] == 2
    assert signal["unknown_validated_count"] == signal["unvalidated_count"] == 1
    assert signal["true_rate_among_assessed"] == signal["assessment_coverage"] == 0.5


def test_percentiles_are_recomputed_per_scope_not_averaged():
    rows = []
    for project, values in [("a", [1]), ("b", [10, 20, 30])]:
        rows.extend(
            dict(
                conversation_key=project,
                project_key=project,
                date_key="2026-01-01",
                response_latency_seconds=x,
                enrichment_status="PENDING",
                status="COMPLETE",
            )
            for x in values
        )
    kpis = metrics({"fact_interaction_observation": rows}, {})["kpi_response_experience"]
    assert overall(kpis)["median_response_seconds"] == 15
    assert overall(kpis)["p95_response_seconds"] == pytest.approx(28.5)
    assert (
        next(r for r in kpis if r["scope"] == "PROJECT" and r["project_key"] == "b")[
            "median_response_seconds"
        ]
        == 20
    )


def test_cohort_and_activity_dates_are_not_confused():
    silver, ep, requests, aliases = fixture()
    gold = build(silver, ep, requests, aliases)
    gold["fact_message"][0]["date_key"] = "2026-01-02"
    kpis = metrics(gold, silver["metrics"])["kpi_overview"]
    day = next(r for r in kpis if r["scope"] == "DATE" and r["date_key"] == "2026-01-02")
    assert day["active_conversations"] == 1
    assert day["cohort_conversations"] == 0


def test_gold_config_identifier_and_unknown_override():
    from pydantic import ValidationError

    from equiprag_system2.pipelines.gold_processing.chat_manual import load_settings

    with pytest.raises(ValidationError):
        load_settings(ROOT, "dev", {"catalog": "workspace", "sql": "untrusted"})
    with pytest.raises(ValidationError):
        ChatGoldSettings(catalog="workspace; DROP TABLE anything")


def test_input_reader_checks_current_source_and_bounds():
    from equiprag_system2.pipelines.gold_processing.chat_manual import read_inputs

    silver, ep, requests, _ = fixture()

    class Frame:
        def __init__(self, rows):
            self.rows = rows

        def limit(self, n):
            return Frame(self.rows[:n])

        def collect(self):
            return self.rows

        def toLocalIterator(self):
            return iter(self.rows)

    def sql(query):
        if "SELECT r.key,r.payload" in query:
            return Frame([SimpleNamespace(key=r["key"], payload=dumps(r)) for r in requests])
        value = silver if "chat_snapshot_publication" in query else ep
        return Frame([SimpleNamespace(payload=dumps(value))])

    cfg = ChatGoldSettings(catalog="workspace")
    assert len(read_inputs(SimpleNamespace(sql=sql), cfg)[2]) == 3
    with pytest.raises(ValueError, match="GOLD_INPUT_ROW_LIMIT"):
        read_inputs(SimpleNamespace(sql=sql), cfg.model_copy(update={"max_records": 2}))
    with pytest.raises(ValueError, match="GOLD_INPUT_BYTE_LIMIT"):
        read_inputs(SimpleNamespace(sql=sql), cfg.model_copy(update={"max_snapshot_bytes": 1}))
    ep["silver_hash"] = "stale"
    with pytest.raises(ValueError, match="GOLD_STALE_INTERACTIONS"):
        read_inputs(SimpleNamespace(sql=sql), cfg)
