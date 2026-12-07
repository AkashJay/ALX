import json
from pathlib import Path

from equiprag_system2.common.state import State
from equiprag_system2.pipelines.conversation_ingestion.chat_adapter import adapt
from equiprag_system2.pipelines.interaction_processing.chat_context import build_chat_interactions
from equiprag_system2.pipelines.llm_enrichment.chat_context import (
    LABELS,
    SIGNALS,
    Candidate,
    MockChatProvider,
    model_input,
    run_local,
    validate,
)
from equiprag_system2.pipelines.llm_enrichment.chat_manual import ChatEnrichmentSettings, provenance
from equiprag_system2.pipelines.llm_enrichment.ledger import Ledger
from equiprag_system2.pipelines.silver_processing.chat_snapshots import canonicalize_chat


def silver(turns=3):
    rows = []
    for n in range(turns * 2):
        p = dict(
            project_id="p",
            session_id="s",
            message_id=str(n),
            message_index=n + 1,
            turn_index=n // 2 + 1,
            role="user" if n % 2 == 0 else "assistant",
            content="synthetic pump" if n == 0 else "next" if n % 2 == 0 else "Synthetic answer",
            timestamp_utc=f"2026-01-01T00:00:{n:02d}Z",
        )
        rows.append({"source_filename": "fixture", "adapted": adapt(json.dumps(p), "voice")})
    return canonicalize_chat(rows)


def candidate():
    return {**{k: None for k in (*LABELS, *SIGNALS)}, "evidence": [], "resolution_scope": None}


def test_context_past_only_and_window():
    result = build_chat_interactions(silver(), 1)
    assert result["metrics"] == {"observed_turns": 3, "eligible_turns": 3, "excluded_turns": 0}
    assert len(result["bridge"]) == 6
    a, b, c = result["interactions"]
    assert len(a["messages"]) == 2
    assert len(b["messages"]) == len(c["messages"]) == 4
    assert c["context_message_ids"] == b["current_message_ids"]
    assert a["context_message_ids"] == []
    assert all(x["response_latency_ms"] == 1000 for x in result["observations"])


def test_context_change_invalidates_dependent_request_only():
    base = silver()
    before = build_chat_interactions(base, 1)["interactions"]
    next(m for m in base["messages"] if m["sequence_no"] == 1)["content"] = "changed"
    after = build_chat_interactions(base, 1)["interactions"]
    assert before[0]["source_content_hash"] != after[0]["source_content_hash"]
    assert before[1]["source_content_hash"] != after[1]["source_content_hash"]
    assert before[2]["source_content_hash"] == after[2]["source_content_hash"]


def test_oversize_not_silently_truncated():
    result = build_chat_interactions(silver(), 3, 1)
    assert result["metrics"]["observed_turns"] == 3
    assert result["interactions"] == []


def test_incomplete_and_source_conflicts_preserve_observations():
    data = silver(1)
    data["messages"] = [m for m in data["messages"] if m["role"] == "user"]
    result = build_chat_interactions(data)
    assert result["observations"][0]["status"] == "INCOMPLETE"
    assert result["interactions"] == []
    data = silver(1)
    data["issues"] = [
        {"conversation_key": data["messages"][0]["conversation_key"], "reason": "gap"}
    ]
    assert build_chat_interactions(data)["metrics"]["excluded_turns"] == 1


def test_schema_and_exact_evidence():
    i = build_chat_interactions(silver(1))["interactions"][0]
    c = candidate()
    c["equipment"] = "synthetic pump"
    assert validate(c, i) == ["MISSING_CLAIM_EVIDENCE:equipment"]
    c["evidence"] = [
        {
            "claim": "equipment",
            "message_id": i["current_message_ids"][0],
            "excerpt": "synthetic pump",
        }
    ]
    assert validate(c, i) == []
    c["evidence"][0]["excerpt"] = "fabricated"
    assert "INVALID_SOURCE_EVIDENCE" in validate(c, i)
    c["unexpected"] = True
    assert validate(c, i) == ["INVALID_CANDIDATE_SCHEMA"]


def test_old_outcome_and_assistant_claim_do_not_validate():
    i = build_chat_interactions(silver())["interactions"][1]
    c = candidate()
    c["resolution_confirmed"] = True
    c["evidence"] = [
        {
            "claim": "resolution_confirmed",
            "message_id": i["context_message_ids"][0],
            "excerpt": "synthetic pump",
        }
    ]
    assert "MISSING_CURRENT_TURN_EVIDENCE:resolution_confirmed" in validate(c, i)
    c["evidence"] = [
        {
            "claim": "resolution_confirmed",
            "message_id": i["current_message_ids"][1],
            "excerpt": "Synthetic answer",
        }
    ]
    assert "USER_EVIDENCE_REQUIRED:resolution_confirmed" in validate(c, i)


def test_repeated_request_requires_two_user_messages():
    i = build_chat_interactions(silver())["interactions"][1]
    c = candidate()
    c["repeated_unmet_request"] = True
    c["evidence"] = [
        {
            "claim": "repeated_unmet_request",
            "message_id": i["current_message_ids"][0],
            "excerpt": "next",
        }
    ]
    assert "REPEATED_REQUEST_REQUIRES_TWO_USER_MESSAGES" in validate(c, i)


def test_minimize_preserves_current_context_ids():
    i = build_chat_interactions(silver(1))["interactions"][0]
    i["messages"][0]["content"] = "email test@example.org password=abcd"
    prepared = model_input(i)
    assert "test@example.org" not in str(prepared)
    assert "abcd" not in str(prepared)
    assert prepared["current_message_ids"] == i["current_message_ids"]


def test_local_durable_replay_and_supersession(tmp_path):
    state = State(tmp_path / "ledger.sqlite")
    ledger = Ledger(state)
    mock = MockChatProvider()
    interactions = build_chat_interactions(silver())["interactions"]
    assert (
        run_local(ledger, interactions, {"revision": "v1"}, mock, max_calls=3) == ["VALIDATED"] * 3
    )
    assert mock.calls == 3
    state.close()
    state = State(tmp_path / "ledger.sqlite")
    ledger = Ledger(state)
    assert run_local(ledger, interactions, {"revision": "v1"}, mock, max_calls=3) == []
    assert mock.calls == 3
    assert len(run_local(ledger, interactions, {"revision": "v2"}, mock, max_calls=1)) == 1
    assert (
        state.db.execute("SELECT count(*) FROM requests WHERE status='SUPERSEDED'").fetchone()[0]
        == 3
    )
    state.close()


def test_provenance_changes_and_strict_schema():
    root = Path(__file__).resolve().parents[2]
    cfg = ChatEnrichmentSettings(catalog="workspace")
    first, _ = provenance(root, cfg)
    second, _ = provenance(root, cfg.model_copy(update={"model_revision": "mock-v2"}))
    assert first != second
    schema = Candidate.model_json_schema()
    assert schema["additionalProperties"] is False
    assert set(schema["required"]) == set(schema["properties"])


def test_noncontiguous_turns_are_not_enriched():
    data = silver(2)
    ordered = sorted(data["messages"], key=lambda m: m["sequence_no"])
    ordered[1]["turn_key"], ordered[2]["turn_key"] = ordered[2]["turn_key"], ordered[1]["turn_key"]
    assert build_chat_interactions(data)["interactions"] == []


def test_invalid_candidate_retry_exhaustion_and_audit(tmp_path):
    from equiprag_system2.pipelines.llm_enrichment.chat_context import work_claim
    from equiprag_system2.pipelines.llm_enrichment.providers import Response

    class Bad:
        def generate(self, _):
            return Response({"untrusted": "not-schema"})

    state = State(tmp_path / "retry.sqlite")
    ledger = Ledger(state)
    ledger.reconcile(build_chat_interactions(silver(1))["interactions"], {"v": 1})
    claim = ledger.claim(2, 180)
    assert work_claim(ledger, claim, Bad(), max_attempts=2) == "RETRYABLE_FAILED"
    with state.db:
        state.db.execute("UPDATE requests SET next_attempt=0")
    claim = ledger.claim(2, 180)
    assert work_claim(ledger, claim, Bad(), max_attempts=2) == "VALIDATION_FAILED"
    assert ledger.claim(2, 180) is None
    assert (
        state.db.execute(
            "SELECT count(*) FROM snapshots WHERE name LIKE 'candidate_attempt:%'"
        ).fetchone()[0]
        == 2
    )
    state.close()


def test_refusal_terminal(tmp_path):
    from equiprag_system2.pipelines.llm_enrichment.chat_context import work_claim
    from equiprag_system2.pipelines.llm_enrichment.providers import ProviderError

    class Refuse:
        def generate(self, _):
            raise ProviderError("REFUSED")

    state = State(tmp_path / "refusal.sqlite")
    ledger = Ledger(state)
    ledger.reconcile(build_chat_interactions(silver(1))["interactions"], {"v": 1})
    assert work_claim(ledger, ledger.claim(3, 180), Refuse(), max_attempts=3) == "PERMANENT_FAILED"
    state.close()


def test_cloud_interaction_and_mock_execution(monkeypatch):
    import copy

    from equiprag_system2.pipelines.llm_enrichment import chat_manual

    class Store:
        data = {}

        def __init__(self, spark, cfg):
            pass

        def initialize(self):
            pass

        def get(self, table, key):
            row = self.data.get((table, key))
            return copy.deepcopy(row["payload"]) if row else None

        def put(self, table, key, payload, scope=""):
            self.data[table, key] = {
                "key": key,
                "scope": scope,
                "payload": copy.deepcopy(payload),
                "token": 0,
            }

        def rows(self, table, keys=None, scopes=None):
            return [
                copy.deepcopy(r)
                for (t, k), r in self.data.items()
                if t == table
                and (keys is None or k in keys)
                and (scopes is None or r["scope"] in scopes)
            ]

        def compare_swap(self, table, key, token, value):
            r = self.data[table, key]
            if r["token"] != token:
                return False
            r.update(payload=copy.deepcopy(value), token=token + 1)
            return True

    monkeypatch.setattr(chat_manual, "ChatStore", Store)
    monkeypatch.setattr(chat_manual, "source_snapshot", lambda *_: (silver(2), "silver1"))
    monkeypatch.setattr(chat_manual, "install_views", lambda *_: None)
    monkeypatch.setattr(chat_manual.time, "sleep", lambda *_: None)
    root = Path(__file__).resolve().parents[2]
    cfg = ChatEnrichmentSettings(catalog="workspace", allow_writes=True, max_calls=1)
    built = chat_manual.execute(None, root, cfg, "interactions")
    assert built["eligible_turns"] == 2
    first = chat_manual.execute(None, root, cfg, "enrich")
    assert first["calls"] == 1 and first["outcomes"] == {"VALIDATED": 1}
    assert chat_manual.execute(None, root, cfg, "enrich")["calls"] == 1
    assert chat_manual.execute(None, root, cfg, "enrich")["calls"] == 0

    def forbidden(*args, **kwargs):
        raise AssertionError("Revalidation must not construct a provider")

    monkeypatch.setattr(chat_manual, "MockChatProvider", forbidden)
    report = chat_manual.execute(None, root, cfg, "revalidate")
    assert report["calls"] == 0 and report["unchanged"] == 2
    key = next(k for k in Store.data if k[0] == "requests")
    stored = Store.data[key]["payload"]
    stored.pop("cleanup")
    stored["candidate"]["evidence"].append(
        {"claim": "resolution_confirmed", "message_id": "unused", "excerpt": "unused"}
    )
    stored["status"] = "RETRYABLE_FAILED"
    stored["validation"] = ["EVIDENCE_FOR_NULL_CLAIM:resolution_confirmed"]
    report = chat_manual.execute(None, root, cfg, "revalidate")
    assert report["recovered"] == 1 and report["calls"] == 0
    assert Store.data[key]["payload"]["candidate"]["evidence"][-1]["message_id"] == "unused"
    assert chat_manual.execute(None, root, cfg, "revalidate")["updated"] == 0

    assert all(r["payload"].get("candidate_attempts") for r in Store(None, None).rows("requests"))
    monkeypatch.setattr(chat_manual, "source_snapshot", lambda *_: (silver(2), "changed"))
    import pytest

    with pytest.raises(ValueError, match="REBUILD_INTERACTIONS"):
        chat_manual.execute(None, root, cfg, "enrich")


def test_follow_up_rejects_assistant_invitation_and_requires_context():
    i = build_chat_interactions(silver())["interactions"][1]
    c = candidate()
    c["follow_up_present"] = True
    c["evidence"] = [
        {
            "claim": "follow_up_present",
            "message_id": i["current_message_ids"][1],
            "excerpt": "Synthetic answer",
        }
    ]
    assert "USER_EVIDENCE_REQUIRED:follow_up_present" in validate(c, i)
    c["evidence"] = [
        {"claim": "follow_up_present", "message_id": i["current_message_ids"][0], "excerpt": "next"}
    ]
    assert "FOLLOW_UP_REQUIRES_PRECEDING_CONTEXT_EVIDENCE" in validate(c, i)
    c["evidence"].append(
        {
            "claim": "follow_up_present",
            "message_id": i["context_message_ids"][1],
            "excerpt": "Synthetic answer",
        }
    )
    assert validate(c, i) == []


def test_aliases_preserve_raw_unknown_and_null():
    from equiprag_system2.pipelines.llm_enrichment.chat_labels import load_aliases, normalize_labels

    aliases = load_aliases(Path(__file__).resolve().parents[2])
    c = {
        "equipment": "Wiesheu steam reducer, E3 baking oven",
        "topic": "Wiesheu steam reducer installation",
    }
    result = normalize_labels(c, aliases)
    assert result["equipment"]["canonical"] == "Wiesheu steam reducer"
    assert result["equipment"]["raw"] == c["equipment"]
    assert result["topic"]["canonical"] == "Steam reducer installation"
    other = normalize_labels({"equipment": "Different oven", "topic": None}, aliases)
    assert other["equipment"] == {
        "raw": "Different oven",
        "canonical": "Different oven",
        "mapped": False,
    }
    assert other["topic"]["canonical"] is None


def test_current_provenance_tracks_alias_changes(tmp_path):
    from equiprag_system2.pipelines.llm_enrichment.chat_labels import load_aliases

    root = Path(__file__).resolve().parents[2]
    cfg = ChatEnrichmentSettings(catalog="workspace")
    value, prompt = provenance(root, cfg)
    from equiprag_system2.common.state import digest

    assert value["policy_revision"] == "chat-evidence-v5"
    assert value["label_alias_hash"] == digest(load_aliases(root))
    assert "CURRENT USER continuation" in prompt


def test_acknowledgement_is_not_positive_feedback():
    from equiprag_system2.pipelines.llm_enrichment.chat_context import acknowledgement_only

    phrases = [
        "Yeah, let's start with phase one.",
        "Okay, done. What's next?",
        "YES",
        "Thanks!",
        "Let's continue.",
        "Great",
        "Please start with step 2",
    ]
    for phrase in phrases:
        assert acknowledgement_only(phrase)
        interaction = build_chat_interactions(silver(1))["interactions"][0]
        interaction["messages"][0]["content"] = phrase
        c = candidate()
        c["positive_feedback"] = True
        c["evidence"] = [
            {
                "claim": "positive_feedback",
                "message_id": interaction["current_message_ids"][0],
                "excerpt": phrase,
            }
        ]
        assert "ACKNOWLEDGEMENT_IS_NOT_POSITIVE_FEEDBACK" in validate(c, interaction)
        c["positive_feedback"] = None
        c["evidence"] = []
        assert validate(c, interaction) == []


def test_explicit_appraisal_with_navigation_is_retained():
    i = build_chat_interactions(silver(1))["interactions"][0]
    i["messages"][0]["content"] = "Your explanation was helpful. Let's continue."
    c = candidate()
    c["positive_feedback"] = True
    c["evidence"] = [
        {
            "claim": "positive_feedback",
            "message_id": i["current_message_ids"][0],
            "excerpt": "Your explanation was helpful.",
        }
    ]
    assert validate(c, i) == []
    c["evidence"][0]["excerpt"] = "Let's continue."
    assert "ACKNOWLEDGEMENT_IS_NOT_POSITIVE_FEEDBACK" in validate(c, i)


def test_intent_needs_current_user_evidence():
    i = build_chat_interactions(silver(2))["interactions"][1]
    c = candidate()
    c["intent"] = "installation"
    c["evidence"] = [
        {"claim": "intent", "message_id": i["context_message_ids"][0], "excerpt": "synthetic pump"}
    ]
    assert "CURRENT_USER_INTENT_EVIDENCE_REQUIRED" in validate(c, i)
    c["intent"] = "procedure_navigation"
    c["evidence"] = [
        {"claim": "intent", "message_id": i["current_message_ids"][0], "excerpt": "next"}
    ]
    assert validate(c, i) == []


def test_clarification_actors_and_step_scope():
    i = build_chat_interactions(silver(1))["interactions"][0]
    user, assistant = i["messages"]
    user["content"] = "What is a retaining sleeve?"
    assistant["content"] = "Which model do you have?"
    c = candidate()
    for field, message in [
        ("user_clarification_requested", user),
        ("assistant_clarification_requested", assistant),
    ]:
        c[field] = True
        c["evidence"].append(
            dict(claim=field, message_id=message["message_id"], excerpt=message["content"])
        )
    assert validate(c, i) == []
    c["evidence"][1].update(message_id=user["message_id"], excerpt=user["content"])
    assert "ASSISTANT_EVIDENCE_REQUIRED:assistant_clarification_requested" in validate(c, i)
    c = candidate()
    user["content"] = "The sleeve is seated. Done."
    c.update(step_completed=True, resolution_scope="individual_step")
    c["evidence"] = [
        dict(claim="step_completed", message_id=user["message_id"], excerpt=user["content"])
    ]
    assert validate(c, i) == []
    c["resolution_confirmed"] = True
    c["evidence"].append(
        dict(claim="resolution_confirmed", message_id=user["message_id"], excerpt=user["content"])
    )
    assert "OVERALL_RESOLUTION_SCOPE_REQUIRED" in validate(c, i)
    user["content"] = "The entire installation is finished and the leak is resolved."
    c = candidate()
    c.update(resolution_confirmed=True, resolution_scope="overall_goal")
    c["evidence"] = [
        dict(claim="resolution_confirmed", message_id=user["message_id"], excerpt=user["content"])
    ]
    assert validate(c, i) == []


def test_retry_receives_correction_and_preserves_attempts(tmp_path):
    from equiprag_system2.pipelines.llm_enrichment.chat_context import work_claim
    from equiprag_system2.pipelines.llm_enrichment.providers import Response

    class Repair:
        def __init__(self):
            self.inputs = []

        def generate(self, value):
            self.inputs.append(value)
            c = candidate()
            if len(self.inputs) == 1:
                c["topic"] = "unsupported"
            return Response(c)

    state = State(tmp_path / "correction.sqlite")
    ledger = Ledger(state)
    ledger.reconcile(build_chat_interactions(silver(1))["interactions"], {"v": 4})
    provider = Repair()
    assert work_claim(ledger, ledger.claim(3, 180), provider, max_attempts=3) == "RETRYABLE_FAILED"
    state.db.execute("UPDATE requests SET next_attempt=0")
    state.db.commit()
    assert work_claim(ledger, ledger.claim(3, 180), provider, max_attempts=3) == "VALIDATED"
    assert "correction_context" not in provider.inputs[0]
    feedback = provider.inputs[1]["correction_context"]
    assert feedback["validation_errors"] == ["MISSING_CLAIM_EVIDENCE:topic"]
    assert json.loads(feedback["previous_candidate_json"])["topic"] == "unsupported"
    assert provider.inputs[0]["messages"] == provider.inputs[1]["messages"]
    assert (
        state.db.execute(
            "SELECT count(*) FROM snapshots WHERE name LIKE 'candidate_attempt:%'"
        ).fetchone()[0]
        == 2
    )
    state.close()


def test_correction_is_bounded_minimized_and_provider_errors_have_no_fake_evidence():
    from equiprag_system2.pipelines.llm_enrichment.chat_context import corrective_input

    interaction = model_input(build_chat_interactions(silver(1))["interactions"][0])
    value = {
        "candidate": {"topic": "test@example.org password=secret"},
        "validation": ["MISSING_CLAIM_EVIDENCE:topic"],
    }
    output = corrective_input(value, interaction)
    assert "test@example.org" not in str(output)
    assert "password=secret" not in str(output)
    value["candidate"] = {"topic": "x" * 12001}
    assert (
        corrective_input(value, interaction)["correction_context"]["previous_candidate_json"]
        is None
    )
    assert corrective_input({"candidate": None, "validation": None}, interaction) == interaction


def test_schema_contract_matches_runtime_v4():
    root = Path(__file__).resolve().parents[2]
    assert (
        json.loads((root / "pipelines/llm_enrichment/chat_context.schema.json").read_text())
        == Candidate.model_json_schema()
    )


def test_evidence_hygiene():
    i = build_chat_interactions(silver(1))["interactions"][0]
    c = candidate()
    entry = dict(
        claim="equipment", message_id=i["current_message_ids"][0], excerpt="synthetic pump"
    )
    c["evidence"] = [entry]
    assert "EVIDENCE_FOR_NULL_CLAIM:equipment" in validate(c, i)
    c["equipment"] = "synthetic pump"
    c["evidence"] = [entry, entry]
    assert "DUPLICATE_EVIDENCE" in validate(c, i)
    c["evidence"] = [entry] * 33
    assert validate(c, i) == ["INVALID_CANDIDATE_SCHEMA"]
