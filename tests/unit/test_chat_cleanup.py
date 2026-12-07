from copy import deepcopy
from pathlib import Path

from equiprag_system2.pipelines.llm_enrichment.chat_cleanup import (
    clean_and_validate,
    revalidate_payload,
)
from equiprag_system2.pipelines.llm_enrichment.chat_context import LABELS, SIGNALS
from equiprag_system2.pipelines.llm_enrichment.chat_labels import load_aliases


def fixture():
    interaction = {
        "interaction_id": "i",
        "current_message_ids": ["u", "a"],
        "context_message_ids": [],
        "messages": [
            {"message_id": "u", "role": "user", "content": "Synthetic pump"},
            {"message_id": "a", "role": "assistant", "content": "Example"},
        ],
    }
    c = {k: None for k in (*LABELS, *SIGNALS)}
    c.update(
        resolution_scope=None,
        equipment="Synthetic pump",
        evidence=[
            dict(claim="equipment", message_id="u", excerpt="Synthetic pump"),
            dict(claim="equipment", message_id="u", excerpt="Synthetic pump"),
            dict(claim="resolution_confirmed", message_id="u", excerpt="Synthetic pump"),
        ],
    )
    return interaction, c


def test_cleanup_preserves_raw_and_all_claim_values():
    interaction, raw = fixture()
    before = deepcopy(raw)
    cleaned, errors, audit = clean_and_validate(raw, interaction)
    assert errors == [] and raw == before
    assert len(cleaned["evidence"]) == 1
    assert {k: v for k, v in cleaned.items() if k != "evidence"} == {
        k: v for k, v in raw.items() if k != "evidence"
    }
    assert audit["duplicates_removed"] == audit["null_claim_entries_removed"] == 1
    assert clean_and_validate(cleaned, interaction)[0] == cleaned


def test_cleanup_does_not_hide_invalid_populated_claims_or_structure():
    interaction, c = fixture()
    c["evidence"][0]["excerpt"] = "Invented"
    assert "INVALID_SOURCE_EVIDENCE" in clean_and_validate(c, interaction)[1]
    c["follow_up_present"] = True
    assert "MISSING_CLAIM_EVIDENCE:follow_up_present" in clean_and_validate(c, interaction)[1]
    c["unexpected"] = True
    assert clean_and_validate(c, interaction)[1] == ["INVALID_CANDIDATE_SCHEMA"]


def test_bounded_intake_can_remove_repeated_evidence_before_serving_limit():
    interaction, c = fixture()
    c["evidence"] = [c["evidence"][0]] * 40
    assert clean_and_validate(c, interaction)[1] == []
    c["evidence"] *= 10
    assert clean_and_validate(c, interaction)[1] == ["INVALID_CANDIDATE_SCHEMA"]


def test_revalidation_preserves_attempts_audit_and_is_idempotent():
    interaction, raw = fixture()
    aliases = load_aliases(Path(__file__).resolve().parents[2])
    value = dict(
        input=interaction,
        candidate=raw,
        attempts=2,
        status="RETRYABLE_FAILED",
        validation=["DUPLICATE_EVIDENCE"],
        error="CANDIDATE_VALIDATION_FAILED",
    )
    updated = revalidate_payload(value, aliases)
    assert updated["status"] == "VALIDATED" and updated["attempts"] == 2
    assert updated["candidate"] == raw and value["status"] == "RETRYABLE_FAILED"
    assert updated["revalidation_history"][0]["previous_validation"] == ["DUPLICATE_EVIDENCE"]
    assert revalidate_payload(updated, aliases) is None
    for status in ("PROCESSING", "SUPERSEDED", "PENDING"):
        assert revalidate_payload({**value, "status": status}, aliases) is None
    assert revalidate_payload({**value, "candidate": None}, aliases) is None
