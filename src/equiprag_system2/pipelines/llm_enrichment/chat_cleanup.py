"""Auditable evidence-only projection; no model calls or semantic rewriting."""

from copy import deepcopy

from pydantic import Field, ValidationError

from equiprag_system2.common.state import digest
from equiprag_system2.pipelines.llm_enrichment.chat_context import (
    Candidate,
    Evidence,
    model_input,
    validate,
)
from equiprag_system2.pipelines.llm_enrichment.chat_labels import normalize_labels

REVISION = "chat-evidence-cleanup-v1"


class IntakeCandidate(Candidate):
    # Bound the original response before deduplicating; never truncate unique claims.
    evidence: list[Evidence] = Field(max_length=256)


def clean_and_validate(raw: dict, interaction: dict) -> tuple[dict | None, list[str], dict]:
    audit: dict = {
        "revision": REVISION,
        "raw_hash": digest(raw),
        "duplicates_removed": 0,
        "null_claim_entries_removed": 0,
    }
    try:
        cleaned = IntakeCandidate.model_validate(raw).model_dump()
    except ValidationError:
        return None, ["INVALID_CANDIDATE_SCHEMA"], audit
    evidence = []
    seen = set()
    for item in cleaned["evidence"]:
        if cleaned[item["claim"]] is None:
            audit["null_claim_entries_removed"] += 1
            continue
        key = (item["claim"], item["message_id"], item["excerpt"])
        if key in seen:
            audit["duplicates_removed"] += 1
            continue
        seen.add(key)
        evidence.append(item)
    cleaned["evidence"] = evidence
    return cleaned, validate(cleaned, interaction), audit


def revalidate_payload(value: dict, aliases: dict) -> dict | None:
    """Return a new audited payload, or None for an unsafe/inapplicable/no-op row."""
    if value["status"] not in (
        "VALIDATED",
        "RETRYABLE_FAILED",
        "VALIDATION_FAILED",
        "PERMANENT_FAILED",
    ) or not isinstance(value.get("candidate"), dict):
        return None
    raw = value["candidate"]
    previous = value.get("cleanup", {})
    if previous.get("revision") == REVISION and previous.get("raw_hash") == digest(raw):
        return None
    cleaned, errors, audit = clean_and_validate(raw, model_input(value["input"]))
    result = deepcopy(value)
    result.setdefault("revalidation_history", []).append(
        {
            "previous_status": value["status"],
            "previous_validation": value.get("validation"),
            "previous_error": value.get("error"),
            "cleanup": audit,
            "errors": errors,
        }
    )
    result.update(
        cleanup=audit,
        cleaned_candidate=cleaned,
        validation=errors,
        normalized_labels=normalize_labels(cleaned, aliases)
        if not errors and cleaned is not None
        else None,
    )
    if not errors:
        result.update(status="VALIDATED", error=None)
    elif value["status"] == "VALIDATED":
        result.update(status="VALIDATION_FAILED", error="CANDIDATE_VALIDATION_FAILED")
    result.setdefault("history", []).append({"status": result["status"], "reason": REVISION})
    return result
