"""Strict contextual signals, evidence validation and bounded fenced execution."""

import json
import re
import time
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from equiprag_system2.pipelines.llm_enrichment.chat_labels import normalize_labels
from equiprag_system2.pipelines.llm_enrichment.providers import ProviderError, Response, minimize

SIGNALS = (
    "positive_feedback",
    "negative_feedback",
    "resolution_confirmed",
    "user_correction",
    "repeated_unmet_request",
    "user_clarification_requested",
    "assistant_clarification_requested",
    "step_completed",
    "follow_up_present",
)
LABELS = ("topic", "intent", "equipment", "reported_symptom")


class Evidence(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    claim: Literal[
        "topic",
        "intent",
        "equipment",
        "reported_symptom",
        "positive_feedback",
        "negative_feedback",
        "resolution_confirmed",
        "user_correction",
        "repeated_unmet_request",
        "user_clarification_requested",
        "assistant_clarification_requested",
        "step_completed",
        "follow_up_present",
    ]
    message_id: str = Field(min_length=1)
    excerpt: str = Field(min_length=1)


class Candidate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    topic: str | None
    intent: (
        Literal[
            "installation",
            "troubleshooting",
            "operational_guidance",
            "information_request",
            "procedure_navigation",
            "other",
        ]
        | None
    )
    equipment: str | None
    reported_symptom: str | None
    positive_feedback: bool | None
    negative_feedback: bool | None
    resolution_confirmed: bool | None
    user_correction: bool | None
    repeated_unmet_request: bool | None
    user_clarification_requested: bool | None
    assistant_clarification_requested: bool | None
    step_completed: bool | None
    resolution_scope: Literal["individual_step", "overall_goal"] | None
    follow_up_present: bool | None
    evidence: list[Evidence] = Field(max_length=32)


def acknowledgement_only(text: str) -> bool:
    """Conservative English POC guard, not a general sentiment classifier.

    Match complete acknowledgement/navigation excerpts only. Other text is left to
    the evidence-backed model; never rewrite its candidate silently.
    """
    text = re.sub(r"[^\w\s']", " ", text.casefold().replace("’", "'"))
    text = " ".join(text.split())
    acknowledgement = r"(?:yes|yeah|yep|ok|okay|sure|thanks|thank you|great|ready|done)"
    navigation = (
        r"(?:let's|let us|please) (?:start|begin|continue|proceed)"
        r"(?: with (?:phase|step) (?:one|two|three|four|five|[0-9]+))?"
        r"|what's next|what is next|next(?: step)?"
    )
    return bool(
        text and re.fullmatch(r"(?:(?:" + acknowledgement + "|" + navigation + r")(?: |$))+", text)
    )


def validate(candidate: dict, interaction: dict) -> list[str]:
    try:
        parsed = Candidate.model_validate(candidate).model_dump()
    except ValidationError:
        return ["INVALID_CANDIDATE_SCHEMA"]
    messages = {m["message_id"]: m for m in interaction["messages"]}
    current = set(interaction["current_message_ids"])
    evidence: dict = {}
    errors = set()
    seen = set()
    for item in parsed["evidence"]:
        identity = (item["claim"], item["message_id"], item["excerpt"])
        if identity in seen:
            errors.add("DUPLICATE_EVIDENCE")
        seen.add(identity)
        if parsed[item["claim"]] is None:
            errors.add("EVIDENCE_FOR_NULL_CLAIM:" + item["claim"])
        message = messages.get(item["message_id"])
        if not message or item["excerpt"] not in message["content"]:
            errors.add("INVALID_SOURCE_EVIDENCE")
            continue
        evidence.setdefault(item["claim"], []).append((item, message))
    if parsed["resolution_confirmed"] is True and parsed["resolution_scope"] != "overall_goal":
        errors.add("OVERALL_RESOLUTION_SCOPE_REQUIRED")
    for field in (*LABELS, *SIGNALS):
        value = parsed[field]
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            errors.add("EMPTY_LABEL")
        refs = evidence.get(field, [])
        if not refs:
            errors.add("MISSING_CLAIM_EVIDENCE:" + field)
        if field == "intent" and not any(
            e["message_id"] in current and m["role"] == "user" for e, m in refs
        ):
            errors.add("CURRENT_USER_INTENT_EVIDENCE_REQUIRED")
        if field == "positive_feedback" and value is True:
            user_refs = [
                (e, m) for e, m in refs if e["message_id"] in current and m["role"] == "user"
            ]
            if user_refs and all(
                acknowledgement_only(e["excerpt"]) or acknowledgement_only(m["content"])
                for e, m in user_refs
            ):
                errors.add("ACKNOWLEDGEMENT_IS_NOT_POSITIVE_FEEDBACK")
        if field in SIGNALS:
            # Signals concern THIS turn, not an earlier success copied onto all later turns.
            current_refs = [(e, m) for e, m in refs if e["message_id"] in current]
            if not current_refs:
                errors.add("MISSING_CURRENT_TURN_EVIDENCE:" + field)
            if field in (
                "positive_feedback",
                "negative_feedback",
                "resolution_confirmed",
                "user_clarification_requested",
                "step_completed",
                "user_correction",
                "repeated_unmet_request",
                "follow_up_present",
            ) and not any(m["role"] == "user" for _, m in current_refs):
                errors.add("USER_EVIDENCE_REQUIRED:" + field)
            if field == "assistant_clarification_requested" and not any(
                m["role"] == "assistant" for _, m in current_refs
            ):
                errors.add("ASSISTANT_EVIDENCE_REQUIRED:" + field)
            if (
                field == "repeated_unmet_request"
                and value is True
                and len({e["message_id"] for e, m in refs if m["role"] == "user"}) < 2
            ):
                errors.add("REPEATED_REQUEST_REQUIRES_TWO_USER_MESSAGES")
            if field == "follow_up_present" and value is True:
                context = set(interaction.get("context_message_ids", []))
                if not any(e["message_id"] in context for e, _ in refs):
                    errors.add("FOLLOW_UP_REQUIRES_PRECEDING_CONTEXT_EVIDENCE")
    return sorted(errors)


class MockChatProvider:
    """Explicit mock: no semantic outcome claims; only quotes literal synthetic equipment."""

    def __init__(self):
        self.calls = 0

    def generate(self, interaction):
        self.calls += 1
        result: dict = {name: None for name in (*LABELS, *SIGNALS)}
        result["resolution_scope"] = None
        result["evidence"] = []
        for m in interaction["messages"]:
            if m["role"] == "user" and "synthetic pump" in m["content"]:
                result["equipment"] = "synthetic pump"
                result["evidence"] = [
                    {
                        "claim": "equipment",
                        "message_id": m["message_id"],
                        "excerpt": "synthetic pump",
                    }
                ]
                break
        return Response(result)


def model_input(interaction: dict) -> dict:
    return {
        **minimize(interaction),
        "current_message_ids": interaction["current_message_ids"],
        "context_message_ids": interaction["context_message_ids"],
    }


def corrective_input(value: dict, interaction: dict) -> dict:
    """Bound retry context; never use previous model output as source evidence."""
    candidate, errors = value.get("candidate"), value.get("validation")
    if isinstance(candidate, str):
        candidate = json.loads(candidate)
    if isinstance(errors, str):
        errors = json.loads(errors)
    if not candidate or not errors:
        return interaction
    serialized = json.dumps(candidate, ensure_ascii=False)
    # Reuse source minimization on generated text, which may echo sensitive data.
    sanitized = minimize(
        {
            "interaction_id": "retry",
            "messages": [{"message_id": "retry", "role": "assistant", "content": serialized}],
        }
    )["messages"][0]["content"]
    feedback = {
        "validation_errors": errors[:32],
        "previous_candidate_json": sanitized if len(sanitized) <= 12000 else None,
    }
    return {**interaction, "correction_context": feedback}


def work_claim(
    ledger,
    claim: dict,
    provider,
    *,
    max_attempts: int,
    cloud: bool = False,
    aliases: dict | None = None,
) -> str:
    value = claim["payload"] if cloud else claim
    interaction = model_input(value["input"])
    failure_diagnostics = None
    cleanup_result = None
    try:
        response = provider.generate(corrective_input(value, interaction))
        from equiprag_system2.pipelines.llm_enrichment.chat_cleanup import clean_and_validate

        cleaned, errors, audit = clean_and_validate(response.candidate, interaction)
        cleanup_result = {"cleaned_candidate": cleaned, "cleanup": audit, "errors": errors}
        status = (
            "VALIDATED"
            if not errors
            else "RETRYABLE_FAILED"
            if value["attempts"] < max_attempts
            else "VALIDATION_FAILED"
        )
        kwargs = {
            "candidate": response.candidate,
            "errors": errors,
            "error": "CANDIDATE_VALIDATION_FAILED" if errors else None,
            "delay": min(60, 2 ** value["attempts"]) if errors else 0,
        }
        if cloud:
            value.update(cleaned_candidate=cleaned, cleanup=audit)
            value["normalized_labels"] = (
                normalize_labels(cleaned, aliases)
                if not errors and aliases and cleaned is not None
                else None
            )
            value.setdefault("candidate_attempts", []).append(
                {
                    "attempt": value["attempts"],
                    "candidate": response.candidate,
                    "errors": errors,
                    "usage": response.usage,
                    "provider_request_id": response.request_id,
                }
            )
    except ProviderError as error:
        failure_diagnostics = {
            "attempt": value["attempts"],
            "error": error.category,
            **error.diagnostics,
        }
        if cloud:
            value.setdefault("provider_failures", []).append(failure_diagnostics)
        status = (
            "RETRYABLE_FAILED"
            if error.retryable and value["attempts"] < max_attempts
            else "PERMANENT_FAILED"
        )
        kwargs = {"error": error.category, "delay": min(60, 2 ** value["attempts"])}
    if not ledger.finish(claim, status, **kwargs):
        return "STALE_CLAIM"
    if not cloud and cleanup_result is not None:
        with ledger.state.db:
            ledger.state.put("cleaned_candidate:" + claim["key"], cleanup_result)
    if not cloud and failure_diagnostics is not None:
        with ledger.state.db:
            ledger.state.put(
                "provider_failure:" + claim["key"] + ":" + str(value["attempts"]),
                failure_diagnostics,
            )
    return status


def run_local(ledger, interactions, provenance, provider, max_calls=3, max_attempts=3):
    ledger.reconcile(interactions, provenance)
    statuses = []
    for _ in range(max_calls):
        claim = ledger.claim(max_attempts, 180)
        if claim is None:
            break
        statuses.append(work_claim(ledger, claim, provider, max_attempts=max_attempts))
        time.sleep(0.01)
    return statuses
