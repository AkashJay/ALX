"""Deterministic current observations from chat snapshots, without invented revisions."""

from collections import defaultdict
from typing import Any

from equiprag_system2.common.state import digest
from equiprag_system2.contracts.events import utc_timestamp
from equiprag_system2.pipelines.conversation_ingestion.chat_adapter import ADAPTER_VERSION


def canonicalize_chat(receipts: list[dict]) -> dict[str, Any]:
    groups: dict[str, list[dict]] = defaultdict(list)
    rejected = []
    for receipt in receipts:
        parsed = receipt["adapted"]
        if parsed.get("reason") or parsed.get("adapter_version") != ADAPTER_VERSION:
            rejected.append(
                {
                    "message_key": None,
                    "conversation_key": None,
                    "reason": parsed.get("reason") or "UNSUPPORTED_ADAPTER",
                    "source_filename": receipt.get("source_filename"),
                }
            )
            continue
        message = parsed.get("message")
        if not isinstance(message, dict) or not isinstance(message.get("source_payload"), dict):
            raise ValueError("INVALID_BRONZE_ADAPTER_RESULT")
        if digest(message["source_payload"]) != message["payload_hash"]:
            raise ValueError("BRONZE_PAYLOAD_HASH_MISMATCH")
        groups[message["message_key"]].append(receipt)
    messages, conflicts = [], []
    for key, observations in sorted(groups.items()):
        variants = {r["adapted"]["message"]["payload_hash"] for r in observations}
        first = observations[0]["adapted"]["message"]
        if len(variants) != 1:
            conflicts.append(
                {
                    "message_key": key,
                    "conversation_key": first["conversation_key"],
                    "reason": "CONFLICTING_SNAPSHOT_PAYLOADS",
                    "variant_count": len(variants),
                    "payload_hashes": sorted(variants),
                    "source_files": sorted({r["source_filename"] for r in observations}),
                }
            )
            continue
        p = first["source_payload"]
        messages.append(
            {
                **{
                    k: first[k]
                    for k in (
                        "conversation_key",
                        "message_key",
                        "turn_key",
                        "project_id",
                        "session_id",
                        "message_id",
                        "sequence_no",
                        "turn_index",
                        "role",
                        "payload_hash",
                    )
                },
                "created_at": utc_timestamp(first["created_at"]).isoformat(),
                "content": p["content"],
                "content_chars": len(p["content"]),
                "input_mode": p.get("input_mode"),
                "response_latency_ms": p.get("response_latency_ms"),
                "first_speech_ms": p.get("first_speech_ms"),
                "export_streams": sorted(
                    {r["adapted"]["message"]["export_stream"] for r in observations}
                ),
                "source_files": sorted({r["source_filename"] for r in observations}),
                "observation_count": len(observations),
                "warnings": sorted(
                    {w for r in observations for w in r["adapted"].get("warnings", [])}
                ),
                "source_payload": p,
            }
        )
    by_session: dict[str, list[dict]] = defaultdict(list)
    for m in messages:
        by_session[m["conversation_key"]].append(m)
    # Include a session whose every message is conflicted, with no invented activity span.
    for conflict in conflicts:
        by_session.setdefault(conflict["conversation_key"], [])
    conversations, issues, references, tools, images, procedures = [], [], [], [], [], []
    for cid, members in sorted(by_session.items()):
        members.sort(key=lambda m: (m["sequence_no"], m["message_key"]))
        if len({m["sequence_no"] for m in members}) != len(members):
            issues.append({"conversation_key": cid, "reason": "AMBIGUOUS_MESSAGE_ORDER"})
        if any(
            utc_timestamp(a["created_at"]) > utc_timestamp(b["created_at"])
            for a, b in zip(members, members[1:])
        ):
            issues.append({"conversation_key": cid, "reason": "NONMONOTONIC_MESSAGE_TIME"})
        if members and (
            min(m["sequence_no"] for m in members) != 1
            or max(m["sequence_no"] for m in members) != len({m["sequence_no"] for m in members})
        ):
            issues.append({"conversation_key": cid, "reason": "OBSERVED_SEQUENCE_GAP"})
        source = next(
            r["adapted"]["message"]
            for rs in groups.values()
            for r in rs
            if r["adapted"]["message"]["conversation_key"] == cid
        )
        times = sorted(utc_timestamp(m["created_at"]) for m in members)
        conversations.append(
            {
                "conversation_key": cid,
                "project_id": source["project_id"],
                "session_id": source["session_id"],
                "message_count": len(members),
                "user_message_count": sum(m["role"] == "user" for m in members),
                "assistant_message_count": sum(m["role"] == "assistant" for m in members),
                "observed_turn_count": len({m["turn_key"] for m in members}),
                "first_observed_at": times[0].isoformat() if times else None,
                "last_observed_at": times[-1].isoformat() if times else None,
                "observed_duration_seconds": (times[-1] - times[0]).total_seconds()
                if times
                else None,
                "conflicted_message_count": sum(c["conversation_key"] == cid for c in conflicts),
                "export_streams": sorted({s for m in members for s in m["export_streams"]}),
                "input_modes": sorted(
                    {m["input_mode"] for m in members if m["input_mode"] is not None}
                ),
            }
        )
    for m in messages:
        p, key = m["source_payload"], m["message_key"]
        for kind in ("citations", "source_refs"):
            for ordinal, ref in enumerate(p.get(kind) or []):
                references.append(
                    {
                        "reference_key": digest([key, kind, ordinal]),
                        "message_key": key,
                        "reference_kind": kind,
                        "ordinal": ordinal,
                        "payload": ref,
                    }
                )
        for tool in sorted(set(p.get("tools_used") or [])):
            tools.append({"tool_key": digest([key, tool]), "message_key": key, "tool_name": tool})
        for ordinal, image in enumerate(p.get("images") or []):
            images.append(
                {
                    "image_key": digest([key, ordinal]),
                    "message_key": key,
                    "ordinal": ordinal,
                    "payload": image,
                }
            )
        if p.get("procedure") is not None:
            procedures.append({"message_key": key, "payload": p["procedure"]})
    messages.sort(key=lambda m: m["message_key"])
    for rows in (rejected, issues):
        rows.sort(key=digest)
    result: dict[str, Any] = {
        "conversations": conversations,
        "messages": messages,
        "references": references,
        "tools": tools,
        "images": images,
        "procedures": procedures,
        "conflicts": conflicts,
        "rejected": rejected,
        "issues": issues,
    }
    result["metrics"] = {
        "receipt_count": len(receipts),
        "rejected_receipt_count": len(rejected),
        "accepted_observation_count": sum(len(rs) for rs in groups.values()),
        "distinct_source_message_count": len(groups),
        "canonical_message_count": len(messages),
        "conflicted_message_count": len(conflicts),
        "conversation_count": len(conversations),
    }
    if len(messages) + len(conflicts) != len(groups):
        raise ValueError("SILVER_RECONCILIATION_FAILED")
    return result
