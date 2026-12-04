"""Observed turns and bounded, past-only contextual inputs for actual chat exports."""

from collections import defaultdict

from equiprag_system2.common.state import digest
from equiprag_system2.contracts.events import utc_timestamp


def build_chat_interactions(silver: dict, context_turns: int = 3, max_chars: int = 24000) -> dict:
    if not 0 <= context_turns <= 20 or max_chars < 1:
        raise ValueError("INVALID_CONTEXT_LIMITS")
    groups: dict = defaultdict(list)
    for m in silver["messages"]:
        groups[m["conversation_key"]].append(m)
    blocked = {c["conversation_key"] for c in silver["conflicts"]}
    blocked |= {i["conversation_key"] for i in silver["issues"]}
    observations: list[dict] = []
    eligible: list[dict] = []
    bridge: list[dict] = []
    for cid, messages in sorted(groups.items()):
        messages.sort(key=lambda m: (m["sequence_no"], m["message_key"]))
        seen, last = set(), None
        for m in messages:
            if m["turn_key"] != last and m["turn_key"] in seen:
                blocked.add(cid)
            seen.add(m["turn_key"])
            last = m["turn_key"]
        turns: dict = defaultdict(list)
        for m in messages:
            turns[m["turn_key"]].append(m)
        history: list[list[dict]] = []
        for turn_key, members in turns.items():
            iid = digest(["chat-turn-v1", cid, turn_key])
            roles = [m["role"] for m in members]
            status = (
                "COMPLETE"
                if roles == ["user", "assistant"]
                else "INCOMPLETE"
                if roles == ["user"]
                else "INVALID"
            )
            reasons = []
            if cid in blocked:
                reasons.append("CONVERSATION_SOURCE_ISSUES")
            if status != "COMPLETE":
                reasons.append("UNPAIRED_OR_COMPLEX_TURN")
            latency = None
            if status == "COMPLETE":
                latency = (
                    utc_timestamp(members[1]["created_at"])
                    - utc_timestamp(members[0]["created_at"])
                ).total_seconds() * 1000
                if latency < 0:
                    reasons.append("NEGATIVE_LATENCY")
                    latency = None
            current = [
                {"message_id": m["message_key"], "role": m["role"], "content": m["content"]}
                for m in members
            ]
            context: list[dict] = []
            used = sum(len(m["content"]) for m in current)
            if used > max_chars:
                reasons.append("CURRENT_TURN_EXCEEDS_CONTEXT_BUDGET")
            else:
                for past in reversed(history[-context_turns:] if context_turns else []):
                    n = sum(len(m["content"]) for m in past)
                    if used + n > max_chars:
                        break
                    context = past + context
                    used += n
            data = {
                "interaction_id": iid,
                "conversation_key": cid,
                "turn_key": turn_key,
                "turn_index": members[0]["turn_index"],
                "created_at": members[0]["created_at"],
                "status": status,
                "eligible": not reasons,
                "reasons": reasons,
                "response_latency_ms": latency,
                "current_message_ids": [m["message_id"] for m in current],
                "context_message_ids": [m["message_id"] for m in context],
            }
            source_hash = digest(
                {
                    "current": current,
                    "context": context,
                    "context_turns": context_turns,
                    "max_chars": max_chars,
                    "policy": "past-only-v1",
                }
            )
            data["source_content_hash"] = source_hash
            observations.append(data)
            bridge.extend(
                {"interaction_id": iid, "message_key": m["message_key"], "ordinal": j}
                for j, m in enumerate(members)
            )
            if not reasons:
                eligible.append({**data, "messages": context + current})
            history.append(current)
    return {
        "observations": observations,
        "interactions": eligible,
        "bridge": bridge,
        "metrics": {
            "observed_turns": len(observations),
            "eligible_turns": len(eligible),
            "excluded_turns": len(observations) - len(eligible),
        },
    }
