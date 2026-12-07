"""Pure, bounded actual-chat constellation. No transcript/evidence content in Gold."""

import json
from collections import defaultdict
from datetime import date

from equiprag_system2.common.state import digest
from equiprag_system2.pipelines.llm_enrichment.chat_cleanup import clean_and_validate
from equiprag_system2.pipelines.llm_enrichment.chat_context import SIGNALS, model_input
from equiprag_system2.pipelines.llm_enrichment.chat_labels import normalize_labels

REVISION = "chat-gold-v1"


def unique(rows, key):
    result = {r[key]: r for r in rows}
    if len(result) != len(rows):
        raise ValueError("GOLD_DUPLICATE_KEY:" + key)
    return result


def payload(row, field="payload"):
    return row[field] if field in row else json.loads(row[field + "_json"])


def dimension_key(kind, value):
    return digest([kind, value]) if value is not None else None


def source_state(p, key):
    return "ABSENT" if key not in p else "NULL" if p[key] is None else "PRESENT"


def build(silver: dict, episode: dict, requests: list[dict], aliases: dict) -> dict:
    conversations = unique(silver["conversations"], "conversation_key")
    messages = unique(silver["messages"], "message_key")
    observations = unique(episode["observations"], "interaction_id")
    ledger = unique(requests, "key")
    inputs = unique(episode["interactions"], "interaction_id")
    result: dict = defaultdict(list)
    dimensions: dict = defaultdict(dict)

    def dim(kind, value):
        key = dimension_key(kind, value)
        if key is not None:
            dimensions[kind][key] = {kind + "_key": key, "label": value}
        return key

    def common(cid, timestamp):
        if cid not in conversations:
            raise ValueError("GOLD_CONVERSATION_FOREIGN_KEY")
        return {
            "conversation_key": cid,
            "project_key": dim("project", conversations[cid]["project_id"]),
            "date_key": timestamp[:10] if timestamp else None,
        }

    for c in conversations.values():
        actual = [m for m in messages.values() if m["conversation_key"] == c["conversation_key"]]
        if len(actual) != c["message_count"]:
            raise ValueError("GOLD_CONVERSATION_COUNT_MISMATCH")
        result["fact_conversation"].append(
            {
                **common(c["conversation_key"], c["first_observed_at"]),
                **{
                    k: c[k]
                    for k in (
                        "message_count",
                        "user_message_count",
                        "assistant_message_count",
                        "observed_turn_count",
                        "first_observed_at",
                        "last_observed_at",
                        "observed_duration_seconds",
                        "conflicted_message_count",
                    )
                },
            }
        )

    for m in messages.values():
        p = payload(m, "source_payload")
        result["fact_message"].append(
            {
                **common(m["conversation_key"], m["created_at"]),
                **{
                    k: m[k]
                    for k in ("message_key", "turn_key", "role", "created_at", "content_chars")
                },
                "input_mode_key": dim("input_mode", m["input_mode"]),
                "first_speech_ms": m.get("first_speech_ms"),
                **{
                    k + "_state": source_state(p, k)
                    for k in ("citations", "source_refs", "tools_used", "images")
                },
                "has_citations": bool(p.get("citations")),
                "has_source_refs": bool(p.get("source_refs")),
                "has_tools": bool(p.get("tools_used")),
                "has_images": bool(p.get("images")),
                "source_match": p.get("source_match")
                if isinstance(p.get("source_match"), str)
                else None,
            }
        )
        for stream in m["export_streams"]:
            result["bridge_message_stream"].append(
                {"message_key": m["message_key"], "export_stream_key": dim("export_stream", stream)}
            )

    for o in observations.values():
        r = ledger.get(o.get("request_key"))
        if o["eligible"] and r is None:
            raise ValueError("GOLD_MISSING_CURRENT_REQUEST")
        if r and (
            r["input"]["source_content_hash"] != o["source_content_hash"]
            or r["input"]["interaction_id"] != o["interaction_id"]
            or r["provenance"] != episode["provenance"]
            or r["status"] == "SUPERSEDED"
        ):
            raise ValueError("GOLD_STALE_REQUEST")
        base = {
            **common(o["conversation_key"], o["created_at"]),
            **{
                k: o[k]
                for k in (
                    "interaction_id",
                    "turn_index",
                    "created_at",
                    "eligible",
                    "status",
                    "source_content_hash",
                    "reasons",
                )
            },
            "request_key": o.get("request_key"),
            "response_latency_seconds": o["response_latency_ms"] / 1000
            if o["response_latency_ms"] is not None
            else None,
            "enrichment_status": r["status"] if r else "EXCLUDED",
        }
        if base["response_latency_seconds"] is not None and base["response_latency_seconds"] < 0:
            raise ValueError("GOLD_NEGATIVE_LATENCY")
        result["fact_interaction_observation"].append(base)
        if r is None or r["status"] != "VALIDATED":
            continue
        cleaned, errors, audit = clean_and_validate(
            r["candidate"], model_input(inputs[o["interaction_id"]])
        )
        if errors or cleaned is None or r.get("validation") != []:
            raise ValueError("GOLD_INVALID_VALIDATED_CANDIDATE")
        labels = normalize_labels(cleaned, aliases)
        result["fact_interaction"].append(
            {
                **{
                    k: base[k]
                    for k in (
                        "interaction_id",
                        "conversation_key",
                        "project_key",
                        "date_key",
                        "request_key",
                        "source_content_hash",
                    )
                },
                **{
                    k + "_key": dim(k, labels[k]["canonical"] if k in labels else cleaned[k])
                    for k in ("equipment", "topic", "intent")
                },
                **{k: cleaned[k] for k in SIGNALS},
                "resolution_scope": cleaned["resolution_scope"],
                "reported_symptom": cleaned["reported_symptom"],
                "topic_mapped": labels["topic"]["mapped"],
                "equipment_mapped": labels["equipment"]["mapped"],
                "validation_revision": audit["revision"],
                "model": r["provenance"]["model"],
                "model_revision": r["provenance"]["model_revision"],
                "policy_revision": r["provenance"]["policy_revision"],
            }
        )

    seen_members = set()
    for b in episode["bridge"]:
        if b["interaction_id"] not in observations or b["message_key"] not in messages:
            raise ValueError("GOLD_BRIDGE_FOREIGN_KEY")
        if (
            messages[b["message_key"]]["conversation_key"]
            != observations[b["interaction_id"]]["conversation_key"]
        ):
            raise ValueError("GOLD_BRIDGE_CONVERSATION_MISMATCH")
        if b["message_key"] in seen_members:
            raise ValueError("GOLD_BRIDGE_DUPLICATE_MEMBERSHIP")
        seen_members.add(b["message_key"])
        result["bridge_interaction_message"].append(dict(b))
    if seen_members != set(messages):
        raise ValueError("GOLD_BRIDGE_COUNT_MISMATCH")

    # Document IDs are project-scoped; only allowlisted descriptive fields, never URLs/raw snippets.
    docs: dict = {}
    reference_rows = {}
    for ref in silver["references"]:
        if ref["message_key"] not in messages:
            raise ValueError("GOLD_REFERENCE_FOREIGN_KEY")
        m = messages[ref["message_key"]]
        p = payload(ref)
        p = p if isinstance(p, dict) else {}
        identity = p.get("doc_id") or p.get("filename")
        dk = (
            dimension_key("document", [m["project_id"], identity]) if identity is not None else None
        )
        if dk:
            doc = {
                "document_key": dk,
                "project_key": dim("project", m["project_id"]),
                "document_id": p.get("doc_id"),
                "filename": p.get("filename"),
            }
            # Deterministic display label if the producer uses filename aliases.
            if dk not in docs or digest(doc) < digest(docs[dk]):
                docs[dk] = doc
        row = {
            "message_key": m["message_key"],
            "document_key": dk,
            "reference_kind": ref["reference_kind"],
            "record_id": p.get("record_id"),
            "page": str(p["page"]) if p.get("page") is not None else None,
            "section": p.get("section"),
            "match_type": p.get("match"),
        }
        row["reference_key"] = digest(row)
        reference_rows[row["reference_key"]] = row
    result["dim_document"] = list(docs.values())
    result["bridge_message_document"] = list(reference_rows.values())
    for t, key in (("tools", "tool_key"), ("images", "image_key")):
        for item in silver[t]:
            if item["message_key"] not in messages:
                raise ValueError("GOLD_CHILD_FOREIGN_KEY")
            row = {"message_key": item["message_key"], key: item[key]}
            if t == "tools":
                row["tool_name"] = item["tool_name"]
            result["bridge_message_" + t[:-1]].append(row)
    for proc in silver["procedures"]:
        if proc["message_key"] not in messages:
            raise ValueError("GOLD_PROCEDURE_FOREIGN_KEY")
        p = payload(proc)
        p = p if isinstance(p, dict) else {}
        m = messages[proc["message_key"]]
        result["fact_procedure_observation"].append(
            {
                **common(m["conversation_key"], m["created_at"]),
                "message_key": m["message_key"],
                "procedure_key": dimension_key(
                    "procedure", [m["conversation_key"], p["procedure_id"]]
                )
                if p.get("procedure_id")
                else None,
                **{
                    k: p.get(k)
                    for k in ("phase_number", "phase_step_number", "total_steps", "is_terminal")
                },
            }
        )
    for kind, entries in dimensions.items():
        result["dim_" + kind] = list(entries.values())
    dates = {
        r["date_key"]
        for k, rows in list(result.items())
        if k.startswith("fact_")
        for r in rows
        if r.get("date_key")
    }
    result["dim_date"] = [
        {
            "date_key": d,
            "year": date.fromisoformat(d).year,
            "month": date.fromisoformat(d).month,
            "day": date.fromisoformat(d).day,
        }
        for d in sorted(dates)
    ]
    # Each row-level table has deterministic order; no ingestion timestamps affect replay identity.
    for name in result:
        result[name].sort(key=digest)
    return dict(result)
