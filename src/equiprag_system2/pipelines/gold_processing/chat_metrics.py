"""Fanout-free POC KPI snapshots; each scope recomputes from fact grains."""

from collections import Counter

from equiprag_system2.pipelines.llm_enrichment.chat_context import SIGNALS


def rate(n, d):
    return n / d if d else None


def percentile(values, fraction):
    ordered = sorted(v for v in values if v is not None)
    if not ordered:
        return None
    position = (len(ordered) - 1) * fraction
    lo = int(position)
    hi = min(lo + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (position - lo)


def metrics(gold: dict, silver_metrics: dict) -> dict:
    out: dict = {
        n: []
        for n in (
            "kpi_overview",
            "kpi_response_experience",
            "kpi_signals",
            "kpi_user_needs",
            "kpi_documentation",
            "kpi_document_usage",
            "kpi_procedures",
            "kpi_pipeline",
        )
    }
    all_facts = [r for name, rows in gold.items() if name.startswith("fact_") for r in rows]
    scopes = {("ALL", None, None)}
    for r in all_facts:
        scopes.update(
            {
                ("PROJECT", r["project_key"], None),
                ("DATE", None, r["date_key"]),
                ("PROJECT_DATE", r["project_key"], r["date_key"]),
            }
        )
    for scope, project, day in sorted(scopes, key=str):
        base = {"scope": scope, "project_key": project, "date_key": day}

        def selected(table):
            return [
                r
                for r in gold.get(table, [])
                if (scope not in ("PROJECT", "PROJECT_DATE") or r["project_key"] == project)
                and (scope not in ("DATE", "PROJECT_DATE") or r["date_key"] == day)
            ]

        cs, ms, os, fs, ps = (
            selected(t)
            for t in (
                "fact_conversation",
                "fact_message",
                "fact_interaction_observation",
                "fact_interaction",
                "fact_procedure_observation",
            )
        )
        active = {r["conversation_key"] for r in ms}
        valid = len(fs)
        out["kpi_overview"].append(
            {
                **base,
                "cohort_conversations": len(cs),
                "active_conversations": len(active),
                "message_count": len(ms),
                "user_message_count": sum(m["role"] == "user" for m in ms),
                "assistant_message_count": sum(m["role"] == "assistant" for m in ms),
                "observed_turns": len(os),
                "validated_turns": valid,
                "unvalidated_turns": len(os) - valid,
                "enrichment_coverage": rate(valid, len(os)),
            }
        )
        latencies = [
            r["response_latency_seconds"] for r in os if r["response_latency_seconds"] is not None
        ]
        out["kpi_response_experience"].append(
            {
                **base,
                "observed_turns": len(os),
                "timed_turns": len(latencies),
                "unknown_timing_turns": len(os) - len(latencies),
                "timing_coverage": rate(len(latencies), len(os)),
                "median_response_seconds": percentile(latencies, 0.5),
                "p95_response_seconds": percentile(latencies, 0.95),
                "max_response_seconds": max(latencies) if latencies else None,
                "incomplete_turns": sum(r["status"] == "INCOMPLETE" for r in os),
                "invalid_turns": sum(r["status"] == "INVALID" for r in os),
            }
        )
        for signal in SIGNALS:
            yes = sum(f[signal] is True for f in fs)
            no = sum(f[signal] is False for f in fs)
            out["kpi_signals"].append(
                {
                    **base,
                    "signal": signal,
                    "true_count": yes,
                    "false_count": no,
                    "assessed_count": yes + no,
                    "unknown_validated_count": valid - yes - no,
                    "unvalidated_count": len(os) - valid,
                    "observed_turns": len(os),
                    "true_rate_among_assessed": rate(yes, yes + no),
                    "assessment_coverage": rate(yes + no, len(os)),
                }
            )
        for kind in ("topic", "equipment", "intent"):
            counts = Counter(f[kind + "_key"] for f in fs)
            for key, count in sorted(counts.items(), key=str):
                out["kpi_user_needs"].append(
                    {
                        **base,
                        "dimension": kind,
                        "dimension_key": key,
                        "turn_count": count,
                        "validated_turns": valid,
                        "observed_turns": len(os),
                        "share_of_validated": rate(count, valid),
                        "unknown_label": key is None,
                    }
                )
        assistants = [m for m in ms if m["role"] == "assistant"]
        known = [
            m
            for m in assistants
            if m["citations_state"] == "PRESENT" or m["source_refs_state"] == "PRESENT"
        ]
        referenced = sum(m["has_citations"] or m["has_source_refs"] for m in assistants)
        out["kpi_documentation"].append(
            {
                **base,
                "assistant_messages": len(assistants),
                "known_reference_metadata": len(known),
                "unknown_reference_metadata": len(assistants) - len(known),
                "messages_with_references": referenced,
                "reference_rate_among_known": rate(referenced, len(known)),
                "reference_metadata_coverage": rate(len(known), len(assistants)),
                "messages_with_citations": sum(m["has_citations"] for m in assistants),
                "messages_with_source_refs": sum(m["has_source_refs"] for m in assistants),
                "messages_with_tools": sum(m["has_tools"] for m in assistants),
                "messages_with_images": sum(m["has_images"] for m in assistants),
                "first_speech_available_count": sum(
                    m["first_speech_ms"] is not None for m in assistants
                ),
                "median_first_speech_ms": percentile(
                    [m["first_speech_ms"] for m in assistants], 0.5
                ),
            }
        )
        assistant_keys = {m["message_key"] for m in assistants}
        docgroups: dict = {}
        for ref in gold.get("bridge_message_document", []):
            if ref["message_key"] in assistant_keys:
                key = (ref["document_key"], ref["page"], ref["reference_kind"])
                docgroups.setdefault(key, set()).add(ref["message_key"])
        for (doc, page, kind), ids in sorted(docgroups.items(), key=str):
            out["kpi_document_usage"].append(
                {
                    **base,
                    "document_key": doc,
                    "page": page,
                    "reference_kind": kind,
                    "assistant_message_count": len(ids),
                }
            )
        coords = Counter(
            (p["procedure_key"], p["phase_number"], p["phase_step_number"])
            for p in ps
            if all(p[k] is not None for k in ("procedure_key", "phase_number", "phase_step_number"))
        )
        out["kpi_procedures"].append(
            {
                **base,
                "procedure_message_count": len(ps),
                "observed_procedures": len(
                    {p["procedure_key"] for p in ps if p["procedure_key"] is not None}
                ),
                "unknown_procedure_id_count": sum(p["procedure_key"] is None for p in ps),
                "repeated_step_observations": sum(n - 1 for n in coords.values()),
                "terminal_observations": sum(p["is_terminal"] is True for p in ps),
            }
        )
        counts = Counter(r["enrichment_status"] for r in os)
        for status, count in sorted(counts.items()):
            out["kpi_pipeline"].append(
                {
                    **base,
                    "status": status,
                    "turn_count": count,
                    "observed_turns": len(os),
                    "share": rate(count, len(os)),
                }
            )
    out["kpi_source_quality"] = [{**silver_metrics}]
    return out
