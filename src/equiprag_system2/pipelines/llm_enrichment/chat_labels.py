"""Explicit versioned demo aliases; retain original model labels and unknown values."""

from pathlib import Path

import yaml


def load_aliases(root: Path) -> dict:
    data = yaml.safe_load((root / "pipelines/llm_enrichment/chat_label_aliases.yaml").read_text())
    if not isinstance(data, dict) or set(data) != {"revision", "topic", "equipment"}:
        raise ValueError("INVALID_ALIAS_CONTRACT")
    if not isinstance(data["revision"], str) or not data["revision"].strip():
        raise ValueError("INVALID_ALIAS_REVISION")
    for field in ("topic", "equipment"):
        seen = set()
        if not isinstance(data[field], dict):
            raise ValueError("INVALID_ALIAS_MAP")
        for label, aliases in data[field].items():
            if not isinstance(label, str) or not label.strip() or not isinstance(aliases, list):
                raise ValueError("INVALID_ALIAS_ENTRY")
            for alias in aliases:
                if (
                    not isinstance(alias, str)
                    or not alias.strip()
                    or alias.strip().casefold() in seen
                ):
                    raise ValueError("INVALID_OR_DUPLICATE_ALIAS")
                seen.add(alias.strip().casefold())
    return data


def normalize_labels(candidate: dict, aliases: dict) -> dict:
    result = {"revision": aliases["revision"]}
    for field in ("topic", "equipment"):
        raw = candidate[field]
        matches = {
            alias.strip().casefold(): label
            for label, names in aliases[field].items()
            for alias in names
        }
        lookup = raw.strip().casefold() if isinstance(raw, str) else None
        result[field] = {
            "raw": raw,
            "canonical": matches.get(lookup, raw),
            "mapped": lookup in matches,
        }
    return result
