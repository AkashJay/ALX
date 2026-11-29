"""Offline synthetic API -> durable raw-store demonstration. No cloud/network calls."""

import argparse
import json
from urllib.parse import parse_qs, urlsplit

from equiprag_system2.pipelines.universal_ingestion.config import API, Config
from equiprag_system2.pipelines.universal_ingestion.connectors import APIConnector
from equiprag_system2.pipelines.universal_ingestion.engine import Engine
from equiprag_system2.pipelines.universal_ingestion.http import HTTP, Reply
from equiprag_system2.pipelines.universal_ingestion.storage import SQLiteStore


def run_demo(path):
    config = Config.model_validate(
        {
            "dataset_id": "synthetic_api",
            "allow_writes": True,
            "destination": {
                "catalog": "synthetic",
                "schema": "raw",
                "table": "items",
                "ops_schema": "ops",
            },
            "source": {
                "kind": "api",
                "url": "https://synthetic.invalid/items",
                "key_fields": ["id"],
                "version_field": "revision",
                "delete_field": "deleted",
                "records_path": "items",
                "incremental": {
                    "mode": "watermark",
                    "field": "revision",
                    "parameter": "since",
                    "initial": 0,
                    "value_type": "integer",
                },
            },
        }
    )
    assert isinstance(config.source, API)
    initial: list[dict] = [{"id": "a", "revision": 1, "name": "Synthetic pump"}]
    changed: list[dict] = [
        {"id": "a", "revision": 2, "name": "Updated synthetic pump"},
        {"id": "b", "revision": 3, "deleted": True},
    ]
    results = []
    for phase, dataset in (
        ("initial", initial),
        ("unchanged_replay", initial),
        ("changes", changed),
    ):

        def transport(method, url, headers, body, limits):
            cursor = int(parse_qs(urlsplit(url).query)["since"][0])
            # This synthetic endpoint explicitly guarantees strictly-after revision filtering.
            return Reply(
                200,
                {},
                json.dumps({"items": [r for r in dataset if r["revision"] > cursor]}).encode(),
            )

        store = SQLiteStore(path)
        try:
            client = HTTP(
                config.limits, config.source.auth, lambda ref: None, transport, lambda n: None
            )
            outcome = Engine(config, APIConnector(config, client), store).run()
            results.append({"phase": phase, **outcome})
        finally:
            store.close()
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--state",
        required=True,
        help="Local SQLite state path; use a fresh path for initial-load demo",
    )
    print(json.dumps(run_demo(parser.parse_args().state), indent=2))


if __name__ == "__main__":
    main()
