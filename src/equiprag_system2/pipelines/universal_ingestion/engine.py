"""Single-dataset lease, durable batches, checkpoint fencing and restart recovery."""

import time
import uuid
from datetime import UTC, datetime

from equiprag_system2.common.state import dumps
from equiprag_system2.pipelines.universal_ingestion.config import Config
from equiprag_system2.pipelines.universal_ingestion.http import IngestionError


class Engine:
    def __init__(self, config: Config, connector, store, clock=time.time):
        self.cfg, self.connector, self.store, self.clock = config, connector, store, clock

    def _recover(self, state):
        key = state.get("last_batch")
        if key:
            batch, token = self.store.get("batches", key)
            if batch is None:
                raise IngestionError("COMMITTED_BATCH_MISSING")
            if not batch["committed"]:
                self.store.cas("batches", key, token, {**batch, "committed": True})

    def _owned(self, owner):
        state, token = self.store.get("state", self.cfg.dataset_id)
        if state["owner"] != owner or state["expires"] <= self.clock():
            raise IngestionError("DATASET_LEASE_LOST")
        return state, token

    def run(self) -> dict:
        cfg, store = self.cfg, self.store
        if not cfg.allow_writes:
            raise IngestionError("WRITES_DISABLED")
        run_id, owner = str(uuid.uuid4()), str(uuid.uuid4())
        store.insert(
            "state",
            cfg.dataset_id,
            {
                "fingerprint": cfg.fingerprint,
                "cursor": {},
                "sequence": 0,
                "last_batch": None,
                "owner": None,
                "expires": 0,
            },
        )
        state, token = store.get("state", cfg.dataset_id)
        if state["fingerprint"] != cfg.fingerprint:
            raise IngestionError("CONFIG_CHANGED_USE_NEW_DATASET_ID")
        if state["owner"] and state["expires"] > self.clock():
            raise IngestionError("DATASET_ALREADY_RUNNING")
        state.update(owner=owner, expires=self.clock() + cfg.limits.lease_seconds)
        store.cas("state", cfg.dataset_id, token, state)
        result: dict = {
            "run_id": run_id,
            "dataset_id": cfg.dataset_id,
            "source_type": cfg.source.kind,
            "configuration_hash": cfg.fingerprint,
            "status": "RUNNING",
            "pages": 0,
            "records": 0,
            "deletes": 0,
            "error": None,
        }
        store.insert("runs", run_id, result)
        try:
            self._recover(state)
            for _ in range(cfg.limits.max_pages):
                state, token = self._owned(owner)
                state["expires"] = self.clock() + cfg.limits.lease_seconds
                state["cycle_id"] = state.get("cycle_id") or str(uuid.uuid4())
                store.cas("state", cfg.dataset_id, token, state)
                page = self.connector.fetch(state["cursor"])
                if len(page.records) > cfg.limits.max_records_per_page:
                    raise IngestionError("INVALID_OR_OVERSIZED_PAGE")
                key = str(uuid.uuid4())
                batch = {
                    "dataset_id": cfg.dataset_id,
                    "run_id": run_id,
                    "sequence": state["sequence"] + 1,
                    "cycle_id": state["cycle_id"],
                    "cycle_end": page.done,
                    "source_type": cfg.source.kind,
                    "connector_revision": "v1",
                    "fingerprint": cfg.fingerprint,
                    "received_at": datetime.now(UTC).isoformat(),
                    "records": page.records,
                    "committed": False,
                    "view_records": [
                        {
                            "record_ordinal": ordinal,
                            "record_key": r["record_key"],
                            "operation": r["operation"],
                            "source_version": dumps(r["source_version"]),
                            "payload_json": dumps(r["payload"]),
                            "payload_hash": r["payload_hash"],
                            "file_path": r.get("file_path"),
                        }
                        for ordinal, r in enumerate(page.records)
                    ],
                }
                if len(dumps(batch).encode()) > 4 * cfg.limits.max_response_bytes:
                    raise IngestionError("BATCH_TOO_LARGE")
                store.insert("batches", key, batch)
                state, token = self._owned(owner)
                state.update(cursor=page.state, sequence=state["sequence"] + 1, last_batch=key)
                if page.done:
                    state["last_completed_cycle"] = state["cycle_id"]
                    state["cycle_id"] = None
                store.cas("state", cfg.dataset_id, token, state)
                # Crash after checkpoint: next acquisition finishes this marker before any new page.
                self._recover(state)
                result["pages"] += 1
                result["records"] += len(page.records)
                result["deletes"] += sum(r["operation"] == "DELETE" for r in page.records)
                if page.done:
                    result["status"] = "SUCCEEDED"
                    break
            else:
                result["status"] = "PARTIAL"
        except Exception as error:
            result["status"] = "FAILED"
            result["error"] = (
                str(error) if isinstance(error, IngestionError) else "INGESTION_FAILED"
            )
            raise IngestionError(result["error"]) from None
        finally:
            _, audit_token = store.get("runs", run_id)
            store.cas("runs", run_id, audit_token, result)
            state, token = store.get("state", cfg.dataset_id)
            if state["owner"] == owner:
                store.cas("state", cfg.dataset_id, token, {**state, "owner": None, "expires": 0})
        return result
