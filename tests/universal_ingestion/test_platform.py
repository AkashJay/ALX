import json
from urllib.parse import parse_qs, urlsplit

import pytest
from pydantic import ValidationError

from equiprag_system2.pipelines.universal_ingestion.config import Auth, Config, Limits
from equiprag_system2.pipelines.universal_ingestion.connectors import (
    APIConnector,
    JDBCConnector,
    Page,
    SharePointConnector,
)
from equiprag_system2.pipelines.universal_ingestion.engine import Engine
from equiprag_system2.pipelines.universal_ingestion.http import HTTP, IngestionError, Reply
from equiprag_system2.pipelines.universal_ingestion.records import envelope
from equiprag_system2.pipelines.universal_ingestion.storage import SQLiteStore


def config(source=None, **kwargs):
    return Config.model_validate(
        {
            "dataset_id": "test_feed",
            "allow_writes": True,
            "destination": {
                "catalog": "workspace",
                "schema": "raw",
                "table": "items",
                "ops_schema": "ingestion_ops",
            },
            "source": source
            or {
                "kind": "api",
                "url": "https://api.example.test/items",
                "key_fields": ["id"],
                "records_path": "items",
            },
            **kwargs,
        }
    )


def reply(value, status=200, headers=None):
    return Reply(status, headers or {}, json.dumps(value).encode())


def http(cfg, transport, sleep=lambda seconds: None):
    return HTTP(cfg.limits, cfg.source.auth, lambda ref: "test-secret", transport, sleep)


@pytest.fixture
def store(tmp_path):
    db = SQLiteStore(tmp_path / "state.sqlite")
    yield db
    db.close()


@pytest.mark.parametrize(
    "source",
    [
        {"kind": "api", "url": "http://bad.test", "key_fields": ["id"]},
        {"kind": "api", "url": "https://good.test", "key_fields": ["id"], "method": "POST"},
        {
            "kind": "api",
            "url": "https://good.test",
            "key_fields": ["id"],
            "pagination": {"mode": "cursor"},
        },
        {"kind": "api", "url": "https://good.test", "key_fields": ["id"], "unexpected": True},
        {
            "kind": "jdbc",
            "connection": "db",
            "table": "items;drop table x",
            "dialect": "postgresql",
            "key_fields": ["id"],
        },
        {
            "kind": "sharepoint",
            "site_id": "s",
            "resource_id": "r",
            "resource": "list",
            "auth": {"mode": "none"},
        },
    ],
)
def test_invalid_configuration(source):
    with pytest.raises(ValidationError):
        config(source)


def test_no_write_without_opt_in(store):
    with pytest.raises(IngestionError, match="WRITES_DISABLED"):
        Engine(config(allow_writes=False), None, store).run()
    assert store.get("state", "test_feed")[0] is None


def test_api_partial_resume_and_watermark(store):
    cfg = config(
        {
            "kind": "api",
            "url": "https://api.example.test/items",
            "records_path": "items",
            "key_fields": ["id"],
            "pagination": {"mode": "page", "size": 1},
            "incremental": {
                "mode": "watermark",
                "field": "updated",
                "parameter": "since",
                "initial": 0,
                "value_type": "integer",
            },
        },
        limits={"max_pages": 1},
    )
    requests = []

    def transport(method, url, headers, body, limits):
        params = parse_qs(urlsplit(url).query)
        requests.append(params)
        page = int(params["page"][0])
        return reply({"items": [{"id": page, "updated": page}] if page < 3 else []})

    connector = APIConnector(cfg, http(cfg, transport))
    assert Engine(cfg, connector, store).run()["status"] == "PARTIAL"
    assert Engine(cfg, connector, store).run()["status"] == "PARTIAL"
    assert Engine(cfg, connector, store).run()["status"] == "SUCCEEDED"
    assert sorted(r["source_keys"] for r in store.committed_records()) == [[1], [2]]
    assert store.get("state", cfg.dataset_id)[0]["cursor"] == {"committed": 2}
    assert [r["page"] for r in requests] == [["1"], ["2"], ["3"]]
    assert all(r["since"] == ["0"] for r in requests)


@pytest.mark.parametrize("mode", ["cursor", "next_url", "link", "offset"])
def test_pagination_modes(mode):
    paging = {"mode": mode, "size": 1, "initial": 0}
    if mode in ("cursor", "next_url"):
        paging["next_path"] = "next"
    cfg = config(
        {
            "kind": "api",
            "url": "https://api.example.test/items",
            "records_path": "items",
            "key_fields": ["id"],
            "pagination": paging,
        }
    )
    calls = []

    def transport(*args):
        calls.append(args)
        if len(calls) == 1:
            next_value = "abc" if mode == "cursor" else "https://api.example.test/items?cursor=abc"
            return reply(
                {"items": [{"id": 1}], "next": next_value},
                headers={"link": '<https://api.example.test/items?cursor=abc>; rel="next"'},
            )
        return reply({"items": [], "next": None})

    connector = APIConnector(cfg, http(cfg, transport))
    first = connector.fetch({})
    assert not first.done
    assert connector.fetch(first.state).done


def test_repeated_cursor_and_cross_host_links():
    cfg = config(
        {
            "kind": "api",
            "url": "https://api.example.test/items",
            "records_path": "items",
            "key_fields": ["id"],
            "pagination": {"mode": "cursor", "next_path": "next"},
        }
    )
    connector = APIConnector(cfg, http(cfg, lambda *args: reply({"items": [], "next": "same"})))
    state = connector.fetch({}).state
    with pytest.raises(IngestionError, match="LOOP"):
        connector.fetch(state)
    cfg = cfg.model_copy(
        update={
            "source": cfg.source.model_copy(
                update={"pagination": cfg.source.pagination.model_copy(update={"mode": "next_url"})}
            )
        }
    )
    connector = APIConnector(
        cfg, http(cfg, lambda *args: reply({"items": [], "next": "https://evil.test/"}))
    )
    state = connector.fetch({}).state
    with pytest.raises(IngestionError, match="CROSS_ORIGIN"):
        connector.fetch(state)


def test_failure_before_checkpoint_replays_without_publishing_orphans(store):
    cfg = config()

    class Connector:
        def fetch(self, state):
            return Page([envelope({"id": 1}, ["id"])], {"done": True}, True)

    original = store.cas

    def crash(kind, key, token, value):
        if kind == "state" and value.get("sequence") == 1:
            raise RuntimeError("simulated private exception")
        return original(kind, key, token, value)

    store.cas = crash
    with pytest.raises(IngestionError, match="INGESTION_FAILED"):
        Engine(cfg, Connector(), store).run()
    assert store.committed_records() == []
    assert store.get("state", cfg.dataset_id)[0]["sequence"] == 0
    store.cas = original
    Engine(cfg, Connector(), store).run()
    assert len(store.committed_records()) == 1


def test_crash_after_checkpoint_recovers_commit_marker(store):
    cfg = config()

    class Connector:
        def fetch(self, state):
            return Page([] if state else [envelope({"id": 1}, ["id"])], {"done": True}, True)

    original = store.cas

    def crash(kind, key, token, value):
        if kind == "batches":
            raise RuntimeError("crash")
        return original(kind, key, token, value)

    store.cas = crash
    with pytest.raises(IngestionError):
        Engine(cfg, Connector(), store).run()
    assert store.committed_records() == []
    assert store.get("state", cfg.dataset_id)[0]["sequence"] == 1
    store.cas = original
    Engine(cfg, Connector(), store).run()
    assert len(store.committed_records()) == 1


def test_lease_fences_expired_worker(store):
    cfg, now = config(), [1000.0]

    class Connector:
        def fetch(self, state):
            now[0] += 1000
            return Page([envelope({"id": 1}, ["id"])], {}, True)

    with pytest.raises(IngestionError, match="LEASE_LOST"):
        Engine(cfg, Connector(), store, lambda: now[0]).run()
    assert store.committed_records() == []


def test_configuration_change_does_not_reuse_cursor(store):
    cfg = config()

    class Empty:
        def fetch(self, state):
            return Page([], {}, True)

    Engine(cfg, Empty(), store).run()
    changed = cfg.model_copy(
        update={"source": cfg.source.model_copy(update={"url": "https://other.test"})}
    )
    with pytest.raises(IngestionError, match="CONFIG_CHANGED"):
        Engine(changed, Empty(), store).run()


def test_throttling_obeys_retry_after_and_stops():
    calls, sleeps = [], []

    def transport(*args):
        calls.append(args)
        return Reply(429, {"retry-after": "5"}, b"")

    client = HTTP(Limits(retries=2), Auth(), lambda ref: None, transport, sleeps.append)
    with pytest.raises(IngestionError, match="RETRY_EXHAUSTED"):
        client.request("GET", "https://example.test")
    assert len(calls) == 3
    assert sleeps.count(5) == 2


@pytest.mark.parametrize("mode", ["bearer", "basic", "api_key", "oauth_client"])
def test_auth_resolves_secrets_and_never_serializes_them(mode):
    auth = Auth(
        mode=mode,
        secret={"scope": "scope", "key": "key"},
        username="user",
        token_url="https://auth.example.test/token",
        client_id="client",
        scope="read",
    )
    calls = []

    def transport(method, url, headers, body, limits):
        calls.append((url, headers, body))
        return reply({"access_token": "access", "expires_in": 300} if "token" in url else [])

    client = HTTP(Limits(), auth, lambda ref: "secret-value", transport, lambda n: None)
    client.request("GET", "https://example.test/data")
    client.request("GET", "https://example.test/data")
    assert "secret-value" not in auth.model_dump_json()
    if mode == "oauth_client":
        assert len(calls) == 3
        assert calls[-1][1]["Authorization"] == "Bearer access"
    else:
        assert calls[-1][1]


def sharepoint_config(**kwargs):
    return config(
        {
            "kind": "sharepoint",
            "site_id": "site",
            "resource_id": "library",
            "resource": "library",
            "auth": {"mode": "bearer", "secret": {"scope": "s", "key": "k"}},
            **kwargs,
        }
    )


def test_sharepoint_initial_delta_delete_and_no_change_replay(store):
    cfg, calls = sharepoint_config(), []

    def transport(method, url, headers, body, limits):
        calls.append(url)
        if "root/delta" in url:
            return reply(
                {
                    "value": [{"id": "one", "name": "manual.pdf", "eTag": "v1"}],
                    "@odata.nextLink": "https://graph.microsoft.com/next",
                }
            )
        if url.endswith("next"):
            return reply(
                {
                    "value": [{"id": "two", "deleted": {}}],
                    "@odata.deltaLink": "https://graph.microsoft.com/delta1",
                }
            )
        return reply({"value": [], "@odata.deltaLink": "https://graph.microsoft.com/delta2"})

    connector = SharePointConnector(cfg, http(cfg, transport))
    first = Engine(cfg, connector, store).run()
    assert first["records"] == 2 and first["deletes"] == 1
    assert Engine(cfg, connector, store).run()["records"] == 0
    assert len(store.committed_records()) == 2
    assert calls[-1].endswith("delta1")


def test_expired_sharepoint_token_keeps_state(store):
    cfg = sharepoint_config(resource="list")
    connector = SharePointConnector(cfg, http(cfg, lambda *args: reply({}, 410)))
    with pytest.raises(IngestionError, match="CURSOR_EXPIRED"):
        Engine(cfg, connector, store).run()
    assert store.get("state", cfg.dataset_id)[0]["sequence"] == 0


def test_file_download_hash_manifest_and_no_auth_forwarding(tmp_path):
    cfg = sharepoint_config()
    cfg = cfg.model_copy(
        update={
            "destination": cfg.destination.model_copy(update={"volume": str(tmp_path)}),
            "source": cfg.source.model_copy(
                update={"download_files": True, "download_hosts": ["tenant.sharepoint.com"]}
            ),
        }
    )
    item = {"id": "one", "name": "../../escape", "eTag": "v1", "file": {}, "size": 3}

    def transport(method, url, headers, body, limits):
        if "sharepoint.com" in url:
            assert headers == {}
            return Reply(200, {}, b"abc")
        if "root/delta" in url:
            return reply({"value": [item], "@odata.deltaLink": "https://graph.microsoft.com/delta"})
        return reply(
            {**item, "@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/signed"}
        )

    page = SharePointConnector(cfg, http(cfg, transport)).fetch({})
    manifest = page.records[0]["payload"]["ingestion_file"]
    from pathlib import Path

    assert Path(manifest["path"]).read_bytes() == b"abc"
    assert "signed" not in json.dumps(page.records)
    assert manifest["size"] == 3


@pytest.mark.parametrize(
    "dialect,quoted", [("postgresql", '"items"'), ("mysql", "`items`"), ("sqlserver", "[items]")]
)
def test_jdbc_watermark_query_and_soft_delete(dialect, quoted):
    cfg = config(
        {
            "kind": "jdbc",
            "connection": "source_db",
            "table": "items",
            "dialect": dialect,
            "key_fields": ["id"],
            "delete_field": "removed",
            "incremental": {
                "mode": "watermark",
                "field": "revision",
                "initial": 0,
                "value_type": "integer",
                "lookback": 2,
            },
        }
    )
    queries = []

    def read(query):
        queries.append(query)
        return (
            [{"ingestion_upper": 12, "ingestion_nulls": 0}]
            if "MAX" in query
            else [{"id": 1, "revision": 12, "removed": True}]
        )

    page = JDBCConnector(cfg, read_query=read).fetch({"committed": 10})
    assert page.state == {"committed": 12}
    assert page.records[0]["operation"] == "DELETE"
    assert quoted in queries[1] and ">= 8" in queries[1] and "<= 12" in queries[1]


def test_missing_keys_and_oversized_pages_do_not_advance(store):
    cfg = config(limits={"max_records_per_page": 1})
    for values in ([{}], [{"id": 1}, {"id": 2}]):
        connector = APIConnector(cfg, http(cfg, lambda *args: reply({"items": values})))
        with pytest.raises(IngestionError):
            Engine(cfg, connector, store).run()
        assert store.get("state", cfg.dataset_id)[0]["sequence"] == 0
        assert store.committed_records() == []


def test_database_types_preserve_decimal_and_binary():
    from decimal import Decimal

    from equiprag_system2.pipelines.universal_ingestion.records import json_value

    assert json_value({"n": Decimal("1234567890.123456789"), "b": b"abc"}) == {
        "n": {"$decimal": "1234567890.123456789"},
        "b": {"$binary_base64": "YWJj"},
    }


def test_jdbc_oversized_window_does_not_advance(store):
    cfg = config(
        {
            "kind": "jdbc",
            "connection": "db",
            "table": "items",
            "dialect": "postgresql",
            "key_fields": ["id"],
        },
        limits={"max_records_per_page": 1},
    )
    connector = JDBCConnector(cfg, read_query=lambda query: [{"id": 1}, {"id": 2}])
    with pytest.raises(IngestionError, match="OVERSIZED"):
        Engine(cfg, connector, store).run()
    assert store.get("state", cfg.dataset_id)[0]["sequence"] == 0


def test_false_has_more_can_end_full_page():
    cfg = config(
        {
            "kind": "api",
            "url": "https://api.example.test/items",
            "records_path": "items",
            "key_fields": ["id"],
            "pagination": {"mode": "page", "size": 1, "has_more_path": "more"},
        }
    )
    connector = APIConnector(
        cfg, http(cfg, lambda *args: reply({"items": [{"id": 1}], "more": False}))
    )
    assert connector.fetch({}).done


def test_post_body_pagination_and_params():
    cfg = config(
        {
            "kind": "api",
            "url": "https://api.example.test/search",
            "method": "POST",
            "read_only_post": True,
            "records_path": "items",
            "key_fields": ["id"],
            "params": {"tenant": "demo"},
            "body": {"filter": "active"},
            "pagination": {"mode": "page", "placement": "body"},
        }
    )

    def transport(method, url, headers, body, limits):
        assert method == "POST"
        assert parse_qs(urlsplit(url).query) == {"tenant": ["demo"]}
        assert json.loads(body) == {"filter": "active", "page": 1, "limit": 100}
        return reply({"items": []})

    assert APIConnector(cfg, http(cfg, transport)).fetch({}).done


def test_busy_dataset_and_independent_dataset(store):
    cfg = config()
    store.insert(
        "state",
        cfg.dataset_id,
        {
            "fingerprint": cfg.fingerprint,
            "cursor": {},
            "sequence": 0,
            "last_batch": None,
            "owner": "other",
            "expires": 100000000000,
        },
    )
    with pytest.raises(IngestionError, match="ALREADY_RUNNING"):
        Engine(cfg, None, store).run()

    class Empty:
        def fetch(self, state):
            return Page([], {}, True)

    second = cfg.model_copy(update={"dataset_id": "second"})
    assert Engine(second, Empty(), store).run()["status"] == "SUCCEEDED"


def test_uc_jdbc_adapter_uses_connection_not_inline_credentials():
    cfg = config(
        {
            "kind": "jdbc",
            "connection": "db",
            "table": "items",
            "dialect": "postgresql",
            "key_fields": ["id"],
        }
    )

    class Frame:
        def __init__(self):
            self.options = {}
            self.read = self

        def format(self, value):
            assert value == "jdbc"
            return self

        def option(self, key, value):
            self.options[key] = value
            return self

        def load(self):
            return self

        def limit(self, value):
            assert value == cfg.limits.max_records_per_page + 1
            return self

        def collect(self):
            return []

    spark = Frame()
    assert JDBCConnector(cfg, spark).fetch({}).done
    assert spark.options["databricks.connection"] == "db"
    assert set(spark.options) == {"databricks.connection", "query", "fetchsize"}


def test_preview_is_read_only_and_notebook_configuration(root, monkeypatch):
    from types import SimpleNamespace

    from equiprag_system2.pipelines.universal_ingestion.notebook import (
        Session,
        read_settings,
        setup,
        setup_source,
    )

    class Widgets:
        def __init__(self):
            self.values = {}

        def text(self, name, value):
            self.values.setdefault(name, value)

        def dropdown(self, name, value, options):
            self.values.setdefault(name, value)

        def get(self, name):
            return self.values[name]

        def getAll(self):
            return self.values.copy()

    widgets = Widgets()
    dbutils = SimpleNamespace(widgets=widgets)
    setup(dbutils)
    setup_source(dbutils)
    widgets.values.update(
        root=str(root),
        dataset_id="preview",
        catalog="demo",
        raw_schema="raw",
        raw_table="items",
        ops_schema="ops",
        api_url="https://example.test",
        records_path="items",
    )
    cfg = read_settings(dbutils)
    assert not cfg.allow_writes
    session = Session(None, dbutils, cfg)

    class Fake:
        def fetch(self, state):
            assert state == {}
            return Page([envelope({"id": 1, "private_text": "do not show"}, ["id"])], {}, True)

    monkeypatch.setattr(session, "_connector", lambda preview: Fake())
    assert session.preview()["records_in_page"] == 1
    assert "do not show" not in str(session.preview())
    with pytest.raises(IngestionError, match="WRITES_DISABLED"):
        session.run()


def test_uc_view_only_reads_committed_batches():
    from equiprag_system2.pipelines.universal_ingestion.storage import DeltaStore

    class Spark:
        def __init__(self):
            self.statements = []

        def sql(self, statement):
            self.statements.append(statement)

    spark = Spark()
    DeltaStore(spark, config()).initialize()
    view = spark.statements[-1]
    assert "$.committed')='true'" in view
    assert "payload_json" in view
    assert "`workspace`.`raw`.`items`" in view


def test_partial_runs_share_cycle_and_completed_replay_starts_new_cycle(store):
    cfg = config(limits={"max_pages": 1})

    class TwoPages:
        def fetch(self, state):
            return Page([], {} if state else {"next": 1}, bool(state))

    Engine(cfg, TwoPages(), store).run()
    first_cycle = store.get("state", cfg.dataset_id)[0]["cycle_id"]
    Engine(cfg, TwoPages(), store).run()
    state = store.get("state", cfg.dataset_id)[0]
    assert state["cycle_id"] is None
    assert state["last_completed_cycle"] == first_cycle
    Engine(cfg, TwoPages(), store).run()
    assert store.get("state", cfg.dataset_id)[0]["cycle_id"] != first_cycle


def test_conflicting_parameters_rejected():
    with pytest.raises(ValidationError, match="collide"):
        config(
            {
                "kind": "api",
                "url": "https://example.test",
                "key_fields": ["id"],
                "params": {"page": 100},
                "pagination": {"mode": "page"},
            }
        )


def test_stale_token_cannot_write_state(store):
    store.insert("state", "dataset", {"cursor": 0})
    _, token = store.get("state", "dataset")
    store.cas("state", "dataset", token, {"cursor": 1})
    with pytest.raises(IngestionError, match="STATE_CONFLICT"):
        store.cas("state", "dataset", token, {"cursor": 2})
    assert store.get("state", "dataset")[0] == {"cursor": 1}
