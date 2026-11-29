"""Source adapters returning bounded raw pages and a proposed next checkpoint."""

import copy
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, urljoin, urlsplit

from equiprag_system2.common.state import digest
from equiprag_system2.pipelines.universal_ingestion.config import API, JDBC, Config, SharePoint
from equiprag_system2.pipelines.universal_ingestion.http import (
    HTTP,
    IngestionError,
    require_ok,
    same_origin,
)
from equiprag_system2.pipelines.universal_ingestion.records import (
    cursor_text,
    envelope,
    json_value,
    lower_bound,
    select,
    watermark,
)


@dataclass
class Page:
    records: list[dict]
    state: dict
    done: bool


def bounded(rows, limits):
    if not isinstance(rows, list) or len(rows) > limits.max_records_per_page:
        raise IngestionError("INVALID_OR_OVERSIZED_PAGE")


class APIConnector:
    def __init__(self, config: Config, http: HTTP):
        assert isinstance(config.source, API)
        self.cfg, self.source, self.http = config, config.source, http

    def fetch(self, state: dict) -> Page:
        source, paging, inc = self.source, self.source.pagination, self.source.incremental
        params, body = copy.deepcopy(source.params), copy.deepcopy(source.body)
        position = state.get("next", paging.initial if paging.mode in ("page", "offset") else None)
        url = source.url
        if paging.mode in ("next_url", "link") and position:
            url = urljoin(source.url, position)
            same_origin(source.url, url)
            params = {}  # Source continuation is opaque; do not overwrite its parameters.
        else:
            if inc.mode == "watermark":
                params[inc.parameter] = lower_bound(state.get("committed", inc.initial), inc)
            target = params
            if paging.placement == "body":
                body = body or {}
                target = body
            if paging.mode != "none" and paging.size_parameter:
                target[paging.size_parameter] = paging.size
            if paging.mode in ("page", "offset", "cursor") and position is not None:
                target[paging.parameter] = position
        reply = self.http.request(
            source.method, url, params=params, headers=source.headers, body=body
        )
        require_ok(reply)
        response = reply.json()
        rows = select(response, source.records_path)
        bounded(rows, self.cfg.limits)
        records = [
            envelope(
                row,
                source.key_fields,
                source.version_field,
                source.delete_field,
                source.delete_value,
            )
            for row in rows
        ]
        high = state.get("high", state.get("committed", inc.initial))
        if inc.mode == "watermark":
            high_value = watermark(high, inc.value_type)
            for row in rows:
                value = watermark(select(row, inc.field), inc.value_type)
                high_value = max(high_value, value)
            high = cursor_text(high_value)
        next_position: Any = None
        if paging.mode in ("page", "offset"):
            more = (
                select(response, paging.has_more_path)
                if paging.has_more_path
                else len(rows) >= paging.size
            )
            if paging.has_more_path and not isinstance(more, bool):
                raise IngestionError("MISSING_HAS_MORE_FLAG")
            if more:
                assert position is not None
                next_position = int(position) + (1 if paging.mode == "page" else paging.size)
        elif paging.mode in ("cursor", "next_url"):
            next_position = select(response, paging.next_path)
            if next_position is not None and not isinstance(next_position, (str, int)):
                raise IngestionError("INVALID_CONTINUATION")
        elif paging.mode == "link":
            match = re.search(r'<([^>]+)>\s*;\s*rel="?next"?', reply.headers.get("link", ""))
            next_position = match[1] if match else None
        done = next_position in (None, "")
        if done:
            return Page(records, {"committed": high} if inc.mode == "watermark" else {}, True)
        seen = state.get("seen", [])
        marker = digest(next_position)
        if marker in seen or next_position == position or len(seen) >= 10000:
            raise IngestionError("PAGINATION_LOOP_OR_CYCLE_LIMIT")
        return Page(
            records,
            {
                "committed": state.get("committed", inc.initial),
                "high": high,
                "next": next_position,
                "seen": [*seen, marker],
            },
            False,
        )


class SharePointConnector:
    def __init__(self, config: Config, http: HTTP):
        assert isinstance(config.source, SharePoint)
        self.cfg, self.source, self.http = config, config.source, http
        item = quote(self.source.resource_id, safe="")
        site = quote(self.source.site_id, safe="")
        self.base = "https://graph.microsoft.com/v1.0"
        self.url = (
            f"{self.base}/drives/{item}/root/delta"
            if self.source.resource == "library"
            else f"{self.base}/sites/{site}/lists/{item}/items/delta?$expand=fields"
        )

    def fetch(self, state: dict) -> Page:
        url = state.get("next") or state.get("delta") or self.url
        same_origin(self.base, url)
        reply = self.http.request("GET", url)
        require_ok(reply)
        response = reply.json()
        rows = response.get("value")
        bounded(rows, self.cfg.limits)
        continuation, delta = response.get("@odata.nextLink"), response.get("@odata.deltaLink")
        if bool(continuation) == bool(delta):
            raise IngestionError("INVALID_DELTA_RESPONSE")
        records = []
        for original in rows:
            row = {k: v for k, v in original.items() if k != "@microsoft.graph.downloadUrl"}
            if self.source.download_files and "file" in row and "deleted" not in row:
                row = self.download(row)
            event = envelope(row, ["id"], "eTag")
            if self.source.download_files and "ingestion_file" in row:
                event["file_path"] = row["ingestion_file"]["path"]
            if "deleted" in row:
                event["operation"] = "DELETE"
            records.append(event)
        if delta:
            same_origin(self.base, delta)
            return Page(records, {"delta": delta}, True)
        same_origin(self.base, continuation)
        seen = state.get("seen", [])
        marker = digest(continuation)
        if marker in seen or continuation == url or len(seen) >= 10000:
            raise IngestionError("PAGINATION_LOOP_OR_CYCLE_LIMIT")
        return Page(
            records,
            {"delta": state.get("delta"), "next": continuation, "seen": [*seen, marker]},
            False,
        )

    def download(self, item: dict) -> dict:
        # Metadata before/after prevents attaching a changed file to an old delta version.
        url = f"{self.base}/drives/{quote(self.source.resource_id, safe='')}/items/{quote(item['id'], safe='')}"
        before = self.http.request("GET", url)
        require_ok(before)
        current = before.json()
        if not current.get("eTag"):
            raise IngestionError("FILE_VERSION_UNAVAILABLE")
        download_url = current.get("@microsoft.graph.downloadUrl", "")
        if urlsplit(download_url).hostname not in self.source.download_hosts:
            raise IngestionError("UNAPPROVED_DOWNLOAD_HOST")
        reply = self.http.raw("GET", download_url)  # Never forward Graph credentials.
        require_ok(reply)
        if len(reply.body) != current.get("size"):
            raise IngestionError("INCOMPLETE_FILE_DOWNLOAD")
        after = self.http.request("GET", url)
        require_ok(after)
        if after.json().get("eTag") != current["eTag"]:
            raise IngestionError("FILE_VERSION_CHANGED_RETRY")
        sha = hashlib.sha256(reply.body).hexdigest()
        assert self.cfg.destination.volume is not None
        folder = Path(self.cfg.destination.volume) / self.cfg.dataset_id
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / sha
        if not path.exists() or hashlib.sha256(path.read_bytes()).hexdigest() != sha:
            path.write_bytes(reply.body)
        if hashlib.sha256(path.read_bytes()).hexdigest() != sha:
            raise IngestionError("FILE_WRITE_VERIFICATION_FAILED")
        return {
            **{k: v for k, v in current.items() if k != "@microsoft.graph.downloadUrl"},
            "ingestion_delta_etag": item.get("eTag"),
            "ingestion_file": {"path": str(path), "sha256": sha, "size": len(reply.body)},
        }


def sql_identifier(value, dialect):
    parts = value.split(".")
    if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) for p in parts):
        raise IngestionError("INVALID_SQL_IDENTIFIER")
    left, right = (
        ("[", "]") if dialect == "sqlserver" else (("`", "`") if dialect == "mysql" else ('"', '"'))
    )
    return ".".join(left + p + right for p in parts)


def sql_watermark(value, kind):
    parsed = watermark(value, kind)
    if kind == "integer":
        return str(parsed)
    # UTC contract; native database column must use UTC semantics.
    return "'" + parsed.strftime("%Y-%m-%d %H:%M:%S.%f") + "'"


class JDBCConnector:
    """Bounded complete windows; an oversized window fails before checkpoint advancement."""

    def __init__(self, config: Config, spark=None, read_query=None):
        assert isinstance(config.source, JDBC)
        self.cfg, self.source, self.spark = config, config.source, spark
        self.read_query = read_query or self._read

    def _read(self, query):
        frame = (
            self.spark.read.format("jdbc")
            .option("databricks.connection", self.source.connection)
            .option("query", query)
            .option("fetchsize", str(self.source.fetch_size))
            .load()
        )
        return [
            r.asDict(recursive=True)
            for r in frame.limit(self.cfg.limits.max_records_per_page + 1).collect()
        ]

    def fetch(self, state: dict) -> Page:
        source, inc = self.source, self.source.incremental
        table = sql_identifier(source.table, source.dialect)
        query, new_state = f"SELECT * FROM {table}", {}
        if inc.mode == "watermark":
            column = sql_identifier(inc.field, source.dialect)
            bounds = self.read_query(
                f"SELECT MAX({column}) AS ingestion_upper, SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END) AS ingestion_nulls FROM {table}"
            )
            if not bounds or bounds[0].get("ingestion_nulls", 0):
                raise IngestionError("NULL_WATERMARK_REQUIRES_SOURCE_FIX")
            upper = bounds[0].get("ingestion_upper")
            if upper is None:
                return Page([], state, True)
            upper = json_value(upper)
            lower = lower_bound(state.get("committed", inc.initial), inc)
            high = max(
                watermark(upper, inc.value_type),
                watermark(state.get("committed", inc.initial), inc.value_type),
            )
            new_state = {"committed": cursor_text(high)}
            query += (
                f" WHERE {column} >= {sql_watermark(lower, inc.value_type)}"
                f" AND {column} <= {sql_watermark(upper, inc.value_type)}"
            )
        rows = self.read_query(query)
        bounded(rows, self.cfg.limits)
        records = [
            envelope(
                json_value(row),
                source.key_fields,
                inc.field,
                source.delete_field,
                source.delete_value,
            )
            for row in rows
        ]
        return Page(records, new_state, True)
