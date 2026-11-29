"""Strict capability configuration. Unsupported modes fail before source access."""

from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

import yaml
from pydantic import Field, model_validator

from equiprag_system2.common.config_loader import Strict, merge, quote_identifier
from equiprag_system2.common.state import digest


def https_url(value: str) -> str:
    parsed = urlsplit(value)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.fragment
        or any(c.isspace() for c in value)
    ):
        raise ValueError("A credential-free HTTPS URL is required")
    return value


class SecretRef(Strict):
    scope: str = Field(min_length=1)
    key: str = Field(min_length=1)


class Auth(Strict):
    mode: Literal["none", "bearer", "api_key", "basic", "oauth_client"] = "none"
    secret: SecretRef | None = None
    username: str | None = None
    key_name: str = "X-API-Key"
    placement: Literal["header", "query"] = "header"
    token_url: str | None = None
    client_id: str | None = None
    scope: str | None = None

    @model_validator(mode="after")
    def required(self):
        if self.mode != "none" and self.secret is None:
            raise ValueError("Authentication requires a secret reference")
        if self.mode == "basic" and not self.username:
            raise ValueError("Basic auth requires username")
        if self.mode == "oauth_client":
            if not self.token_url or not self.client_id or not self.scope:
                raise ValueError("OAuth requires token_url, client_id and scope")
            https_url(self.token_url)
        if not self.key_name or any(c in self.key_name for c in "\r\n"):
            raise ValueError("Invalid authentication key name")
        return self


class Limits(Strict):
    max_pages: int = Field(default=20, ge=1, le=10000)
    max_records_per_page: int = Field(default=1000, ge=1, le=10000)
    max_response_bytes: int = Field(default=8_000_000, ge=1, le=32_000_000)
    timeout_seconds: int = Field(default=30, ge=1, le=60)
    retries: int = Field(default=3, ge=0, le=5)
    requests_per_second: float = Field(default=2, gt=0, le=100)
    max_retry_delay_seconds: int = Field(default=60, ge=1, le=300)
    lease_seconds: int = Field(default=900, ge=120, le=3600)


class Pagination(Strict):
    mode: Literal["none", "page", "offset", "cursor", "next_url", "link"] = "none"
    parameter: str = "page"
    placement: Literal["query", "body"] = "query"
    initial: int = Field(default=1, ge=0)
    size: int = Field(default=100, ge=1, le=10000)
    size_parameter: str | None = "limit"
    next_path: str | None = None
    has_more_path: str | None = None

    @model_validator(mode="after")
    def required(self):
        if self.mode in ("cursor", "next_url") and not self.next_path:
            raise ValueError("Cursor/next URL pagination requires next_path")
        return self


class Incremental(Strict):
    mode: Literal["snapshot", "watermark"] = "snapshot"
    field: str | None = None
    parameter: str | None = None
    initial: str | int | None = None
    value_type: Literal["integer", "utc_timestamp"] = "utc_timestamp"
    lookback: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def required(self):
        if self.mode == "watermark" and (not self.field or self.initial is None):
            raise ValueError("Watermark requires field and initial value")
        return self


class API(Strict):
    kind: Literal["api"] = "api"
    url: str
    method: Literal["GET", "POST"] = "GET"
    read_only_post: bool = False
    params: dict = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    body: dict | None = None
    records_path: str = ""
    key_fields: list[str] = Field(min_length=1)
    version_field: str | None = None
    delete_field: str | None = None
    delete_value: str | bool = True
    auth: Auth = Field(default_factory=Auth)
    pagination: Pagination = Field(default_factory=Pagination)
    incremental: Incremental = Field(default_factory=Incremental)

    @model_validator(mode="after")
    def required(self):
        https_url(self.url)
        if urlsplit(self.url).query:
            raise ValueError("Put URL query parameters in params; credentials use auth references")
        if self.method == "POST" and not self.read_only_post:
            raise ValueError("POST must explicitly represent a read-only retrieval")
        if self.method == "GET" and (self.body is not None or self.pagination.placement == "body"):
            raise ValueError("GET cannot use body configuration")
        if self.incremental.mode == "watermark" and not self.incremental.parameter:
            raise ValueError("API watermark requires a request parameter")
        injected = []
        if self.incremental.mode == "watermark":
            injected.append(self.incremental.parameter)
        if self.pagination.placement == "query" and self.pagination.mode != "none":
            if self.pagination.mode in ("page", "offset", "cursor"):
                injected.append(self.pagination.parameter)
            if self.pagination.size_parameter:
                injected.append(self.pagination.size_parameter)
        if len(injected) != len(set(injected)) or any(key in self.params for key in injected):
            raise ValueError("Pagination/incremental parameters collide with request configuration")
        if self.pagination.placement == "body" and self.body:
            names = [self.pagination.parameter, self.pagination.size_parameter]
            if any(key in self.body for key in names if key):
                raise ValueError("Pagination body parameters must not be duplicated in body")
        for key in self.headers:
            if key.lower() in ("authorization", "cookie", "proxy-authorization", "x-api-key"):
                raise ValueError("Use auth secret references for credential headers")
        if self.auth.mode == "api_key" and (
            self.auth.key_name in self.params or self.auth.key_name in self.headers
        ):
            raise ValueError("API key must only be supplied by its secret reference")
        return self


class SharePoint(Strict):
    kind: Literal["sharepoint"] = "sharepoint"
    resource: Literal["library", "list"]
    site_id: str = Field(min_length=1)
    resource_id: str = Field(min_length=1)
    download_files: bool = False
    download_hosts: list[str] = Field(default_factory=list)
    auth: Auth

    @model_validator(mode="after")
    def supported(self):
        if self.auth.mode not in ("bearer", "oauth_client"):
            raise ValueError("SharePoint requires bearer or OAuth client credentials")
        if self.download_files and (self.resource != "library" or not self.download_hosts):
            raise ValueError("File downloads require a library and explicit trusted download hosts")
        for host in self.download_hosts:
            if any(c in host for c in "/:@*?#") or not host:
                raise ValueError("Download hosts must be exact hostnames")
        return self


class JDBC(Strict):
    kind: Literal["jdbc"] = "jdbc"
    connection: str
    table: str
    dialect: Literal["postgresql", "mysql", "sqlserver"]
    key_fields: list[str] = Field(min_length=1)
    incremental: Incremental = Field(default_factory=Incremental)
    fetch_size: int = Field(default=1000, ge=1, le=10000)
    delete_field: str | None = None
    delete_value: str | bool = True

    @model_validator(mode="after")
    def identifiers(self):
        for item in [self.connection, *self.table.split("."), *self.key_fields]:
            quote_identifier(item)
        for column in (self.incremental.field, self.delete_field):
            if column:
                quote_identifier(column)
        if self.incremental.parameter:
            raise ValueError("JDBC incremental uses a column, not an API parameter")
        return self


class Destination(Strict):
    catalog: str
    schema_name: str = Field(alias="schema")
    table: str
    ops_schema: str
    volume: str | None = None

    @model_validator(mode="after")
    def identifiers(self):
        for name in (self.catalog, self.schema_name, self.table, self.ops_schema):
            quote_identifier(name)
        if self.schema_name == self.ops_schema:
            raise ValueError("Raw destination and operational schema must be separate")
        if self.volume:
            parts = self.volume.rstrip("/").split("/")
            if len(parts) != 5 or parts[1] != "Volumes":
                raise ValueError("Use /Volumes/catalog/schema/volume")
            for name in parts[2:]:
                quote_identifier(name)
        return self


class Config(Strict):
    dataset_id: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,99}$")
    destination: Destination
    source: Annotated[API | SharePoint | JDBC, Field(discriminator="kind")]
    limits: Limits = Field(default_factory=Limits)
    allow_writes: bool = False
    schema_policy: Literal["raw"] = "raw"

    @model_validator(mode="after")
    def supported(self):
        if isinstance(self.source, SharePoint) and self.source.download_files:
            if not self.destination.volume:
                raise ValueError("SharePoint downloads require a destination volume")
        return self

    @property
    def fingerprint(self) -> str:
        return digest(
            {
                "version": 1,
                "source": self.source.model_dump(),
                "destination": self.destination.model_dump(),
                "schema_policy": self.schema_policy,
            }
        )


def load_config(root: Path, environment: str, values: dict) -> Config:
    if environment not in ("dev", "stg", "prod"):
        raise ValueError("Unknown environment")
    defaults = yaml.safe_load((root / "config/defaults.yaml").read_text()).get(
        "universal_ingestion", {}
    )
    override = yaml.safe_load((root / f"config/environments/{environment}.yaml").read_text()).get(
        "universal_ingestion", {}
    )
    pipeline = yaml.safe_load((root / "pipelines/universal_ingestion/pipeline.yaml").read_text())
    if set(pipeline) != {"defaults"}:
        raise ValueError("Invalid universal ingestion defaults")
    return Config.model_validate(
        merge(merge(merge(defaults, override), pipeline["defaults"]), values)
    )
