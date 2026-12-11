import contextlib
import hashlib
import os
import re
import tempfile
from contextvars import ContextVar
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, Union, cast
from urllib.parse import urlparse

from dlt.common import logger
from dlt.common.configuration.specs import AwsCredentialsWithoutDefaults, CredentialsConfiguration
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import (
    FollowupJobRequest,
    HasFollowupJobs,
    LoadJob,
    PreparedTableSchema,
    RunnableLoadJob,
    SupportsStagingDestination,
)
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.destination.utils import get_merge_compare_columns, resolve_merge_strategy
from dlt.common.schema import Schema, TColumnSchema
from dlt.common.schema.typing import TColumnType, TTableSchema
from dlt.common.schema.utils import (
    get_columns_names_with_prop,
    get_first_column_name_with_prop,
    get_validity_column_names,
    is_nested_table,
)
from dlt.common.storages.configuration import FilesystemConfiguration
from dlt.destinations.exceptions import (
    DatabaseException,
    DatabaseUndefinedRelation,
    LoadJobTerminalException,
    LoadJobTransientException,
)
from dlt.destinations.impl.doris.configuration import DorisClientConfiguration
from dlt.destinations.impl.doris.factory import DorisTypeMapper
from dlt.destinations.impl.doris.sql_client import DorisSqlClient
from dlt.destinations.impl.doris.stream_load import StreamLoader, make_label
from dlt.destinations.impl.doris.typing import (
    BUCKETS_HINT,
    COLUMN_TYPE_HINT,
    DISTRIBUTION_HINT,
    KEY_COLUMNS_HINT,
    MAX_VARCHAR_LENGTH,
    PARTITION_HINT,
    PROPERTIES_HINT,
    SEQUENCE_COLUMN_HINT,
    STREAM_LOAD_FORMATS,
    TABLE_MODEL_HINT,
    TTableModel,
)
from dlt.destinations.job_client_impl import SqlJobClientWithStagingDataset
from dlt.destinations.job_impl import ReferenceFollowupJobRequest
from dlt.destinations.path_utils import get_file_format_and_compression
from dlt.destinations.sql_client import SqlClientBase
from dlt.destinations.sql_jobs import SqlMergeFollowupJob, SqlStagingReplaceFollowupJob
from dlt.destinations.utils import get_deterministic_temp_table_name


KEY_DATA_TYPES = ("bigint", "bool", "date", "timestamp", "decimal", "wei", "text")
"""dlt data types that Doris accepts in key columns"""
LABEL_ALREADY_USED_RE = re.compile(r"Label \[[^\]]*\] has already been used.*status \[(\w+)\]")
QUOTED_IDENTIFIER_RE = re.compile(r"`((?:[^`]|``)*)`")


class DorisLoadJob(RunnableLoadJob, HasFollowupJobs):
    def __init__(
        self,
        file_path: str,
        config: DorisClientConfiguration,
        staging_credentials: Optional[CredentialsConfiguration] = None,
    ) -> None:
        super().__init__(file_path)
        self._job_client: "DorisClient" = None
        self._config = config
        self._staging_credentials = staging_credentials

    def run(self) -> None:
        sql_client = self._job_client.sql_client
        database, table = sql_client.make_qualified_table_name_path(
            self.load_table_name, quote=False
        )
        if ReferenceFollowupJobRequest.is_reference_job(self._file_path):
            self._insert_from_bucket(ReferenceFollowupJobRequest.resolve_reference(self._file_path))
        else:
            self._stream_load(database, table)

    def _stream_load(self, database: str, table: str) -> None:
        file_format, is_compressed = get_file_format_and_compression(self._file_name)
        if file_format not in STREAM_LOAD_FORMATS:
            raise LoadJobTerminalException(
                self._file_path, f"Doris cannot Stream Load `{file_format}` files."
            )
        headers = {
            "format": STREAM_LOAD_FORMATS[file_format],
            "timezone": "UTC",
            "strict_mode": "true" if self._config.strict_mode else "false",
            "max_filter_ratio": "0",
        }
        if file_format == "jsonl":
            headers["read_json_by_line"] = "true"
            if is_compressed:
                headers["compress_type"] = "gz"
        headers.update(self._config.stream_load_headers or {})
        headers["label"] = self._make_label(database, table)
        file_path = self._file_path
        if file_format == "parquet":
            file_path = self._cast_time_columns_to_string(file_path)
        loader = StreamLoader(self._config.credentials, self._config.stream_load_timeout)
        try:
            loader.load(database, table, file_path, headers)
        finally:
            loader.close()
            if file_path != self._file_path:
                os.remove(file_path)

    def _make_label(self, database: str, table: str) -> str:
        # a retried job reuses the label, so a load committed before a failure is not repeated
        return make_label("dlt", self._load_id, table, self._parsed_file_name.file_id, database)

    def _cast_time_columns_to_string(self, file_path: str) -> str:
        """Doris cannot load parquet time columns, they are stored as text. Returns a copy of the
        file with time columns cast to string or `file_path` if it has none."""
        from dlt.common.libs.pyarrow import pyarrow

        schema = pyarrow.parquet.read_schema(file_path)
        time_fields = [i for i, f in enumerate(schema) if pyarrow.types.is_time(f.type)]
        if not time_fields:
            return file_path
        arrow_table = pyarrow.parquet.read_table(file_path)
        for i in time_fields:
            arrow_table = arrow_table.set_column(
                i, schema.field(i).name, arrow_table.column(i).cast(pyarrow.string())
            )
        # outside of the package folder, which holds only job files
        fd, cast_path = tempfile.mkstemp(suffix=".parquet")
        os.close(fd)
        pyarrow.parquet.write_table(arrow_table, cast_path)
        return cast_path

    def _insert_from_bucket(self, bucket_path: str) -> None:
        bucket_url = urlparse(bucket_path)
        if bucket_url.scheme not in ("s3", "gs", "gcs"):
            raise LoadJobTerminalException(
                self._file_path,
                f"Doris can load staged files only from s3 or gcs buckets, got `{bucket_path}`.",
            )
        if not isinstance(self._staging_credentials, AwsCredentialsWithoutDefaults):
            raise LoadJobTerminalException(
                self._file_path,
                "Doris reads staged files with the S3 table function. Configure the staging"
                " bucket with S3 credentials (for gcs: HMAC keys and the"
                " `https://storage.googleapis.com` endpoint).",
            )
        sql_client = self._job_client.sql_client
        columns = [
            sql_client.escape_column_name(c) for c in self._read_staged_file_columns(bucket_path)
        ]
        properties = self._get_s3_properties(bucket_url, self._staging_credentials)
        props_str = ", ".join(
            f"{sql_client.capabilities.escape_literal(k)} ="
            f" {sql_client.capabilities.escape_literal(v)}"
            for k, v in properties.items()
        )
        database, table = sql_client.make_qualified_table_name_path(
            self.load_table_name, quote=False
        )
        label = self._make_label(database, table)
        qualified_table_name = sql_client.make_qualified_table_name(self.load_table_name)
        try:
            sql_client.execute_sql(
                f"INSERT INTO {qualified_table_name} WITH LABEL"
                f" {sql_client.escape_column_name(label)} ({', '.join(columns)})"
                f" SELECT {', '.join(columns)} FROM S3({props_str})"
            )
        except DatabaseException as ex:
            match = LABEL_ALREADY_USED_RE.search(str(ex))
            if not match:
                raise
            if match.group(1) != "VISIBLE":
                raise LoadJobTransientException(
                    self._file_path, f"load with label {label} is still {match.group(1)}"
                ) from ex
            logger.info(f"Insert with label {label} was already committed, skipping")

    def _get_s3_properties(
        self, bucket_url: Any, credentials: AwsCredentialsWithoutDefaults
    ) -> Dict[str, str]:
        session = credentials.to_session_credentials()
        is_gcs = bucket_url.scheme in ("gs", "gcs")
        endpoint = credentials.endpoint_url or (
            "https://storage.googleapis.com"
            if is_gcs
            else f"https://s3.{credentials.region_name or 'us-east-1'}.amazonaws.com"
        )
        if not self._config.staging_use_https:
            endpoint = endpoint.replace("https://", "http://")
        properties = {
            "uri": f"s3://{bucket_url.netloc}{bucket_url.path}",
            "format": "parquet",
            "s3.endpoint": endpoint,
            "s3.region": credentials.region_name or ("auto" if is_gcs else "us-east-1"),
            "s3.access_key": session["aws_access_key_id"],
            "s3.secret_key": session["aws_secret_access_key"],
            "use_path_style": "true" if credentials.endpoint_url and not is_gcs else "false",
        }
        if session.get("aws_session_token"):
            properties["s3.session_token"] = session["aws_session_token"]
        return properties

    def _read_staged_file_columns(self, bucket_path: str) -> List[str]:
        staging_config = self._job_client.config.staging_config
        if not isinstance(staging_config, FilesystemConfiguration):
            return [
                name
                for name, c in self._load_table["columns"].items()
                if c.get("data_type") is not None
            ]
        from dlt.common.libs.pyarrow import pyarrow
        from dlt.common.storages.fsspec_filesystem import fsspec_from_config

        fs, _ = fsspec_from_config(staging_config)
        with fs.open(bucket_path, "rb") as f:
            return list(pyarrow.parquet.read_schema(f).names)


DELETE_STATEMENT_RE = re.compile(
    r"^\s*DELETE\s+FROM\s+(?P<table>`(?:[^`]|``)*`(?:\.`(?:[^`]|``)*`)*)"
    r"(?:\s+(?:AS\s+)?(?P<alias>\w+))?\s+WHERE\s+(?P<condition>.*)$",
    re.IGNORECASE | re.DOTALL,
)
_active_sql_client: ContextVar[SqlClientBase[Any]] = ContextVar("_active_sql_client")


class DorisMergeJob(SqlMergeFollowupJob):
    @classmethod
    def generate_sql(
        cls,
        table_chain: Sequence[PreparedTableSchema],
        sql_client: SqlClientBase[Any],
    ) -> List[str]:
        # the upsert statement generators do not receive the sql client
        token = _active_sql_client.set(sql_client)
        try:
            sql = super().generate_sql(table_chain, sql_client)
        finally:
            _active_sql_client.reset(token)
        duplicate_tables = cast(DorisSqlClient, sql_client).duplicate_tables
        return [cls._rewrite_duplicate_table_delete(stmt, duplicate_tables) for stmt in sql]

    @staticmethod
    def _rewrite_duplicate_table_delete(statement: str, duplicate_tables: Set[str]) -> str:
        """Rewrites a `DELETE` from a `DUPLICATE` table, which accepts only simple predicates,
        as an atomic `INSERT OVERWRITE` of the rows that are kept."""
        match = DELETE_STATEMENT_RE.match(statement)
        if not match or match.group("table") not in duplicate_tables:
            return statement
        table, alias, condition = match.group("table", "alias", "condition")
        alias_str = f" AS {alias}" if alias else ""
        select_str = f"{alias}.*" if alias else "*"
        return (
            f"INSERT OVERWRITE TABLE {table} SELECT {select_str} FROM {table}{alias_str} WHERE NOT"
            f" COALESCE(({condition.strip().rstrip(';')}), FALSE)"
        )

    @classmethod
    def gen_changed_cond(
        cls, table: PreparedTableSchema, escape_id: Callable[[str], str]
    ) -> Optional[str]:
        # doris has no `IS DISTINCT FROM`, `<=>` is its null-safe equality
        compare_columns = get_merge_compare_columns(cast(TTableSchema, table))
        if not compare_columns:
            return None
        if get_first_column_name_with_prop(table, "x-row-version"):
            column = escape_id(compare_columns[0])
            return f"s.{column} <> d.{column}"
        return " OR ".join(f"NOT (s.{c} <=> d.{c})" for c in map(escape_id, compare_columns))

    @classmethod
    def gen_delete_where_sql(
        cls,
        table_name: str,
        condition: str,
        key_columns: Sequence[str],
        sql_client: SqlClientBase[Any],
        *,
        has_nested_subquery: bool,
    ) -> List[str]:
        if table_name in cast(DorisSqlClient, sql_client).duplicate_tables or not key_columns:
            return [f"DELETE FROM {table_name} WHERE {condition}"]
        # `DELETE` with an anti join fails on an empty table and accepts few predicate kinds,
        # so the keys of the deleted rows are selected first
        keys_table_name, sql = cls._gen_keys_temp_table_sql(
            table_name, condition, key_columns, "delete", sql_client
        )
        sql.append(
            f"DELETE FROM {table_name} WHERE"
            f" {cls._gen_keys_in_temp_table_cond(table_name, key_columns, keys_table_name)}"
        )
        return sql

    @classmethod
    def gen_update_where_sql(
        cls,
        table_name: str,
        set_clause: str,
        condition: str,
        key_columns: Sequence[str],
        sql_client: SqlClientBase[Any],
        *,
        has_nested_subquery: bool,
        key_cond: Optional[str] = None,
    ) -> List[str]:
        if not key_columns:
            return super().gen_update_where_sql(
                table_name,
                set_clause,
                condition,
                key_columns,
                sql_client,
                has_nested_subquery=has_nested_subquery,
                key_cond=key_cond,
            )
        # like `DELETE`, `UPDATE` with an anti join fails on an empty table
        keys_table_name, sql = cls._gen_keys_temp_table_sql(
            table_name, condition, key_columns, "update", sql_client
        )
        where_str = cls._gen_keys_in_temp_table_cond(table_name, key_columns, keys_table_name)
        if key_cond:
            # the keys do not identify the rows, ie. a retired and an active row share a hash
            where_str += f" AND ({key_cond})"
        sql.append(f"{cls.gen_update_table_prefix(table_name)} {set_clause} WHERE {where_str}")
        return sql

    @classmethod
    def _gen_keys_temp_table_sql(
        cls,
        table_name: str,
        condition: str,
        key_columns: Sequence[str],
        op: str,
        sql_client: SqlClientBase[Any],
    ) -> Tuple[str, List[str]]:
        """Generates a temp table with the keys of the rows of `table_name` that match
        `condition`. Returns the name of the temp table and the statements."""
        digest = hashlib.sha1(condition.encode("utf-8"), usedforsecurity=False).hexdigest()[:8]
        keys_table_name = cls._new_temp_table_name(
            _get_unqualified_name(table_name), f"{op}_{digest}", sql_client
        )
        sql = [
            cls._to_temp_table(
                f"SELECT DISTINCT {', '.join(key_columns)} FROM {table_name} WHERE {condition}",
                keys_table_name,
                key_columns[0],
                sql_client,
            )
        ]
        return keys_table_name, sql

    @staticmethod
    def _gen_keys_in_temp_table_cond(
        table_name: str, key_columns: Sequence[str], keys_table_name: str
    ) -> str:
        if len(key_columns) == 1:
            return f"{key_columns[0]} IN (SELECT {key_columns[0]} FROM {keys_table_name})"
        on_str = " AND ".join(f"{table_name}.{c} = k.{c}" for c in key_columns)
        return f"EXISTS (SELECT 1 FROM {keys_table_name} k WHERE {on_str})"

    @classmethod
    def _new_temp_table_name(cls, table_name: str, op: str, sql_client: SqlClientBase[Any]) -> str:
        # deterministic, so the next merge replaces the temp table of the previous one
        with sql_client.with_staging_dataset():
            return sql_client.make_qualified_table_name(
                cls._shorten_table_name(
                    get_deterministic_temp_table_name(table_name, op), sql_client
                )
            )

    @classmethod
    def _to_temp_table(
        cls,
        select_sql: str,
        temp_table_name: str,
        unique_column: str,
        sql_client: SqlClientBase[Any],
    ) -> str:
        properties = cast(DorisSqlClient, sql_client).temp_table_properties
        props_str = ""
        if properties:
            props_str = " PROPERTIES (" + _format_properties(properties) + ")"
        return (
            f"DROP TABLE IF EXISTS {temp_table_name};\nCREATE TABLE {temp_table_name}"
            f" DISTRIBUTED BY RANDOM BUCKETS AUTO{props_str} AS {select_sql}"
        )

    @classmethod
    def gen_upsert_merge_sql(
        cls,
        root_table_name: str,
        staging_root_table_name: str,
        primary_keys: Sequence[str],
        root_table_column_names: Sequence[str],
        hard_delete_col: Optional[str],
        deleted_cond: Optional[str],
        insert_only: bool = False,
        not_deleted_cond: Optional[str] = None,
        changed_cond: Optional[str] = None,
        insert_cond: Optional[str] = None,
        source_filter: Optional[str] = None,
    ) -> List[str]:
        sql_client = cast(DorisSqlClient, _active_sql_client.get())
        sql: List[str] = []
        on_str = " AND ".join([f"d.{c} = s.{c}" for c in primary_keys])
        staging_conds: List[str] = []
        if insert_only and hard_delete_col is not None and not_deleted_cond is not None:
            staging_conds.append(not_deleted_cond)
        if source_filter:
            staging_conds.append(f"({source_filter})")
        staging_source = staging_root_table_name
        if staging_conds:
            staging_source = (
                f"(SELECT * FROM {staging_root_table_name} WHERE {' AND '.join(staging_conds)})"
            )
        col_str = ", ".join(root_table_column_names)
        s_col_str = ", ".join(f"s.{c}" for c in root_table_column_names)

        if insert_only:
            sql.append(
                f"INSERT INTO {root_table_name} ({col_str}) SELECT {s_col_str} FROM"
                f" {staging_source} s WHERE NOT EXISTS (SELECT 1 FROM {root_table_name} d WHERE"
                f" {on_str})"
            )
            return sql

        insert_conds: List[str] = []
        delete_table_name = None
        if hard_delete_col is not None:
            # the keys of deleted rows that exist in the destination, selected before any row is
            # deleted. a deleted row without a match is inserted, like `WHEN NOT MATCHED` does
            delete_table_name = cls._new_temp_table_name(
                _get_unqualified_name(staging_root_table_name), "upsert_delete", sql_client
            )
            pk_str = ", ".join(f"s.{c}" for c in primary_keys)
            sql.append(
                cls._to_temp_table(
                    f"SELECT {pk_str} FROM {staging_source} s WHERE s.{deleted_cond} AND EXISTS"
                    f" (SELECT 1 FROM {root_table_name} d WHERE {on_str})",
                    delete_table_name,
                    primary_keys[0],
                    sql_client,
                )
            )
            insert_conds.append(
                f"NOT EXISTS (SELECT 1 FROM {delete_table_name} t WHERE "
                + " AND ".join(f"t.{c} = s.{c}" for c in primary_keys)
                + ")"
            )
        if root_table_name not in sql_client.upsert_tables:
            # an insert does not replace the row with the same primary key, so matched rows go
            # first. deleted rows are matched as well
            replaced_cond = on_str
            if changed_cond:
                replaced_cond += f" AND ({changed_cond}" + (
                    f" OR s.{deleted_cond})" if hard_delete_col is not None else ")"
                )
            sql.append(
                f"DELETE FROM {root_table_name} AS d WHERE EXISTS (SELECT 1 FROM {staging_source}"
                f" s WHERE {replaced_cond})"
            )
        elif delete_table_name:
            sql.append(
                f"DELETE FROM {root_table_name} AS d WHERE EXISTS (SELECT 1 FROM"
                f" {delete_table_name} AS s WHERE {on_str})"
            )
        if insert_cond:
            insert_conds.append(insert_cond)

        from_str = f"{staging_source} s"
        if changed_cond:
            from_str += f" LEFT JOIN {root_table_name} d ON {on_str}"
            insert_conds.append(f"(d.{primary_keys[0]} IS NULL OR ({changed_cond}))")
        where_str = " WHERE " + " AND ".join(insert_conds) if insert_conds else ""
        sql.append(
            f"INSERT INTO {root_table_name} ({col_str}) SELECT {s_col_str} FROM"
            f" {from_str}{where_str}"
        )
        return sql

    @classmethod
    def gen_upsert_nested_merge_sql(
        cls,
        table_name: str,
        staging_source: str,
        row_key_column: str,
        column_names: Sequence[str],
        insert_only: bool = False,
        changed_cond: Optional[str] = None,
    ) -> List[str]:
        sql_client = cast(DorisSqlClient, _active_sql_client.get())
        col_str = ", ".join(column_names)
        s_col_str = ", ".join(f"s.{c}" for c in column_names)
        on_str = f"d.{row_key_column} = s.{row_key_column}"
        insert_sql = (
            f"INSERT INTO {table_name} ({col_str}) SELECT {s_col_str} FROM {staging_source} s"
        )
        if insert_only:
            return [f"{insert_sql} WHERE NOT EXISTS (SELECT 1 FROM {table_name} d WHERE {on_str})"]
        if table_name not in sql_client.upsert_tables:
            # an insert does not replace the row with the same row key, so changed rows go first
            replaced_cond = on_str + (f" AND ({changed_cond})" if changed_cond else "")
            return [
                (
                    f"DELETE FROM {table_name} AS d WHERE EXISTS (SELECT 1 FROM {staging_source} s"
                    f" WHERE {replaced_cond})"
                ),
                f"{insert_sql} WHERE NOT EXISTS (SELECT 1 FROM {table_name} d WHERE {on_str})",
            ]
        if changed_cond:
            return [
                f"{insert_sql} LEFT JOIN {table_name} d ON {on_str} WHERE d.{row_key_column} IS"
                f" NULL OR ({changed_cond})"
            ]
        return [insert_sql]


class DorisStagingReplaceJob(SqlStagingReplaceFollowupJob):
    """Atomically replaces the destination tables with `INSERT OVERWRITE`."""

    @classmethod
    def generate_sql(
        cls,
        table_chain: Sequence[PreparedTableSchema],
        sql_client: SqlClientBase[Any],
    ) -> List[str]:
        sql: List[str] = []
        for table in table_chain:
            table_name, staging_table_name = sql_client.get_qualified_table_names(table["name"])
            columns = ", ".join(
                map(sql_client.escape_column_name, get_columns_names_with_prop(table, "name"))
            )
            sql.append(
                f"INSERT OVERWRITE TABLE {table_name} ({columns}) SELECT {columns} FROM"
                f" {staging_table_name}"
            )
        return sql


class DorisClient(SqlJobClientWithStagingDataset, SupportsStagingDestination):
    def __init__(
        self,
        schema: Schema,
        config: DorisClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        dataset_name, staging_dataset_name = SqlJobClientWithStagingDataset.create_dataset_names(
            schema, config
        )
        sql_client = DorisSqlClient(
            dataset_name, staging_dataset_name, config.credentials, capabilities
        )
        sql_client.temp_table_properties = config.get_table_properties()
        super().__init__(schema, config, sql_client)
        self.config: DorisClientConfiguration = config
        self.sql_client: DorisSqlClient = sql_client  # type: ignore[override]
        self.type_mapper = cast(DorisTypeMapper, self.capabilities.get_type_mapper())
        self.type_mapper.json_type = config.json_type

    def create_load_job(
        self, table: PreparedTableSchema, file_path: str, load_id: str, restore: bool = False
    ) -> LoadJob:
        return super().create_load_job(table, file_path, load_id, restore) or DorisLoadJob(
            file_path,
            self.config,
            self.config.staging_config.credentials if self.config.staging_config else None,
        )

    def _create_merge_followup_jobs(
        self, table_chain: Sequence[PreparedTableSchema]
    ) -> List[FollowupJobRequest]:
        duplicate_tables: Set[str] = set()
        upsert_tables: Set[str] = set()
        for table in table_chain:
            qualified_name = self.sql_client.make_qualified_table_name(table["name"])
            model, keys = self._get_storage_table_model_and_keys(table)
            if model == "duplicate":
                duplicate_tables.add(qualified_name)
            elif keys == self._get_merge_key_columns(table):
                upsert_tables.add(qualified_name)
        self.sql_client.duplicate_tables = duplicate_tables
        self.sql_client.upsert_tables = upsert_tables
        return [DorisMergeJob.from_table_chain(table_chain, self.sql_client)]

    @staticmethod
    def _get_merge_key_columns(table: PreparedTableSchema) -> List[str]:
        """Returns the columns that identify a row in an upsert: the primary key of a root table,
        the row key of a nested table."""
        if is_nested_table(table):
            return get_columns_names_with_prop(table, "row_key")
        return get_columns_names_with_prop(table, "primary_key")

    def _create_replace_followup_jobs(
        self, table_chain: Sequence[PreparedTableSchema]
    ) -> List[FollowupJobRequest]:
        if table_chain[0].get("x-replace-strategy") == "staging-optimized":
            return [DorisStagingReplaceJob.from_table_chain(table_chain, self.sql_client)]
        return super()._create_replace_followup_jobs(table_chain)

    def _get_storage_table_model_and_keys(
        self, table: PreparedTableSchema
    ) -> Tuple[TTableModel, List[str]]:
        """Returns the data model and the key columns of the existing table, which a table
        created with another write disposition may not share with `table`."""
        qualified_name = self.sql_client.make_qualified_table_name(table["name"])
        # followup jobs are created without an open connection
        with contextlib.ExitStack() as stack:
            if self.sql_client.native_connection is None:
                stack.enter_context(self.sql_client)
            try:
                rows = self.sql_client.execute_sql(f"SHOW CREATE TABLE {qualified_name}")
            except DatabaseUndefinedRelation:
                return self._get_table_model_and_keys(table)
        ddl = rows[0][1] if rows else ""
        match = re.search(r"^\s*(UNIQUE|DUPLICATE) KEY\s*\((.*)\)", ddl, re.MULTILINE)
        if not match:
            return "duplicate", []
        keys = [k.replace("``", "`") for k in QUOTED_IDENTIFIER_RE.findall(match.group(2))]
        return cast(TTableModel, match.group(1).lower()), keys

    def _get_table_model_and_keys(
        self, table: PreparedTableSchema
    ) -> Tuple[TTableModel, List[str]]:
        """Returns the Doris data model and the key columns of `table`, partition column
        included."""
        if self.in_staging_dataset_mode:
            # staging tables keep every row so the merge can deduplicate them
            return "duplicate", self._get_default_key_columns(table)
        model = cast(Optional[TTableModel], table.get(TABLE_MODEL_HINT))
        keys = list(cast(Sequence[str], table.get(KEY_COLUMNS_HINT) or []))
        if model is None:
            model = "unique" if table.get("write_disposition") == "merge" else "duplicate"
        if keys:
            keys = [self.schema.naming.normalize_identifier(k) for k in keys]
        elif model == "unique":
            keys = self._get_unique_key_columns(table)
            if not keys:
                model = "duplicate"
        else:
            keys = self._get_default_key_columns(table)
        _, partition_column = self._get_partition_sql(table)
        if partition_column and partition_column not in keys:
            # doris partitions by key columns only
            keys = keys + [partition_column]
        not_keyable = [
            k for k in keys if k in table["columns"] and not self._is_keyable(table["columns"][k])
        ]
        if not_keyable:
            raise DestinationTerminalException(
                f"Columns {not_keyable} of Doris table `{table['name']}` cannot be key columns."
                " Doris keys cannot be float, json or binary columns. Set `key_columns` or"
                " `column_types` with `doris_adapter`."
            )
        return model, keys

    def _get_unique_key_columns(self, table: PreparedTableSchema) -> List[str]:
        primary_keys = get_columns_names_with_prop(table, "primary_key")
        if not is_nested_table(table) and table.get("write_disposition") == "merge":
            strategy = resolve_merge_strategy(
                self.schema.tables, table, self.capabilities, is_prepared=False
            )
            if strategy == "scd2":
                # a record has a version per validity range, a reinserted record repeats its hash
                row_version = get_first_column_name_with_prop(table, "x-row-version")
                valid_from = get_validity_column_names(table)[0]
                if row_version and valid_from:
                    return [row_version, valid_from]
            elif primary_keys:
                return primary_keys
        elif primary_keys and not is_nested_table(table):
            return primary_keys
        row_key = get_first_column_name_with_prop(table, "row_key")
        if row_key is None:
            logger.warning(
                f"Table `{table['name']}` has no primary key and no row key (`_dlt_id`) and is"
                " created as a Doris `DUPLICATE` table. Set `key_columns` with `doris_adapter`"
                " or a primary key to create a `UNIQUE` table."
            )
            return []
        return [row_key]

    def _get_default_key_columns(self, table: PreparedTableSchema) -> List[str]:
        """Returns sort or primary key columns that can be keys. Empty list creates a
        `DUPLICATE` table without sort key."""
        candidates = get_columns_names_with_prop(table, "sort") or get_columns_names_with_prop(
            table, "primary_key"
        )
        return [c for c in candidates if self._is_keyable(table["columns"][c])]

    @staticmethod
    def _is_keyable(column: TColumnSchema) -> bool:
        db_type = cast(Optional[str], column.get(COLUMN_TYPE_HINT))
        if db_type:
            return not db_type.lower().startswith(
                ("string", "text", "double", "float", "json", "variant", "array", "map", "struct")
            )
        return column.get("data_type") in KEY_DATA_TYPES

    def _get_table_update_sql(
        self, table_name: str, new_columns: Sequence[TColumnSchema], generate_alter: bool
    ) -> List[str]:
        if generate_alter:
            return super()._get_table_update_sql(table_name, new_columns, generate_alter)
        table = self.prepare_load_table(table_name)
        model, keys = self._get_table_model_and_keys(table)
        partition_sql, partition_column = self._get_partition_sql(table)
        missing_keys = [k for k in keys if k not in {c["name"] for c in new_columns}]
        if missing_keys:
            raise DestinationTerminalException(
                f"Key columns {missing_keys} of Doris table `{table_name}` are not in the table."
            )
        columns_by_name = {c["name"]: c for c in new_columns}
        # key columns lead the column list in the key order
        ordered = [columns_by_name[k] for k in keys] + [
            c for c in new_columns if c["name"] not in keys
        ]
        not_null = set(keys) if model == "unique" else set()
        if partition_column:
            not_null.add(partition_column)
        column_defs = [
            self._get_column_def_sql(
                c, table, as_key=c["name"] in keys, not_null=c["name"] in not_null
            )
            for c in ordered
        ]
        qualified_name = self.sql_client.make_qualified_table_name(table_name)
        escaped_keys = ", ".join(self.sql_client.escape_column_name(k) for k in keys)
        sql = self._make_create_table(qualified_name, table) + " (\n"
        sql += ",\n".join(column_defs) + "\n)"
        if keys:
            sql += f"\n{model.upper()} KEY({escaped_keys})"
        if description := table.get("description"):
            sql += f"\nCOMMENT {self.capabilities.escape_literal(description)}"
        if partition_sql and not self.in_staging_dataset_mode:
            sql += f"\n{partition_sql}"
        sql += f"\n{self._get_distribution_sql(table, model, keys)}"
        properties = self._get_table_properties(table, model)
        if not keys:
            properties["enable_duplicate_without_keys_by_default"] = "true"
        if properties:
            sql += f"\nPROPERTIES ({_format_properties(properties)})"
        return [sql]

    def _get_partition_sql(self, table: PreparedTableSchema) -> Tuple[Optional[str], Optional[str]]:
        partition = cast(Union[str, Dict[str, str], None], table.get(PARTITION_HINT))
        if not partition or self.in_staging_dataset_mode:
            return None, None
        if isinstance(partition, str):
            return partition, None
        column = self.schema.naming.normalize_identifier(partition["auto"])
        unit = self.capabilities.escape_literal(partition["unit"])
        escaped = self.sql_client.escape_column_name(column)
        return f"AUTO PARTITION BY RANGE (date_trunc({escaped}, {unit})) ()", column

    def _get_distribution_sql(
        self, table: PreparedTableSchema, model: TTableModel, keys: List[str]
    ) -> str:
        buckets = cast(Union[int, str], table.get(BUCKETS_HINT, self.config.buckets))
        buckets_str = "AUTO" if str(buckets).lower() == "auto" else str(int(buckets))
        distribution = cast(Optional[Sequence[str]], table.get(DISTRIBUTION_HINT))
        if self.in_staging_dataset_mode:
            distribution = None
        if distribution:
            columns = [self.schema.naming.normalize_identifier(c) for c in distribution]
        elif model == "unique":
            columns = keys
        else:
            return f"DISTRIBUTED BY RANDOM BUCKETS {buckets_str}"
        escaped = ", ".join(self.sql_client.escape_column_name(c) for c in columns)
        return f"DISTRIBUTED BY HASH({escaped}) BUCKETS {buckets_str}"

    def _get_table_properties(
        self, table: PreparedTableSchema, model: TTableModel
    ) -> Dict[str, str]:
        properties = self.config.get_table_properties()
        if self.in_staging_dataset_mode:
            return properties
        properties.update(cast(Dict[str, str], table.get(PROPERTIES_HINT) or {}))
        if model == "unique":
            properties.setdefault("enable_unique_key_merge_on_write", "true")
            if sequence_column := table.get(SEQUENCE_COLUMN_HINT):
                properties["function_column.sequence_col"] = (
                    self.schema.naming.normalize_identifier(cast(str, sequence_column))
                )
        return properties

    def _get_column_def_sql(
        self,
        c: TColumnSchema,
        table: PreparedTableSchema = None,
        as_key: bool = False,
        not_null: bool = False,
    ) -> str:
        column_name = self.sql_client.escape_column_name(c["name"])
        if as_key and c.get("data_type") == "text" and not c.get(COLUMN_TYPE_HINT):
            column_type = f"VARCHAR({MAX_VARCHAR_LENGTH})"
        else:
            column_type = self.type_mapper.to_destination_type(c, table)
        nullable = c.get("nullable", True) and not not_null
        sql = f"{column_name} {column_type} {self._gen_not_null(nullable)}"
        if description := c.get("description"):
            sql += f" COMMENT {self.capabilities.escape_literal(description)}"
        return sql

    def _make_add_column_sql(
        self, new_columns: Sequence[TColumnSchema], table: PreparedTableSchema = None
    ) -> List[str]:
        # doris rejects a NOT NULL column without a default on a table with data
        return [
            f"ADD COLUMN {self._get_column_def_sql({**c, 'nullable': True}, table)}"
            for c in new_columns
        ]

    def _gen_not_null(self, nullable: bool) -> str:
        return "NULL" if nullable else "NOT NULL"

    def _get_storage_table_query_columns(self) -> List[str]:
        # `column_type` keeps precision and the doris type name, ie. `decimalv3(38, 9)`
        return [
            "table_name",
            "column_name",
            "column_type",
            "is_nullable",
            "numeric_precision",
            "numeric_scale",
        ]

    def _from_db_type(
        self, db_type: str, precision: Optional[int], scale: Optional[int]
    ) -> TColumnType:
        return self.type_mapper.from_destination_type(db_type, precision, scale)

    def should_truncate_table_before_load_on_staging_destination(self, table_name: str) -> bool:
        return self.config.truncate_tables_on_staging_destination_before_load


def _format_properties(properties: Dict[str, str]) -> str:
    return ", ".join(f"{_quote_property(k)} = {_quote_property(v)}" for k, v in properties.items())


def _quote_property(value: Any) -> str:
    return '"' + str(value).replace("\\", "\\\\").replace('"', '\\"') + '"'


def _get_unqualified_name(qualified_name: str) -> str:
    """Returns the unescaped last part of a qualified, escaped table name."""
    name: str = QUOTED_IDENTIFIER_RE.findall(qualified_name)[-1]
    return name.replace("``", "`")
