import re
from typing import TYPE_CHECKING, Any, Dict, Optional, Sequence, Type, Union, cast

from dlt.common.data_writers.escape import (
    escape_doris_identifier,
    escape_doris_literal,
    format_doris_datetime_literal,
)
from dlt.common.destination import Destination, DestinationCapabilitiesContext
from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.exceptions import TerminalValueError
from dlt.common.schema.typing import TColumnSchema, TColumnType
from dlt.destinations.impl.doris.configuration import DorisClientConfiguration, DorisCredentials
from dlt.destinations.impl.doris.typing import COLUMN_TYPE_HINT, TJsonType
from dlt.destinations.type_mapping import TypeMapperImpl

if TYPE_CHECKING:
    from dlt.common.libs.ibis import BaseBackend
    from dlt.common.schema import Schema
    from dlt.destinations.impl.doris.doris import DorisClient


class DorisTypeMapper(TypeMapperImpl):
    sct_to_unbound_dbt = {
        "json": "VARIANT",
        "text": "STRING",
        "double": "DOUBLE",
        "bool": "BOOLEAN",
        "date": "DATE",
        "timestamp": "DATETIME(6)",
        # doris has no `TIME` and no binary column type for internal tables
        "time": "STRING",
        "bigint": "BIGINT",
        "binary": "STRING",
        "decimal": "DECIMAL(38,9)",
        "wei": "DECIMAL(38,0)",
    }

    sct_to_dbt = {
        "decimal": "DECIMAL(%i,%i)",
        "wei": "DECIMAL(%i,%i)",
        "timestamp": "DATETIME(%i)",
    }

    dbt_to_sct = {
        "string": "text",
        "text": "text",
        "varchar": "text",
        "char": "text",
        "double": "double",
        "float": "double",
        "boolean": "bool",
        "date": "date",
        "datev2": "date",
        "datetime": "timestamp",
        "datetimev2": "timestamp",
        "timestamptz": "timestamp",
        "tinyint": "bigint",
        "smallint": "bigint",
        "int": "bigint",
        "bigint": "bigint",
        "largeint": "bigint",
        "decimal": "decimal",
        "decimalv3": "decimal",
        "json": "json",
        "jsonb": "json",
        "variant": "json",
        "array": "json",
        "map": "json",
        "struct": "json",
    }

    json_type: TJsonType = "variant"

    def to_destination_type(self, column: TColumnSchema, table: PreparedTableSchema) -> str:
        if db_type := column.get(COLUMN_TYPE_HINT):
            return cast(str, db_type)
        if column["data_type"] == "json":
            return self.json_type.upper()
        return super().to_destination_type(column, table)

    def to_db_integer_type(self, column: TColumnSchema, table: PreparedTableSchema = None) -> str:
        precision = column.get("precision")
        if precision is None:
            return "BIGINT"
        if precision <= 8:
            return "TINYINT"
        if precision <= 16:
            return "SMALLINT"
        if precision <= 32:
            return "INT"
        if precision <= 64:
            return "BIGINT"
        if precision <= 128:
            return "LARGEINT"
        raise TerminalValueError(
            f"bigint with `{precision=:}` can't be mapped to Doris integer type"
        )

    def to_db_datetime_type(self, column: TColumnSchema, table: PreparedTableSchema = None) -> str:
        precision = column.get("precision")
        if precision is None:
            precision = self.capabilities.timestamp_precision
        return f"DATETIME({min(precision, self.capabilities.max_timestamp_precision)})"

    def from_destination_type(
        self, db_type: str, precision: Optional[int], scale: Optional[int]
    ) -> TColumnType:
        db_type = db_type.lower().strip()
        if db_type in ("tinyint(1)", "boolean"):
            return dict(data_type="bool")
        match = re.match(r"^(?P<base>[a-z0-9]+)\s*(?:\((?P<args>[^)]*)\))?", db_type)
        if not match:
            return dict(data_type="text")
        base, args = match["base"], match["args"]
        data_type = self.dbt_to_sct.get(base, "text")
        if data_type == "decimal" and args:
            parts = [int(p) for p in args.split(",")]
            precision, scale = parts[0], parts[1] if len(parts) > 1 else 0
            if (precision, scale) == self.capabilities.wei_precision:
                return dict(data_type="wei")
            return dict(data_type="decimal", precision=precision, scale=scale)
        if data_type == "timestamp":
            column: TColumnType = dict(data_type="timestamp", timezone=base == "timestamptz")
            if args:
                column["precision"] = int(args)
            return column
        if data_type == "bigint":
            int_precision = {"tinyint": 8, "smallint": 16, "int": 32, "largeint": 128}.get(base)
            if int_precision:
                return dict(data_type="bigint", precision=int_precision)
            return dict(data_type="bigint")
        return dict(data_type=data_type)


class doris(Destination[DorisClientConfiguration, "DorisClient"]):
    spec = DorisClientConfiguration

    def _raw_capabilities(self) -> DestinationCapabilitiesContext:
        caps = DestinationCapabilitiesContext()
        caps.preferred_loader_file_format = "parquet"
        caps.supported_loader_file_formats = ["parquet", "jsonl", "model"]
        # the s3 table function reads columns by name only from parquet
        caps.preferred_staging_file_format = "parquet"
        caps.supported_staging_file_formats = ["parquet"]
        caps.type_mapper = DorisTypeMapper

        caps.escape_identifier = escape_doris_identifier
        caps.escape_literal = escape_doris_literal
        caps.format_datetime_literal = format_doris_datetime_literal
        # table names are case sensitive but column names are not
        caps.has_case_sensitive_identifiers = False
        caps.casefold_identifier = str
        caps.max_identifier_length = 64
        caps.max_column_identifier_length = 255
        caps.max_query_length = 8 * 1024 * 1024
        caps.is_max_query_length_in_bytes = True
        # default `string_type_length_soft_limit_bytes`
        caps.max_text_data_type_length = 1024 * 1024
        caps.is_max_text_data_type_length_in_bytes = True

        caps.supports_transactions = False
        caps.supports_ddl_transactions = False
        caps.supports_multiple_statements = False
        caps.supports_truncate_command = True
        caps.supports_clone_table = False
        caps.alter_add_multi_column = True
        caps.enforces_nulls_on_alter = False

        caps.schema_supports_numeric_precision = True
        caps.decimal_precision = (38, 9)
        caps.wei_precision = (38, 0)
        caps.timestamp_precision = 6
        caps.max_timestamp_precision = 6
        caps.supports_tz_aware_datetime = False
        caps.supports_session_timezone = False
        caps.supports_tz_aware_datetime_in_cast = False

        caps.supported_merge_strategies = ["delete-insert", "upsert", "insert-only", "cdc", "scd2"]
        caps.supported_replace_strategies = [
            "truncate-and-insert",
            "insert-from-staging",
            "staging-optimized",
        ]
        caps.sqlglot_dialect = "doris"
        return caps

    @property
    def client_class(self) -> Type["DorisClient"]:
        from dlt.destinations.impl.doris.doris import DorisClient

        return DorisClient

    def create_ibis_backend(
        self, client: "DorisClient", read_only: bool = False, schemas: "Sequence[Schema]" = ()
    ) -> "BaseBackend":
        """Create an ibis mysql backend connected to the Doris FE."""
        from dlt.destinations.impl.doris.sql_client import create_ibis_backend

        return create_ibis_backend(client.config.credentials, client.sql_client.dataset_name)

    def __init__(
        self,
        credentials: Union[DorisCredentials, str, Dict[str, Any]] = None,
        destination_name: str = None,
        environment: str = None,
        json_type: TJsonType = None,
        replication_num: Optional[int] = None,
        **kwargs: Any,
    ) -> None:
        """Configure the Apache Doris destination to use in a pipeline.

        All arguments provided here supersede other configuration sources such as environment
        variables and dlt config files.

        Args:
            credentials (Union[DorisCredentials, str, Dict[str, Any]], optional): Credentials to
                connect to the Doris frontend. Can be an instance of `DorisCredentials` or a
                connection string in the format `doris://user:password@host:9030/?http_port=8030`
            destination_name (str, optional): Name of the destination, can be used in config
                section to differentiate between multiple of the same type
            environment (str, optional): Environment of the destination
            json_type (TJsonType, optional): Doris type of `json` columns: `variant` (default) or
                `json`
            replication_num (int, optional): Number of replicas of created tables. Cluster
                default if not set.
            **kwargs (Any): Additional arguments passed to the destination config
        """
        super().__init__(
            credentials=credentials,
            destination_name=destination_name,
            environment=environment,
            json_type=json_type,
            replication_num=replication_num,
            **kwargs,
        )


doris.register()
