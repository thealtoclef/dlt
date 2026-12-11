import datetime  # noqa: I251
import re
import sys
import threading
from contextlib import contextmanager
from typing import (
    TYPE_CHECKING,
    Any,
    AnyStr,
    ClassVar,
    Dict,
    Iterator,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
)

import pymysql
import pymysql.connections
import pymysql.constants
import pymysql.cursors

from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.dataset import DBApiCursor
from dlt.common.time import normalize_timezone
from dlt.destinations.exceptions import (
    DatabaseTerminalException,
    DatabaseTransientException,
    DatabaseUndefinedRelation,
)
from dlt.destinations.impl.doris.configuration import DorisCredentials
from dlt.destinations.sql_client import (
    DBApiCursorImpl,
    SqlClientBase,
    raise_database_error,
    raise_open_connection_error,
)
from dlt.destinations.typing import DBApi, DBTransaction


if TYPE_CHECKING:
    from dlt.common.libs.ibis import BaseBackend


_MYSQLDB_IMPORT_LOCK = threading.Lock()


class DorisIbisConnection(pymysql.connections.Connection):
    """A pymysql connection that reports the autocommit mode it was opened with, Doris does
    not send it in the server status"""

    def get_autocommit(self) -> bool:
        return bool(self.autocommit_mode)


def create_ibis_backend(credentials: DorisCredentials, database: str) -> "BaseBackend":
    """Creates an ibis mysql backend on a pymysql connection to the Doris FE."""
    from dlt.helpers.ibis import ibis  # noqa: F401

    try:
        from ibis.backends.mysql import Backend
    except ImportError:
        # the ibis mysql backend imports mysqlclient, pymysql is its drop-in replacement
        with _MYSQLDB_IMPORT_LOCK:
            saved_modules = {k: sys.modules.get(k) for k in ("MySQLdb", "MySQLdb.constants")}
            sys.modules["MySQLdb"] = pymysql
            sys.modules["MySQLdb.constants"] = pymysql.constants
            try:
                from ibis.backends.mysql import Backend
            finally:
                for name, module in saved_modules.items():
                    if module is None:
                        sys.modules.pop(name, None)
                    else:
                        sys.modules[name] = module

    conn = DorisIbisConnection(
        host=credentials.host,
        port=credentials.port,
        user=credentials.username,
        password=credentials.password or "",
        database=database,
        connect_timeout=credentials.connect_timeout,
        autocommit=True,
    )
    return Backend.from_connection(conn)


class DorisCursorImpl(DBApiCursorImpl):
    """Returns a list of rows, pymysql returns a tuple of rows"""

    def fetchall(self, *args: Any, **kwargs: Any) -> List[Tuple[Any, ...]]:
        return list(self.native_cursor.fetchall(*args, **kwargs))

    def fetchmany(self, *args: Any, **kwargs: Any) -> List[Tuple[Any, ...]]:
        return list(self.native_cursor.fetchmany(*args, **kwargs))


UNDEFINED_RELATION_RE = re.compile(
    r"unknown (database|table|catalog)|(database|table) \[[^\]]*\] does not exist"
    r"|(database|table) '[^']*' doesn't exist|database doesn't exist",
    re.IGNORECASE,
)
TRANSIENT_MARKERS = (
    "timeout",
    "timed out",
    "try again",
    "too many versions",
    "rpc failed",
    "lost connection",
    "be is not alive",
    "no available backend",
    "mem_alloc_failed",
    "mem_limit_exceeded",
)
SYNTAX_ERROR_MARKERS = (
    "mismatched input",
    "extraneous input",
    "no viable alternative",
    "syntax error",
)
CONNECTION_ERROR_CODES = {2003, 2006, 2013, 2055}


class DorisSqlClient(SqlClientBase[pymysql.connections.Connection], DBTransaction):
    dbapi: ClassVar[DBApi] = pymysql

    def __init__(
        self,
        dataset_name: str,
        staging_dataset_name: str,
        credentials: DorisCredentials,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        super().__init__(None, dataset_name, staging_dataset_name, capabilities)
        self._conn: pymysql.connections.Connection = None
        self.credentials = credentials
        self.temp_table_properties: Dict[str, str] = {}
        """Properties of the tables that merge jobs create in the staging dataset"""
        self.duplicate_tables: Set[str] = set()
        """Qualified names of `DUPLICATE` tables of the table chain of the generated merge job"""
        self.upsert_tables: Set[str] = set()
        """Qualified names of `UNIQUE` tables keyed by the merge key, an insert replaces rows"""

    def open_connection(self) -> pymysql.connections.Connection:
        self._conn = pymysql.connect(
            host=self.credentials.host,
            port=self.credentials.port,
            user=self.credentials.username,
            password=self.credentials.password or "",
            autocommit=True,
            charset="utf8mb4",
            connect_timeout=self.credentials.connect_timeout,
            read_timeout=self.credentials.read_timeout,
            # `DATETIME` holds no timezone, values are written and read in UTC
            init_command="SET time_zone = '+00:00'",
        )
        self._use_dataset()
        return self._conn

    def _use_dataset(self) -> None:
        """Makes the dataset the default database so unqualified table names resolve in it."""
        try:
            with self._conn.cursor() as curr:
                curr.execute(f"USE {self.fully_qualified_dataset_name()}")
        except pymysql.Error:
            # the dataset does not exist yet
            pass

    @raise_open_connection_error
    def close_connection(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None

    @contextmanager
    def begin_transaction(self) -> Iterator[DBTransaction]:
        # doris transactions cover only inserts, all other statements autocommit
        yield self

    def commit_transaction(self) -> None:
        pass

    def rollback_transaction(self) -> None:
        pass

    @property
    def native_connection(self) -> pymysql.connections.Connection:
        return self._conn

    def has_dataset(self) -> bool:
        rows = self.execute_sql(
            "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
            self.make_qualified_table_name_path(None, quote=False)[-1],
        )
        return len(rows) > 0

    def create_dataset(self) -> None:
        self.execute_sql(f"CREATE DATABASE {self.fully_qualified_dataset_name()}")
        self._use_dataset()

    def drop_dataset(self) -> None:
        self.execute_sql(f"DROP DATABASE {self.fully_qualified_dataset_name()}")

    def execute_sql(
        self, sql: AnyStr, *args: Any, **kwargs: Any
    ) -> Optional[Sequence[Sequence[Any]]]:
        with self.execute_query(sql, *args, **kwargs) as curr:
            if curr.description is None:
                return None
            return curr.fetchall()

    @contextmanager
    @raise_database_error
    def execute_query(self, query: AnyStr, *args: Any, **kwargs: Any) -> Iterator[DBApiCursor]:
        self._ensure_native_conn()
        db_args: Any = None
        if args:
            db_args = tuple(self._to_db_arg(a) for a in args)
        elif kwargs:
            db_args = {k: self._to_db_arg(v) for k, v in kwargs.items()}
        with self._conn.cursor() as curr:
            curr.execute(query, db_args)
            yield DorisCursorImpl(curr)

    @staticmethod
    def _to_db_arg(value: Any) -> Any:
        # pymysql renders aware datetimes without converting them to the session timezone
        if isinstance(value, datetime.datetime) and value.tzinfo is not None:
            return normalize_timezone(value, timezone=False)
        return value

    def _get_information_schema_components(self, *tables: str) -> Tuple[str, str, List[str]]:
        # databases act as schemas in information schema
        components = super()._get_information_schema_components(*tables)
        return (None, components[1], components[2])

    @classmethod
    def _make_database_exception(cls, ex: Exception) -> Exception:
        if isinstance(ex, pymysql.Error):
            code = ex.args[0] if ex.args and isinstance(ex.args[0], int) else None
            msg = str(ex).lower()
            if UNDEFINED_RELATION_RE.search(msg):
                return DatabaseUndefinedRelation(ex)
            if isinstance(ex, (pymysql.InterfaceError,)) or code in CONNECTION_ERROR_CODES:
                return DatabaseTransientException(ex)
            if isinstance(ex, pymysql.OperationalError) and any(
                marker in msg for marker in TRANSIENT_MARKERS + SYNTAX_ERROR_MARKERS
            ):
                return DatabaseTransientException(ex)
            return DatabaseTerminalException(ex)
        if isinstance(ex, (TypeError, KeyError)):
            # pymysql raises those when query parameters do not match the placeholders
            return DatabaseTransientException(pymysql.ProgrammingError(str(ex)))
        return ex

    @staticmethod
    def is_dbapi_exception(ex: Exception) -> bool:
        return isinstance(ex, pymysql.Error)
