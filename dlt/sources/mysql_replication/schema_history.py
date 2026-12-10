"""Column layouts of MySQL tables along the binlog, from the DDL statements in it.

With the default `binlog_row_metadata=MINIMAL`, row events carry column types, signedness and
character sets, but no column names and no ENUM/SET labels. The catalog
(`INFORMATION_SCHEMA`) has them for the current table only: after an `ALTER TABLE`, rows
logged before it would get the names of the new layout. Like Debezium, the replication keeps
a history of the layouts: it is seeded from the catalog at a known binlog position and every
DDL statement read from the binlog after that position is applied to it.

Each layout is a version valid from a binlog position (LSN) on. A DDL statement creates a new
version; a version that exists for a later position means the statement was applied already
(a batch read again), so applying is idempotent. A statement that cannot be parsed, or that
conflicts with the layout (adds a column that exists, drops one that does not), makes the
layout unknown. So does a table map event whose column types do not match the layout. Rows of
a table with an unknown layout are not replicated: the table is snapshotted again, which seeds
a new layout from the catalog.
"""

import contextlib
import copy
import logging
import re
from typing import Any, Dict, Iterator, List, NamedTuple, Optional, Sequence, Tuple

import sqlglot
from dlt.common import logger
from pymysqlreplication.constants import FIELD_TYPE  # type: ignore[import-untyped]
from sqlglot import exp
from sqlglot.tokens import TokenType

TColumn = Dict[str, Any]
"""`name`, `type` (as INFORMATION_SCHEMA.COLUMNS.DATA_TYPE), `unsigned`, `values` (ENUM and
SET labels) and `charset`. `type` is None when unknown."""
TVersion = Dict[str, Any]
"""`lsn` from which the layout is valid, `columns` (None if unknown) and `seed` (read from
the catalog together with a snapshot of the table)."""

SCHEMA_HISTORY_STATE_KEY = "schema_history"

# binlog column types of each catalog data type
_BINLOG_TYPES: Dict[str, Tuple[int, ...]] = {
    "tinyint": (FIELD_TYPE.TINY,),
    "smallint": (FIELD_TYPE.SHORT,),
    "mediumint": (FIELD_TYPE.INT24,),
    "int": (FIELD_TYPE.LONG,),
    "bigint": (FIELD_TYPE.LONGLONG,),
    "float": (FIELD_TYPE.FLOAT,),
    "double": (FIELD_TYPE.DOUBLE,),
    "decimal": (FIELD_TYPE.NEWDECIMAL, FIELD_TYPE.DECIMAL),
    "date": (FIELD_TYPE.DATE, FIELD_TYPE.NEWDATE),
    "time": (FIELD_TYPE.TIME, FIELD_TYPE.TIME2),
    "datetime": (FIELD_TYPE.DATETIME, FIELD_TYPE.DATETIME2),
    "timestamp": (FIELD_TYPE.TIMESTAMP, FIELD_TYPE.TIMESTAMP2),
    "year": (FIELD_TYPE.YEAR,),
    "char": (FIELD_TYPE.STRING,),
    "binary": (FIELD_TYPE.STRING,),
    "varchar": (FIELD_TYPE.VARCHAR, FIELD_TYPE.VAR_STRING),
    "varbinary": (FIELD_TYPE.VARCHAR, FIELD_TYPE.VAR_STRING),
    "enum": (FIELD_TYPE.ENUM, FIELD_TYPE.STRING),
    "set": (FIELD_TYPE.SET, FIELD_TYPE.STRING),
    "json": (FIELD_TYPE.JSON,),
    "bit": (FIELD_TYPE.BIT,),
}
for _t in (
    "tinyblob",
    "blob",
    "mediumblob",
    "longblob",
    "tinytext",
    "text",
    "mediumtext",
    "longtext",
):
    _BINLOG_TYPES[_t] = (FIELD_TYPE.BLOB,)
for _t in (
    "geometry",
    "point",
    "linestring",
    "polygon",
    "multipoint",
    "multilinestring",
    "multipolygon",
    "geometrycollection",
    "geomcollection",
):
    _BINLOG_TYPES[_t] = (FIELD_TYPE.GEOMETRY,)

_NUMERIC_TYPES = {"tinyint", "smallint", "mediumint", "int", "bigint", "float", "double", "decimal"}
_BINARY_TYPES = {"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob"}
_CHARACTER_TYPES = {
    "char",
    "varchar",
    "tinytext",
    "text",
    "mediumtext",
    "longtext",
    "enum",
    "set",
}

# ---------------------------------------------------------------------------------------------
# catalog


def catalog_column(name: str, data_type: str, column_type: str, charset: Optional[str]) -> TColumn:
    """A layout column from INFORMATION_SCHEMA.COLUMNS."""
    data_type = data_type.lower()
    column_type = column_type.lower()
    values: Optional[List[str]] = None
    if data_type in ("enum", "set"):
        values = _parse_labels(column_type)
    return {
        "name": name,
        "type": data_type,
        "unsigned": "unsigned" in column_type.split(),
        "values": values,
        "charset": "binary" if data_type in _BINARY_TYPES else charset,
    }


def _parse_labels(column_type: str) -> List[str]:
    """Labels of `enum('a','b')` or `set('a','b')`, parsed by sqlglot."""
    with _quiet_sqlglot():
        data_type = exp.DataType.build(column_type, dialect="mysql")
    return [e.this for e in data_type.expressions if isinstance(e, exp.Literal) and e.is_string]


# ---------------------------------------------------------------------------------------------
# history


class SchemaHistory:
    """Layout versions per table of one schema, kept in the pipeline state."""

    def __init__(self, schema_name: str, tables: Optional[Dict[str, List[TVersion]]] = None):
        self.schema_name = schema_name
        self.tables: Dict[str, List[TVersion]] = copy.deepcopy(tables or {})

    def copy(self) -> "SchemaHistory":
        return SchemaHistory(self.schema_name, self.tables)

    def to_state(self) -> Dict[str, List[TVersion]]:
        return copy.deepcopy(self.tables)

    def seed(
        self, table_name: str, columns: Optional[List[TColumn]], lsn: int, seed: bool = True
    ) -> None:
        """Adds a layout read from the catalog at binlog position `lsn` (or earlier)."""
        versions = self.tables.setdefault(table_name, [])
        versions[:] = [v for v in versions if v["lsn"] < lsn]
        versions.append({"lsn": lsn, "columns": copy.deepcopy(columns), "seed": seed})

    def version_at(self, table_name: str, lsn: int) -> Optional[TVersion]:
        """The layout of events at `lsn`: the last version from before it."""
        found = None
        for version in self.tables.get(table_name, []):
            if version["lsn"] < lsn:
                found = version
            else:
                break
        return found

    def seeded_after(self, table_name: str, lsn: int) -> bool:
        """Whether a snapshot taken after `lsn` replaced the table."""
        return any(v["seed"] and v["lsn"] >= lsn for v in self.tables.get(table_name, []))

    def mark_unknown(self, table_name: str, lsn: int, reason: str) -> None:
        latest = self.tables.get(table_name, [])
        if latest and latest[-1]["lsn"] >= lsn:
            return
        logger.warning(
            f"Column layout of {self.schema_name}.{table_name} is unknown from binlog position"
            f" {lsn}: {reason}"
        )
        self._set(table_name, lsn, None)

    def _set(self, table_name: str, lsn: int, columns: Optional[List[TColumn]]) -> None:
        """Adds the layout valid from `lsn`; replaces one of the same statement."""
        versions = self.tables.setdefault(table_name, [])
        if versions and versions[-1]["lsn"] == lsn and not versions[-1]["seed"]:
            versions[-1]["columns"] = columns
        else:
            versions.append({"lsn": lsn, "columns": columns, "seed": False})

    def _applied(self, table_name: str, lsn: int) -> bool:
        versions = self.tables.get(table_name)
        return bool(versions) and versions[-1]["lsn"] >= lsn

    def _current(self, table_name: str) -> Optional[List[TColumn]]:
        versions = self.tables.get(table_name)
        if not versions:
            return None
        columns: Optional[List[TColumn]] = versions[-1]["columns"]
        return copy.deepcopy(columns)

    def prune(self, lsn: int) -> None:
        """Drops versions that no event from `lsn` on uses."""
        for _table_name, versions in list(self.tables.items()):
            keep_from = 0
            for i, version in enumerate(versions):
                if version["lsn"] < lsn:
                    keep_from = i
            del versions[:keep_from]

    # -- DDL ----------------------------------------------------------------------------------

    def apply_ddl(self, query: str, default_schema: Optional[str], lsn: int) -> List[str]:
        """Applies a DDL statement logged at `lsn`. Returns the tables it truncated.

        A statement that sqlglot cannot parse makes the layout of the table it names unknown.
        """
        try:
            statements = parse_ddl(query)
        except Exception as ex:  # also a parser bug: it must not stop the replication
            reason = f"statement not understood ({ex}): {query!r}"
            for schema, table_name in statement_tables(query):
                if (schema or default_schema) == self.schema_name and not self._applied(
                    table_name, lsn
                ):
                    self._unknown(table_name, lsn, reason)
            return []

        def here(table: Tuple[Optional[str], str]) -> bool:
            return (table[0] or default_schema) == self.schema_name

        # tables with a version at or after `lsn` hold the statement already (a batch read
        # again, or a later snapshot); decided once, as one statement can rename twice
        done = {
            table[1]
            for statement in statements
            for table in [
                *statement.tables,
                *([statement.rename_to] if statement.rename_to else []),
            ]
            if here(table) and self._applied(table[1], lsn)
        }
        truncated: List[str] = []
        for statement in statements:
            tables = [name for name in (t[1] for t in statement.tables if here(t))]
            if statement.kind == "truncate":
                truncated.extend(tables)
            elif statement.kind == "drop":
                for table_name in tables:
                    if table_name not in done and table_name in self.tables:
                        logger.warning(
                            f"Table {self.schema_name}.{table_name} was dropped; the"
                            " destination keeps its rows"
                        )
                        self._set(table_name, lsn, None)
            elif statement.kind == "create":
                if not tables or tables[0] in done:
                    continue
                payload = statement.payload
                columns: Optional[List[TColumn]]
                if isinstance(payload, tuple):  # CREATE TABLE ... LIKE
                    columns = self._current(payload[1]) if here(payload) else None
                else:
                    columns = payload
                if columns is None:
                    self._unknown(tables[0], lsn, f"columns not known from {query!r}")
                else:
                    self._set(tables[0], lsn, columns)
            elif statement.kind == "rename":
                old, new = statement.tables
                if here(new) and new[1] not in done:
                    columns = self._current(old[1]) if here(old) else None
                    if columns is None:
                        self._unknown(new[1], lsn, f"renamed from {old[1]} without a known layout")
                    else:
                        self._set(new[1], lsn, columns)
                if here(old) and old[1] not in done and old[1] in self.tables and old != new:
                    self._set(old[1], lsn, None)
            elif statement.kind == "alter":
                if not tables or tables[0] in done:
                    continue
                table_name = tables[0]
                columns = self._current(table_name)
                if columns is None:
                    self._unknown(table_name, lsn, f"altered without a known layout: {query!r}")
                    continue
                try:
                    columns = _alter(columns, statement.payload)
                except _Conflict as ex:
                    self._unknown(table_name, lsn, f"{ex} in {query!r}")
                    continue
                self._set(table_name, lsn, columns)
                new = statement.rename_to
                if new is not None and here(new) and new[1] != table_name and new[1] not in done:
                    self._set(new[1], lsn, copy.deepcopy(columns))
                    self._set(table_name, lsn, None)
        return truncated

    def _unknown(self, table_name: str, lsn: int, reason: str) -> None:
        logger.warning(
            f"Column layout of {self.schema_name}.{table_name} is unknown from binlog position"
            f" {lsn}: {reason}"
        )
        self._set(table_name, lsn, None)


# ---------------------------------------------------------------------------------------------
# table map verification


class TableMapCheck(NamedTuple):
    ok: bool
    reason: str


def check_table_map(
    columns: Sequence[TColumn], binlog_columns: Sequence[Any], unsigned: Sequence[bool]
) -> TableMapCheck:
    """Compares a layout with the columns of a table map event."""
    if len(columns) != len(binlog_columns):
        return TableMapCheck(
            False, f"{len(binlog_columns)} columns in the binlog, {len(columns)} in the layout"
        )
    for i, (column, binlog_column) in enumerate(zip(columns, binlog_columns)):
        expected = _BINLOG_TYPES.get(column["type"] or "")
        if expected and binlog_column.type not in expected:
            return TableMapCheck(
                False,
                f"column {i + 1} ({column['name']}) is {column['type']} in the layout but has"
                f" binlog type {binlog_column.type}",
            )
        if unsigned and column["type"] in _NUMERIC_TYPES and i < len(unsigned):
            if bool(unsigned[i]) != bool(column["unsigned"]):
                return TableMapCheck(
                    False, f"column {i + 1} ({column['name']}) differs in signedness"
                )
    return TableMapCheck(True, "")


# ---------------------------------------------------------------------------------------------
# DDL parser: sqlglot parses the statements, this maps them to layout operations


class _Statement(NamedTuple):
    kind: str  # alter, create, drop, rename, truncate, unparsed
    tables: List[Tuple[Optional[str], str]]
    payload: Any
    rename_to: Optional[Tuple[Optional[str], str]] = None


class _Conflict(Exception):
    pass


class _Unsupported(Exception):
    pass


_VERSION_COMMENT = re.compile(r"/\*!\d*(.*?)\*/", re.DOTALL)
"""`/*!80013 ... */`: statement text that MySQL runs, which sqlglot reads as a comment."""

_TABLE_STATEMENT = re.compile(r"^\s*(ALTER|CREATE|DROP|RENAME|TRUNCATE)\b", re.IGNORECASE)

# sqlglot data types as INFORMATION_SCHEMA.COLUMNS.DATA_TYPE, and whether they are unsigned
_DATA_TYPES: Dict[str, Tuple[str, bool]] = {
    "TINYINT": ("tinyint", False),
    "UTINYINT": ("tinyint", True),
    "SMALLINT": ("smallint", False),
    "USMALLINT": ("smallint", True),
    "MEDIUMINT": ("mediumint", False),
    "UMEDIUMINT": ("mediumint", True),
    "INT": ("int", False),
    "UINT": ("int", True),
    "BIGINT": ("bigint", False),
    "UBIGINT": ("bigint", True),
    "SERIAL": ("bigint", True),
    "BOOLEAN": ("tinyint", False),
    "FLOAT": ("float", False),
    "UFLOAT": ("float", True),
    "DOUBLE": ("double", False),
    "UDOUBLE": ("double", True),
    "DECIMAL": ("decimal", False),
    "UDECIMAL": ("decimal", True),
    "DATE": ("date", False),
    "TIME": ("time", False),
    "DATETIME": ("datetime", False),
    "TIMESTAMP": ("timestamp", False),
    "TIMESTAMPTZ": ("timestamp", False),
    "YEAR": ("year", False),
    "BIT": ("bit", False),
    "JSON": ("json", False),
    "CHAR": ("char", False),
    "NCHAR": ("char", False),
    "VARCHAR": ("varchar", False),
    "NVARCHAR": ("varchar", False),
    "BINARY": ("binary", False),
    "VARBINARY": ("varbinary", False),
    "TINYTEXT": ("tinytext", False),
    "TEXT": ("text", False),
    "MEDIUMTEXT": ("mediumtext", False),
    "LONGTEXT": ("longtext", False),
    "TINYBLOB": ("tinyblob", False),
    "BLOB": ("blob", False),
    "MEDIUMBLOB": ("mediumblob", False),
    "LONGBLOB": ("longblob", False),
    "ENUM": ("enum", False),
    "SET": ("set", False),
    "GEOMETRY": ("geometry", False),
}

# ALTER TABLE actions that do not change columns
_IGNORED_ACTIONS = (
    exp.AddConstraint,
    exp.AlterColumn,
    exp.AlterIndex,
    exp.DropPrimaryKey,
    exp.RenameIndex,
    exp.Property,
)


def parse_ddl(query: str) -> List[_Statement]:
    """Parses the table DDL statements that change columns. Other statements give []."""
    query = _VERSION_COMMENT.sub(r" \1 ", query)
    if not _TABLE_STATEMENT.match(query):
        return []
    rename = _parse_rename_tables(query)
    if rename is not None:
        return rename
    try:
        with _quiet_sqlglot():
            expressions = sqlglot.parse(query, read="mysql")
    except sqlglot.errors.SqlglotError as ex:
        raise _Unsupported(str(ex)) from ex
    statements: List[_Statement] = []
    for expression in expressions:
        if not isinstance(expression, exp.Expression):
            continue  # None; `_statement` handles only `Expression` subclasses
        if isinstance(expression, exp.Command):
            raise _Unsupported(f"sqlglot does not parse {query!r}")
        statements.extend(_statement(expression))
    return statements


def _statement(expression: exp.Expression) -> List[_Statement]:
    if isinstance(expression, exp.Alter):
        if (expression.args.get("kind") or "").upper() != "TABLE":
            return []
        ops: List[Tuple[Any, ...]] = []
        rename_to = None
        for action in expression.args.get("actions") or []:
            if isinstance(action, exp.ColumnDef):
                ops.append(("add", _column(action), _position(action)))
            elif isinstance(action, exp.ModifyColumn):
                definition = action.this
                old = action.args.get("rename_from")
                if old is None:
                    ops.append(("modify", _column(definition), _position(definition)))
                else:
                    ops.append(("change", old.name, _column(definition), _position(definition)))
            elif isinstance(action, exp.RenameColumn):
                ops.append(("rename", action.this.name, action.args["to"].name))
            elif isinstance(action, exp.Drop):
                if (action.args.get("kind") or "").upper() == "COLUMN":
                    dropped = action.args.get("tables") or [action.this]
                    ops.extend(("drop", column.name) for column in dropped)
            elif isinstance(action, exp.AlterRename):
                rename_to = _table(action.this)
            elif not isinstance(action, _IGNORED_ACTIONS):
                raise _Unsupported(f"ALTER TABLE action {action.sql('mysql')!r}")
        return [_Statement("alter", [_table(expression.this)], ops, rename_to)]
    if isinstance(expression, exp.Create):
        if (expression.args.get("kind") or "").upper() != "TABLE":
            return []
        properties = expression.args.get("properties")
        if properties is not None and properties.find(exp.TemporaryProperty):
            return []  # not logged in row-based replication
        target = expression.this
        table = _table(target.this if isinstance(target, exp.Schema) else target)
        like = expression.find(exp.LikeProperty)
        if like is not None:
            return [_Statement("create", [table], _table(like.this))]
        if expression.args.get("expression") is not None or not isinstance(target, exp.Schema):
            return [_Statement("create", [table], None)]  # columns of a query
        charset = _charset(properties)
        columns = []
        for definition in target.expressions:
            if not isinstance(definition, exp.ColumnDef):
                continue  # keys and constraints
            column = _column(definition)
            if column["charset"] is None and column["type"] in _CHARACTER_TYPES:
                column["charset"] = charset
            columns.append(column)
        return [_Statement("create", [table], columns)]
    if isinstance(expression, exp.Drop):
        if (expression.args.get("kind") or "").upper() != "TABLE" or expression.args.get(
            "temporary"
        ):
            return []
        tables = expression.args.get("tables") or [expression.this]
        return [_Statement("drop", [_table(t) for t in tables], None)]
    if isinstance(expression, exp.TruncateTable):
        return [_Statement("truncate", [_table(t) for t in expression.expressions], None)]
    return []


def _table(table: exp.Expression) -> Tuple[Optional[str], str]:
    return (table.args["db"].name if table.args.get("db") else None), table.name


def _position(definition: exp.ColumnDef) -> Optional[Tuple[str, Optional[str]]]:
    position = definition.args.get("position")
    if position is None:
        return None
    if (position.args.get("position") or "").upper() == "FIRST":
        return "first", None
    return "after", position.this.name


def _column(definition: exp.ColumnDef) -> TColumn:
    kind = definition.args.get("kind")
    if not isinstance(kind, exp.DataType):
        raise _Unsupported(f"column {definition.name} without a type")
    type_name = kind.this.name
    if type_name not in _DATA_TYPES:
        raise _Unsupported(f"column {definition.name}: type {kind.sql('mysql')}")
    data_type, unsigned = _DATA_TYPES[type_name]
    if data_type == "float" and kind.expressions:
        precision = kind.expressions[0].this
        if str(precision).isdigit() and int(str(precision)) > 24:
            data_type = "double"  # FLOAT(p) with p > 24 is a DOUBLE
    values = None
    if data_type in ("enum", "set"):
        values = [e.this for e in kind.expressions if isinstance(e, exp.Literal) and e.is_string]
    charset = _charset(definition)
    if data_type in _BINARY_TYPES:
        charset = "binary"
    elif data_type not in _CHARACTER_TYPES:
        charset = None
    return {
        "name": definition.name,
        "type": data_type,
        "unsigned": unsigned,
        "values": values,
        "charset": charset,
    }


def _charset(node: Optional[exp.Expression]) -> Optional[str]:
    """Character set of a column definition or table properties, also from a collation."""
    if node is None:
        return None
    charset = None
    for found in node.find_all(exp.CharacterSetColumnConstraint, exp.CharacterSetProperty):
        charset = found.this.name.lower()
    if charset is None:
        for found in node.find_all(exp.CollateColumnConstraint, exp.CollateProperty):
            collation = found.this.name.lower()
            charset = "binary" if collation == "binary" else collation.split("_")[0]
    return "utf8mb3" if charset == "utf8" else charset


def _parse_rename_tables(query: str) -> Optional[List[_Statement]]:
    """`RENAME TABLE a TO b, c TO d`, which sqlglot does not parse, from sqlglot's tokens.

    Online schema change tools (gh-ost, pt-online-schema-change) swap tables with it.
    """
    match = re.match(r"\s*RENAME\s+TABLES?\b", query, re.IGNORECASE)
    if match is None:
        return None
    # the tokenizer reads the text after RENAME as one string: tokenize the rest
    tokens = [t for t in sqlglot.tokenize(query[match.end() :], read="mysql") if t.text != ";"]
    names = (TokenType.VAR, TokenType.IDENTIFIER)
    i, statements = 0, []

    def name() -> Tuple[Optional[str], str]:
        nonlocal i
        if i >= len(tokens) or tokens[i].token_type not in names:
            raise _Unsupported(f"RENAME TABLE in {query!r}")
        first = tokens[i].text
        i += 1
        if i + 1 < len(tokens) and tokens[i].token_type == TokenType.DOT:
            i += 2
            return first, tokens[i - 1].text
        return None, first

    while True:
        old = name()
        if i >= len(tokens) or tokens[i].text.upper() != "TO":
            raise _Unsupported(f"RENAME TABLE in {query!r}")
        i += 1
        statements.append(_Statement("rename", [old, name()], None))
        if i >= len(tokens):
            return statements
        if tokens[i].token_type != TokenType.COMMA:
            raise _Unsupported(f"RENAME TABLE in {query!r}")
        i += 1


def statement_tables(query: str) -> List[Tuple[Optional[str], str]]:
    """Tables a table statement names (`ALTER TABLE x`, `DROP TABLE x, y`, `RENAME TABLE a TO
    b`, `TRUNCATE x`), read from sqlglot's tokens for statements sqlglot does not parse."""
    query = _VERSION_COMMENT.sub(r" \1 ", query)
    match = _TABLE_STATEMENT.match(query)
    if match is None:
        return []
    try:
        # without the verb: the tokenizer reads the text after some verbs as one string
        tokens = sqlglot.tokenize(query[match.end() :], read="mysql")
    except sqlglot.errors.SqlglotError:
        return []
    names = (TokenType.VAR, TokenType.IDENTIFIER)
    skip = {"IF", "NOT", "EXISTS", "TEMPORARY", "TABLE", "TABLES", "IGNORE", "ONLINE"}
    tables: List[Tuple[Optional[str], str]] = []
    i = 0
    while i < len(tokens) and tokens[i].text.upper() in skip:
        i += 1
    while i < len(tokens) and tokens[i].token_type in names:
        if i + 2 < len(tokens) and tokens[i + 1].token_type == TokenType.DOT:
            tables.append((tokens[i].text, tokens[i + 2].text))
            i += 3
        else:
            tables.append((None, tokens[i].text))
            i += 1
        # the lists of DROP TABLE and RENAME TABLE
        if i < len(tokens) and tokens[i].text.upper() == "TO":
            i += 1
        elif i < len(tokens) and tokens[i].token_type == TokenType.COMMA:
            i += 1
        else:
            break
    return tables


@contextlib.contextmanager
def _quiet_sqlglot() -> Iterator[None]:
    """sqlglot logs a warning for each statement it falls back to a Command for."""
    sqlglot_logger = logging.getLogger("sqlglot")
    level = sqlglot_logger.level
    sqlglot_logger.setLevel(logging.ERROR)
    try:
        yield
    finally:
        sqlglot_logger.setLevel(level)


def _alter(columns: List[TColumn], ops: List[Tuple[Any, ...]]) -> List[TColumn]:
    """Applies ALTER TABLE operations. Raises `_Conflict` when they do not fit the layout."""

    def index(name: str) -> int:
        for i, column in enumerate(columns):
            if column["name"].lower() == name.lower():
                return i
        return -1

    def place(column: TColumn, position: Optional[Tuple[str, Optional[str]]]) -> None:
        if position is None:
            columns.append(column)
        elif position[0] == "first":
            columns.insert(0, column)
        else:
            after = index(position[1])
            if after < 0:
                raise _Conflict(f"column {position[1]} for AFTER does not exist")
            columns.insert(after + 1, column)

    def inherit_charset(new: TColumn, old: Optional[TColumn]) -> TColumn:
        if new["charset"] is None and new["type"] in _CHARACTER_TYPES and old is not None:
            if old["type"] in _CHARACTER_TYPES:
                new["charset"] = old["charset"]
        return new

    for op in ops:
        kind = op[0]
        if kind == "add":
            column, position = op[1], op[2]
            if index(column["name"]) >= 0:
                raise _Conflict(f"column {column['name']} exists")
            place(column, position)
        elif kind == "drop":
            i = index(op[1])
            if i < 0:
                raise _Conflict(f"column {op[1]} does not exist")
            del columns[i]
        elif kind in ("modify", "change"):
            old_name = op[1]["name"] if kind == "modify" else op[1]
            column = op[1] if kind == "modify" else op[2]
            position = op[2] if kind == "modify" else op[3]
            i = index(old_name)
            if i < 0:
                raise _Conflict(f"column {old_name} does not exist")
            if column["name"].lower() != old_name.lower() and index(column["name"]) >= 0:
                raise _Conflict(f"column {column['name']} exists")
            column = inherit_charset(column, columns[i])
            if position is None:
                columns[i] = column
            else:
                del columns[i]
                place(column, position)
        elif kind == "rename":
            i = index(op[1])
            if i < 0:
                raise _Conflict(f"column {op[1]} does not exist")
            if op[2].lower() != op[1].lower() and index(op[2]) >= 0:
                raise _Conflict(f"column {op[2]} exists")
            columns[i] = {**columns[i], "name": op[2]}
        elif kind == "convert":
            for column in columns:
                if column["type"] in _CHARACTER_TYPES:
                    column["charset"] = op[1]
    return columns
