from types import SimpleNamespace

from pymysqlreplication.constants import FIELD_TYPE  # type: ignore[import-untyped]

from dlt.sources.mysql_replication.schema_history import (
    SchemaHistory,
    catalog_column,
    check_table_map,
    parse_ddl,
)


def _layout(history: SchemaHistory, table: str, lsn: int):
    version = history.version_at(table, lsn)
    if version is None or version["columns"] is None:
        return None
    return [(c["name"], c["type"], c["unsigned"], c["values"]) for c in version["columns"]]


def _history() -> SchemaHistory:
    history = SchemaHistory("db")
    history.seed(
        "t",
        [
            catalog_column("id", "int", "int unsigned", None),
            catalog_column("name", "varchar", "varchar(10)", "utf8mb4"),
            catalog_column("st", "enum", "enum('a','it''s','b,c')", "utf8mb4"),
        ],
        100,
    )
    return history


def test_catalog_column_labels_and_signedness() -> None:
    column = catalog_column("st", "enum", "enum('a','it''s','b,c')", "utf8mb4")
    assert column["values"] == ["a", "it's", "b,c"]
    assert catalog_column("id", "int", "int unsigned", None)["unsigned"] is True
    assert catalog_column("b", "varbinary", "varbinary(4)", None)["charset"] == "binary"


def test_alter_operations_build_versions() -> None:
    history = _history()
    history.apply_ddl("ALTER TABLE t ADD COLUMN x int AFTER id, ALGORITHM=INPLACE", "db", 200)
    history.apply_ddl(
        "ALTER TABLE `db`.`t` DROP COLUMN name, ADD INDEX ix (x),"
        " MODIFY st set('q','r') NOT NULL DEFAULT 'q' FIRST",
        "db",
        300,
    )
    history.apply_ddl(
        "alter table t change x y bigint unsigned comment 'after', rename column y to z",
        "other",  # qualified by the default schema of the statement
        400,
    )
    history.apply_ddl("ALTER TABLE db.t CHANGE x y bigint unsigned", "other", 400)
    history.apply_ddl("ALTER TABLE t ADD COLUMN p text, ADD COLUMN q decimal(10,2)", "db", 500)

    assert _layout(history, "t", 101) == [
        ("id", "int", True, None),
        ("name", "varchar", False, None),
        ("st", "enum", False, ["a", "it's", "b,c"]),
    ]
    assert _layout(history, "t", 201)[1] == ("x", "int", False, None)
    assert _layout(history, "t", 301) == [
        ("st", "set", False, ["q", "r"]),
        ("id", "int", True, None),
        ("x", "int", False, None),
    ]
    # the statement for `other`.`t` was ignored, the one for `db`.`t` applied
    assert _layout(history, "t", 401)[2] == ("y", "bigint", True, None)
    assert [c[0] for c in _layout(history, "t", 501)] == ["st", "id", "y", "p", "q"]


def test_replayed_ddl_is_applied_once() -> None:
    history = _history()
    history.apply_ddl("ALTER TABLE t ADD COLUMN x int", "db", 200)
    # the batch is read again from an earlier position
    history.apply_ddl("ALTER TABLE t ADD COLUMN x int", "db", 200)
    assert [c[0] for c in _layout(history, "t", 201)] == ["id", "name", "st", "x"]
    # a seed after the statement already holds it
    history.seed("u", [catalog_column("a", "int", "int", None)], 300)
    history.apply_ddl("ALTER TABLE u ADD COLUMN b int", "db", 250)
    assert [c[0] for c in _layout(history, "u", 301)] == ["a"]


def test_conflicts_and_unknown_statements_make_the_layout_unknown() -> None:
    history = _history()
    history.apply_ddl("ALTER TABLE t ADD COLUMN x2 int AFTER nope", "db", 200)
    assert _layout(history, "t", 201) is None
    history.apply_ddl("ALTER TABLE t ADD COLUMN x3 int", "db", 300)
    assert _layout(history, "t", 301) is None  # stays unknown

    history = _history()
    history.apply_ddl("ALTER TABLE t ADD COLUMN id int", "db", 200)  # exists
    assert _layout(history, "t", 201) is None

    history = _history()
    history.apply_ddl("ALTER TABLE t frobnicate", "db", 200)
    assert _layout(history, "t", 201) is None
    assert not history.seeded_after("t", 201)
    history.seed("t", [catalog_column("id", "int", "int", None)], 300)
    assert history.seeded_after("t", 201)


def test_table_statements() -> None:
    history = _history()
    assert history.apply_ddl("TRUNCATE TABLE t", "db", 200) == ["t"]
    assert history.apply_ddl("TRUNCATE other.t", "db", 210) == []
    history.apply_ddl(
        "CREATE TABLE IF NOT EXISTS n (id int NOT NULL AUTO_INCREMENT, b varbinary(3),"
        " c char(2) CHARACTER SET latin1, d text, PRIMARY KEY (id), KEY k (b))"
        " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        "db",
        300,
    )
    columns = history.version_at("n", 301)["columns"]
    assert [(c["name"], c["charset"]) for c in columns] == [
        ("id", None),
        ("b", "binary"),
        ("c", "latin1"),
        ("d", "utf8mb4"),
    ]
    history.apply_ddl("RENAME TABLE n TO n2", "db", 400)
    assert history.version_at("n", 401)["columns"] is None
    assert [c["name"] for c in history.version_at("n2", 401)["columns"]] == ["id", "b", "c", "d"]
    history.apply_ddl("CREATE TABLE n3 LIKE n2", "db", 500)
    assert len(history.version_at("n3", 501)["columns"]) == 4
    history.apply_ddl("DROP TABLE IF EXISTS `n3` /* generated by server */", "db", 600)
    assert history.version_at("n3", 601)["columns"] is None


def test_parse_ignores_other_statements() -> None:
    assert parse_ddl("CREATE INDEX i ON t (a)") == []
    assert parse_ddl("GRANT SELECT ON *.* TO x") == []
    assert parse_ddl("CREATE TEMPORARY TABLE x (a int)") == []
    assert parse_ddl("ALTER TABLE t ENGINE=InnoDB AUTO_INCREMENT=5")[0].payload == []
    statement = parse_ddl("/*!80000 ALTER TABLE t ADD COLUMN v json */")[0]
    assert statement.payload[0][1]["type"] == "json"


def test_statements_sqlglot_does_not_parse_make_the_named_table_unknown() -> None:
    history = _history()
    history.seed("u", [catalog_column("a", "int", "int", None)], 100)
    for i, query in enumerate(
        [
            "ALTER TABLE t PARTITION BY HASH(id) PARTITIONS 4",
            (
                "ALTER TABLE t ADD CONSTRAINT f FOREIGN KEY (a) REFERENCES u (a), CONVERT TO"
                " CHARACTER SET latin1"
            ),
        ]
    ):
        history.seed("t", [catalog_column("id", "int", "int", None)], 150 + i * 100)
        history.apply_ddl(query, "db", 200 + i * 100)
        assert _layout(history, "t", 201 + i * 100) is None
    # only the table the statement alters, not the one it references
    assert _layout(history, "u", 400) is not None


def test_online_schema_change_swap() -> None:
    """gh-ost: copy the table, alter the copy, swap both names in one statement."""
    history = _history()
    history.apply_ddl("CREATE TABLE `_t_gho` LIKE `t`", "db", 200)
    history.apply_ddl("ALTER TABLE `_t_gho` ADD COLUMN x int", "db", 300)
    history.apply_ddl(
        "RENAME TABLE `db`.`t` TO `db`.`_t_del`, `db`.`_t_gho` TO `db`.`t`", "db", 400
    )
    assert [c[0] for c in _layout(history, "t", 401)] == ["id", "name", "st", "x"]
    assert [c[0] for c in _layout(history, "_t_del", 401)] == ["id", "name", "st"]
    assert _layout(history, "_t_gho", 401) is None
    # read again: no change
    history.apply_ddl(
        "RENAME TABLE `db`.`t` TO `db`.`_t_del`, `db`.`_t_gho` TO `db`.`t`", "db", 400
    )
    assert [c[0] for c in _layout(history, "t", 401)] == ["id", "name", "st", "x"]


def test_prune_keeps_the_version_at_the_resume_position() -> None:
    history = _history()
    history.apply_ddl("ALTER TABLE t ADD COLUMN x int", "db", 200)
    history.apply_ddl("ALTER TABLE t ADD COLUMN y int", "db", 300)
    history.prune(250)
    assert [v["lsn"] for v in history.tables["t"]] == [200, 300]


def test_check_table_map() -> None:
    columns = [
        catalog_column("id", "int", "int unsigned", None),
        catalog_column("name", "varchar", "varchar(10)", "utf8mb4"),
    ]
    binlog = [SimpleNamespace(type=FIELD_TYPE.LONG), SimpleNamespace(type=FIELD_TYPE.VARCHAR)]
    assert check_table_map(columns, binlog, [True, False]).ok
    assert check_table_map(columns, binlog, []).ok  # no signedness in the event
    assert not check_table_map(columns, binlog, [False, False]).ok
    assert not check_table_map(columns, binlog[:1], []).ok
    swapped = [SimpleNamespace(type=FIELD_TYPE.VARCHAR), SimpleNamespace(type=FIELD_TYPE.LONG)]
    assert not check_table_map(columns, swapped, []).ok
