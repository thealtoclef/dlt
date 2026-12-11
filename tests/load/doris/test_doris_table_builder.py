from typing import Any, Dict, List

import pytest

import dlt
from dlt.common.schema import Schema
from dlt.common.schema.typing import TColumnSchema
from dlt.common.schema.utils import new_table
from dlt.common.utils import uniq_id
from dlt.destinations import doris
from dlt.destinations.adapters import doris_adapter
from dlt.destinations.impl.doris.configuration import DorisClientConfiguration, DorisCredentials
from dlt.destinations.impl.doris.doris import DorisClient, DorisMergeJob
from dlt.destinations.impl.doris.stream_load import make_label

from tests.load.utils import TABLE_UPDATE, empty_schema

# mark all tests as essential, do not remove
pytestmark = pytest.mark.essential


@pytest.fixture
def client(empty_schema: Schema) -> DorisClient:
    return create_client(empty_schema)


def create_client(schema: Schema, **config: Any) -> DorisClient:
    """Returns a client that does not connect."""
    credentials = DorisCredentials("doris://root:@localhost:9030/?http_port=8030")
    return doris().client(
        schema,
        DorisClientConfiguration(credentials=credentials, **config)._bind_dataset_name(
            f"test_{uniq_id()}"
        ),
    )


def add_table(
    client: DorisClient, columns: List[TColumnSchema], **hints: Any
) -> List[TColumnSchema]:
    table = new_table("event_test_table", columns=columns, **hints)
    client.schema.update_table(table)
    return columns


def test_credentials_native_representation() -> None:
    credentials = DorisCredentials(
        "doris://loader:pass@fe:9031/?http_port=8031&use_https=true&stream_load_url=http://be:8040"
    )
    assert credentials.port == 9031
    assert credentials.http_port == 8031
    assert credentials.use_https is True
    assert credentials.stream_load_url == "http://be:8040"
    assert credentials.get_http_base_url() == "https://fe:8031"
    assert "http_port=8031" in credentials.to_native_representation()


def test_create_duplicate_table(client: DorisClient) -> None:
    add_table(client, TABLE_UPDATE)
    sql = client._get_table_update_sql("event_test_table", TABLE_UPDATE, False)[0]
    assert sql.startswith("CREATE TABLE")
    assert "`col1` BIGINT NOT NULL" in sql
    assert "`col2` DOUBLE NOT NULL" in sql
    assert "`col3` BOOLEAN NOT NULL" in sql
    assert "`col4` DATETIME(6) NOT NULL" in sql
    assert "`col5` STRING NOT NULL" in sql
    assert "`col6` DECIMAL(38,9) NOT NULL" in sql
    assert "`col8` DECIMAL(38,0) NOT NULL" in sql
    assert "`col9` VARIANT NOT NULL" in sql
    assert "`col10` DATE NOT NULL" in sql
    assert "`col11` STRING NOT NULL" in sql
    assert "`col1_null` BIGINT NULL" in sql
    assert "`col1_precision` SMALLINT NOT NULL" in sql
    assert "`col4_precision` DATETIME(3) NOT NULL" in sql
    assert "`col6_precision` DECIMAL(6,2) NOT NULL" in sql
    # no key columns: a duplicate table without a sort key
    assert "KEY(" not in sql
    assert '"enable_duplicate_without_keys_by_default" = "true"' in sql
    assert "DISTRIBUTED BY RANDOM BUCKETS " in sql

    # json columns as binary json
    client = create_client(client.schema, json_type="json")
    sql = client._get_table_update_sql("event_test_table", TABLE_UPDATE, False)[0]
    assert "`col9` JSON NOT NULL" in sql


def test_create_unique_table_for_merge(client: DorisClient) -> None:
    columns: List[TColumnSchema] = [
        {"name": "payload", "data_type": "json", "nullable": True},
        {"name": "id", "data_type": "text", "nullable": True, "primary_key": True},
        {"name": "_dlt_id", "data_type": "text", "nullable": False, "row_key": True},
    ]
    add_table(client, columns, write_disposition="merge")
    sql = client._get_table_update_sql("event_test_table", columns, False)[0]
    # the key column comes first, as a not null varchar
    assert sql.index("`id` VARCHAR(65533) NOT NULL") < sql.index("`payload` VARIANT NULL")
    assert "UNIQUE KEY(`id`)" in sql
    assert "DISTRIBUTED BY HASH(`id`) BUCKETS " in sql
    assert '"enable_unique_key_merge_on_write" = "true"' in sql


def test_create_table_with_adapter_hints(client: DorisClient) -> None:
    @dlt.resource(columns={"id": {"data_type": "bigint"}, "created_at": {"data_type": "timestamp"}})
    def events() -> Any:
        yield {"id": 1, "created_at": "2026-01-01T00:00:00Z", "note": "x"}

    doris_adapter(
        events,
        table_model="unique",
        key_columns="id",
        auto_partition=("created_at", "month"),
        distribution=["id"],
        buckets=4,
        sequence_column="created_at",
        properties={"compression": "zstd"},
        column_types={"note": "VARCHAR(32)"},
    )
    schema = events.compute_table_schema()
    columns: List[TColumnSchema] = [
        {"name": "id", "data_type": "bigint", "nullable": True},
        {"name": "created_at", "data_type": "timestamp", "nullable": True},
        {"name": "note", "data_type": "text", "nullable": True, **schema["columns"]["note"]},
    ]
    table = new_table("event_test_table", columns=columns)
    table.update({k: v for k, v in schema.items() if k.startswith("x-doris")})  # type: ignore[typeddict-item]
    client.schema.update_table(table)

    sql = client._get_table_update_sql("event_test_table", columns, False)[0]
    # the partition column joins the keys
    assert "UNIQUE KEY(`id`, `created_at`)" in sql
    assert "`created_at` DATETIME(6) NOT NULL" in sql
    assert "`note` VARCHAR(32) NULL" in sql
    assert "AUTO PARTITION BY RANGE (date_trunc(`created_at`, 'month')) ()" in sql
    assert "DISTRIBUTED BY HASH(`id`) BUCKETS 4" in sql
    assert '"compression" = "zstd"' in sql
    assert '"function_column.sequence_col" = "created_at"' in sql

    # staging tables keep every row and are not partitioned
    with client.with_staging_dataset():
        sql = client._get_table_update_sql("event_test_table", columns, False)[0]
    assert "UNIQUE KEY" not in sql
    assert "PARTITION" not in sql


def test_alter_table_adds_nullable_columns(client: DorisClient) -> None:
    add_table(client, TABLE_UPDATE)
    sql = ";".join(client._get_table_update_sql("event_test_table", TABLE_UPDATE[:2], True))
    assert sql.startswith("ALTER TABLE")
    assert "ADD COLUMN `col1` BIGINT NULL" in sql


@pytest.mark.parametrize(
    "statement,expected",
    [
        (
            "DELETE FROM `d`.`t` as d WHERE EXISTS (SELECT 1 FROM s WHERE d.id = s.id);",
            (
                "INSERT OVERWRITE TABLE `d`.`t` SELECT d.* FROM `d`.`t` AS d WHERE NOT"
                " COALESCE((EXISTS (SELECT 1 FROM s WHERE d.id = s.id)), FALSE)"
            ),
        ),
        (
            "DELETE FROM `d`.`t`\n WHERE id IN (SELECT id FROM s)",
            (
                "INSERT OVERWRITE TABLE `d`.`t` SELECT * FROM `d`.`t` WHERE NOT COALESCE((id IN"
                " (SELECT id FROM s)), FALSE)"
            ),
        ),
        ("DELETE FROM `d`.`other` WHERE x = 1", "DELETE FROM `d`.`other` WHERE x = 1"),
        ("INSERT INTO `d`.`t` SELECT 1", "INSERT INTO `d`.`t` SELECT 1"),
    ],
    ids=["aliased_delete", "plain_delete", "unique_table", "not_a_delete"],
)
def test_rewrite_duplicate_table_delete(statement: str, expected: str) -> None:
    assert DorisMergeJob._rewrite_duplicate_table_delete(statement, {"`d`.`t`"}) == expected


def test_make_label() -> None:
    label = make_label("dlt", "1712.1", "table", "a1b2", "db")
    assert label == "dlt_1712_1_table_a1b2_db"
    # labels are sanitized and capped at 128 characters, staying unique
    long_label = make_label("dlt", "x" * 200)
    assert len(long_label) <= 128
    assert long_label != make_label("dlt", "x" * 199)
    assert make_label("dlt", "ä b/c") == make_label("dlt", "ä b/c")


def test_doris_capabilities() -> None:
    caps: Dict[str, Any] = dict(doris().capabilities())
    assert caps["preferred_loader_file_format"] == "parquet"
    assert caps["supported_loader_file_formats"][:2] == ["parquet", "jsonl"]
    assert caps["supported_merge_strategies"] == [
        "delete-insert",
        "upsert",
        "insert-only",
        "cdc",
        "scd2",
    ]
    assert caps["sqlglot_dialect"] == "doris"
