from types import SimpleNamespace
from typing import Any, List, Optional

import pytest
from psycopg2.extras import StopReplication

from dlt.sources.pg_replication.decoders import ColumnData, Delete, Insert, Update
from dlt.sources.pg_replication.helpers import (
    ColumnInfo,
    MessageConsumer,
    build_column_hints,
    build_snapshot_query,
)
from dlt.sources.pg_replication.schema_types import (
    interval_to_seconds,
    parse_array,
    to_dlt_column_type,
    to_dlt_val,
)


def test_parse_array() -> None:
    assert parse_array("{}") == []
    assert parse_array("{1,2,NULL}", int) == [1, 2, None]
    assert parse_array('{a,"b c","d\\"e",NULL,"NULL"}') == ["a", "b c", 'd"e', None, "NULL"]
    assert parse_array("{{1,2},{3,4}}", int) == [[1, 2], [3, 4]]
    assert parse_array("[0:1]={5,6}", int) == [5, 6]


@pytest.mark.parametrize(
    "value,seconds",
    [
        ("00:30:00", 1800),
        ("1 day 02:00:00", 93600),
        ("-1 days +02:00:00", -79200),
        ("1 year 2 mons", 365.25 * 86400 + 60 * 86400),
        ("-00:00:01.5", -1.5),
        ("3 days", 3 * 86400),
    ],
)
def test_interval_to_seconds(value: str, seconds: float) -> None:
    assert interval_to_seconds(value) == pytest.approx(seconds)


def test_to_dlt_val() -> None:
    assert to_dlt_val(None, "text", "u", False) is None
    assert to_dlt_val(None, "bigint", "n", True) == 0
    assert to_dlt_val("{1,2}", "json", "t", False, 1007, "bigint") == [1, 2]
    assert to_dlt_val("{t,f}", "json", "t", False, 1000, "bool") == [True, False]
    assert to_dlt_val("{1.5,2}", "json", "t", False, 1231, "decimal") == [1.5, 2]
    assert to_dlt_val("01:00:00", "double", "t", False, 1186) == 3600
    assert to_dlt_val('{"a": 1}', "json", "t", False, 3802) == {"a": 1}
    assert to_dlt_val("1.5", "double", "t", False, 700) == 1.5


def test_column_types() -> None:
    assert to_dlt_column_type(700, -1) == {"data_type": "double"}
    assert to_dlt_column_type(1186, -1) == {"data_type": "double"}
    assert to_dlt_column_type(1007, -1, is_array=True) == {"data_type": "json"}
    assert to_dlt_column_type(1114, 3)["precision"] == 3


COLUMNS_INFO = {
    "t": [
        ColumnInfo("id", 23, -1, "int4", False, 0, "primary key"),
        ColumnInfo("tags", 1009, -1, "_text", True, 25, None),
        ColumnInfo("dur", 1186, -1, "interval", False, 0, None),
        ColumnInfo("mood", 99999, -1, "mood_enum", False, 0, " "),
    ]
}


def test_build_column_hints_and_snapshot_query() -> None:
    hints = build_column_hints(COLUMNS_INFO)["t"]
    assert hints["id"]["data_type"] == "bigint"
    assert hints["id"]["description"] == "primary key"
    assert hints["tags"]["data_type"] == "json"
    assert hints["dur"]["data_type"] == "double"
    assert hints["mood"]["data_type"] == "text"
    assert "description" not in hints["mood"]

    query = build_snapshot_query("t", "s", COLUMNS_INFO["t"])
    assert (
        query
        == 'SELECT "id", to_jsonb("tags") AS "tags", EXTRACT(EPOCH FROM "dur")::float8 AS "dur",'
        ' "mood"::text AS "mood" FROM "s"."t"'
    )


def _relation(relation_id: int, table: str, namespace: str = "s") -> Any:
    columns = [
        SimpleNamespace(name="id", type_id=23, atttypmod=-1),
        SimpleNamespace(name="doc", type_id=25, atttypmod=-1),
    ]
    return SimpleNamespace(
        relation_id=relation_id, namespace=namespace, relation_name=table, columns=columns
    )


def _tuple(*values: Optional[str]) -> Any:
    return SimpleNamespace(
        column_data=[
            ColumnData(
                col_data_category="u" if v == "<u>" else ("n" if v is None else "t"),
                col_data=None if v in (None, "<u>") else v,
            )
            for v in values
        ]
    )


def _change(
    cls: type, relation_id: int, new: Any = None, old: Any = None, old_kind: Optional[str] = None
) -> Any:
    msg: Any = object.__new__(cls)
    msg.relation_id = relation_id
    msg.new_tuple = new
    msg.old_tuple = old
    msg.optional_tuple_identifier = old_kind
    return msg


def _consumer(batch_size: int = 100) -> MessageConsumer:
    consumer = MessageConsumer(tables=["t"], end_lsn=1000, batch_size=batch_size, schema_name="s")
    consumer._pk_cache["t"] = ["id"]
    consumer.last_commit_ts = None
    return consumer


def _rows(consumer: MessageConsumer) -> List[List[Any]]:
    return [segment.items[1:] for segment in consumer.segments]


def test_consumer_skips_tables_not_replicated() -> None:
    consumer = _consumer()
    consumer.process_relation(_relation(1, "t"))
    consumer.process_relation(_relation(2, "other"))
    consumer.process_relation(_relation(3, "t", namespace="other_schema"))
    consumer.process_change(_change(Insert, 1, new=_tuple("1", "a")), 10)
    consumer.process_change(_change(Insert, 2, new=_tuple("2", "b")), 11)
    consumer.process_change(_change(Insert, 3, new=_tuple("3", "c")), 12)
    assert _rows(consumer) == [[{"id": 1, "doc": "a", "_dlt_lsn": 10}]]


def test_consumer_unchanged_toast() -> None:
    consumer = _consumer()
    consumer.process_relation(_relation(1, "t"))
    # REPLICA IDENTITY FULL: value comes from the old row
    consumer.process_change(
        _change(Update, 1, new=_tuple("1", "<u>"), old=_tuple("1", "big"), old_kind="O"), 10
    )
    # default replica identity: value is not available
    consumer.process_change(_change(Update, 1, new=_tuple("1", "<u>")), 11)
    assert _rows(consumer) == [
        [{"id": 1, "doc": "big", "_dlt_lsn": 10}, {"id": 1, "doc": None, "_dlt_lsn": 11}]
    ]


def test_consumer_schema_change_starts_new_segment() -> None:
    consumer = _consumer()
    consumer.process_relation(_relation(1, "t"))
    consumer.process_change(_change(Insert, 1, new=_tuple("1", "a")), 10)
    consumer.process_relation(_relation(1, "t"))
    consumer.process_change(_change(Delete, 1, old=_tuple("1", None)), 11)
    rows = _rows(consumer)
    assert len(rows) == 2
    assert rows[1][0]["doc"] == ""  # dummy value for key-only delete
    assert rows[1][0]["_dlt_deleted_ts"] is None
    assert len(list(consumer.iter_data_items())) == 4


def test_consumer_batches_end_at_commit() -> None:
    consumer = _consumer(batch_size=2)
    consumer.process_relation(_relation(1, "t"))
    for lsn in (10, 11, 12):
        consumer.process_change(_change(Insert, 1, new=_tuple(str(lsn), "a")), lsn)
    with pytest.raises(StopReplication):
        commit_msg: Any = SimpleNamespace(data_start=13)
        consumer.process_commit(commit_msg)
    assert consumer.last_commit_lsn == 13
    assert not consumer.consumed_all
