import datetime
from types import SimpleNamespace
from typing import Any, Dict, List, Sequence

import pytest
from pymysqlreplication.constants import FIELD_TYPE  # type: ignore[import-untyped]
from pymysqlreplication.event import (  # type: ignore[import-untyped]
    GtidEvent,
    QueryEvent,
    RotateEvent,
    XidEvent,
)
from pymysqlreplication.row_event import (  # type: ignore[import-untyped]
    DeleteRowsEvent,
    UpdateRowsEvent,
    WriteRowsEvent,
)

from dlt.sources.mysql_replication.exceptions import StopReplication
from dlt.sources.mysql_replication.helpers import (
    ColumnInfo,
    MessageConsumer,
    build_column_hints,
    build_snapshot_query,
)
from dlt.sources.mysql_replication.schema_types import to_dlt_val

UUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"


def test_to_dlt_val() -> None:
    assert to_dlt_val(b"caf\xc3\xa9", FIELD_TYPE.BLOB, "text", False) == "café"
    assert to_dlt_val(b"\x00\x01", FIELD_TYPE.BLOB, "binary", False) == b"\x00\x01"
    assert to_dlt_val({b"a": [b"b", 1]}, FIELD_TYPE.JSON, "json", False) == {"a": ["b", 1]}
    assert to_dlt_val("101", FIELD_TYPE.BIT, "bigint", False) == 5
    assert to_dlt_val({"b", "a"}, FIELD_TYPE.SET, "text", False) == "a,b"
    assert to_dlt_val(datetime.date(2020, 1, 2), FIELD_TYPE.DATE, "date", False) == datetime.date(
        2020, 1, 2
    )
    assert to_dlt_val(
        datetime.timedelta(hours=1), FIELD_TYPE.TIME2, "time", False
    ) == datetime.time(1)
    assert to_dlt_val(None, FIELD_TYPE.LONG, "bigint", True) == 0


COLUMNS_INFO = {
    "t": [
        ColumnInfo("id", "int", "int(11)", 10, 0, None, "key"),
        ColumnInfo("body", "text", "text", None, None, None, ""),
        ColumnInfo("raw", "blob", "blob", None, None, None, ""),
        ColumnInfo("amount", "decimal", "decimal(12,4)", 12, 4, None, ""),
        ColumnInfo("at", "datetime", "datetime(3)", None, None, 3, ""),
        ColumnInfo("flags", "bit", "bit(8)", 8, None, None, ""),
        ColumnInfo("loc", "point", "point", None, None, None, ""),
        ColumnInfo("kind", "enum", "enum('a','b')", None, None, None, ""),
        ColumnInfo("doc", "json", "json", None, None, None, ""),
    ]
}


def test_build_column_hints_and_snapshot_query() -> None:
    hints = build_column_hints(COLUMNS_INFO)["t"]
    assert hints["id"] == {"name": "id", "data_type": "bigint", "description": "key"}
    assert hints["body"]["data_type"] == "text"
    assert hints["raw"]["data_type"] == "binary"
    assert hints["amount"] == {
        "name": "amount",
        "data_type": "decimal",
        "precision": 12,
        "scale": 4,
    }
    assert hints["at"]["precision"] == 3
    assert hints["flags"]["data_type"] == "bigint"
    assert hints["loc"]["data_type"] == "text"
    assert hints["doc"]["data_type"] == "json"

    query = build_snapshot_query("t", "s", COLUMNS_INFO["t"])
    assert (
        query
        == "SELECT `id`, `body`, `raw`, `amount`, `at`, CAST(`flags` AS UNSIGNED) AS `flags`,"
        " ST_AsGeoJSON(`loc`) AS `loc`, CAST(`kind` AS CHAR) AS `kind`, `doc` FROM `s`.`t`"
    )


def _event(cls: type, **attrs: Any) -> Any:
    event: Any = object.__new__(cls)
    event.__dict__.update(attrs)
    return event


def _rows_event(
    cls: type, rows: List[Dict[str, Any]], columns: Sequence[str] = ("id", "body")
) -> Any:
    key = "after_values" if cls is UpdateRowsEvent else "values"
    return _event(
        cls,
        schema="s",
        table="t",
        timestamp=0,
        columns=[
            SimpleNamespace(name="id", type=FIELD_TYPE.LONG),
            SimpleNamespace(name="body", type=FIELD_TYPE.BLOB),
            SimpleNamespace(name="extra", type=FIELD_TYPE.LONG),
        ][: len(columns)],
        _RowsEvent__rows=[{key: row} for row in rows],
    )


class FakeReader:
    def __init__(self) -> None:
        self.log_file = "binlog.000001"
        self.log_pos = 4
        self.auto_position = None

    def feed(self, consumer: MessageConsumer, event: Any, pos: int) -> None:
        self.log_pos = pos
        consumer.process_msg(event, self)


def _consumer(
    batch_size: int = 100, start_gtid: str = None, end_pos: int = 10_000
) -> MessageConsumer:
    consumer = MessageConsumer(
        end_log_file="binlog.000001",
        end_log_pos=end_pos,
        batch_size=batch_size,
        columns=build_column_hints(COLUMNS_INFO),
        start_gtid=start_gtid,
        start_log_file="binlog.000001",
        start_log_pos=4,
    )
    consumer._pk_cache[("s", "t")] = ["id"]
    return consumer


class _GtidStub(GtidEvent):
    """GtidEvent without packet parsing."""

    def __init__(self, n: int) -> None:
        self._gtid = f"{UUID}:{n}"

    @property
    def gtid(self) -> str:
        return self._gtid


def _gtid(n: int) -> GtidEvent:
    return _GtidStub(n)


def test_catalog_hints_decode_text_blobs() -> None:
    consumer, reader = _consumer(), FakeReader()
    reader.feed(consumer, _rows_event(WriteRowsEvent, [{"id": 1, "body": b"hello"}]), 100)
    reader.feed(consumer, _event(XidEvent, xid=1), 120)
    rows: List[Any] = consumer.segments[0].items[1:]
    assert rows[0]["body"] == "hello"
    assert rows[0]["_dlt_lsn"] == (1 << 40) | 100
    assert consumer.segments[0].columns["body"]["data_type"] == "text"


def test_batch_ends_at_commit_not_inside_transaction() -> None:
    consumer, reader = _consumer(batch_size=2), FakeReader()
    reader.feed(consumer, _rows_event(WriteRowsEvent, [{"id": 1, "body": b"a"}]), 100)
    reader.feed(consumer, _rows_event(UpdateRowsEvent, [{"id": 1, "body": b"b"}]), 200)
    reader.feed(consumer, _rows_event(DeleteRowsEvent, [{"id": 1, "body": None}]), 300)
    assert consumer.last_event_log_pos == 4  # still inside the transaction
    with pytest.raises(StopReplication):
        reader.feed(consumer, _event(XidEvent, xid=1), 320)
    assert consumer.last_event_log_pos == 320
    assert not consumer.consumed_all
    assert len(consumer.segments[0].items) == 4


def test_gtid_set_keeps_all_server_uuids() -> None:
    other = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1-50"
    consumer, reader = _consumer(start_gtid=f"{other},{UUID}:1-10"), FakeReader()
    reader.feed(consumer, _gtid(11), 50)
    reader.feed(consumer, _rows_event(WriteRowsEvent, [{"id": 1, "body": b"a"}]), 100)
    reader.feed(consumer, _event(XidEvent, xid=1), 120)
    assert consumer.last_event_gtid == f"{other},{UUID}:1-11"
    assert reader.auto_position == consumer.last_event_gtid
    # a DDL transaction has no Xid; it ends at the next GTID
    reader.feed(consumer, _gtid(12), 150)
    reader.feed(consumer, _event(QueryEvent, query="ALTER TABLE t ADD COLUMN extra INT"), 200)
    assert consumer.last_event_gtid == f"{other},{UUID}:1-12"


def test_end_position_and_schema_change() -> None:
    consumer, reader = _consumer(end_pos=400), FakeReader()
    reader.feed(consumer, _rows_event(WriteRowsEvent, [{"id": 1, "body": b"a"}]), 100)
    reader.feed(consumer, _event(XidEvent, xid=1), 120)
    reader.feed(
        consumer,
        _rows_event(WriteRowsEvent, [{"id": 2, "body": b"b", "extra": 7}], ["id", "body", "extra"]),
        300,
    )
    reader.feed(consumer, _event(XidEvent, xid=2), 350)
    with pytest.raises(StopReplication):
        reader.feed(consumer, _event(RotateEvent, next_binlog="binlog.000002", position=4), 500)
    assert consumer.consumed_all
    assert (consumer.last_event_log_file, consumer.last_event_log_pos) == ("binlog.000001", 400)
    assert len(consumer.segments) == 2
    item: Any = consumer.segments[1].items[1]
    assert item["extra"] == 7
