import datetime
import json
import threading
import time
from decimal import Decimal
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

import pyarrow as pa
import pytest
from google.api_core.datetime_helpers import DatetimeWithNanoseconds
from google.api_core.exceptions import ServiceUnavailable
from google.cloud.spanner_v1 import StructType, Type, TypeCode

from dlt.sources.helpers.replication import RetryPolicy, call_with_retry, filter_tables
from dlt.sources.spanner_replication.helpers import (
    ChangeConsumer,
    ChangeStreamReader,
    ColumnInfo,
    build_column_hints,
    build_snapshot_query,
    chunk_boundary_query,
    chunk_keys,
    iter_key_chunks,
    key_range_filter,
    sql_literal,
    connectorx_conn,
    decode_value,
    timestamp_ns,
    to_rfc3339,
)
from dlt.sources.spanner_replication.schema_types import (
    arrays_to_json_text,
    parse_duration,
    to_dlt_column_type,
    to_dlt_val,
)

INT64 = {"code": "INT64"}
STRING = {"code": "STRING"}


def _array(element: Dict[str, Any]) -> Dict[str, Any]:
    return {"code": "ARRAY", "array_element_type": element}


def _ts(value: str) -> DatetimeWithNanoseconds:
    return DatetimeWithNanoseconds.from_rfc3339(value)


def test_column_types() -> None:
    assert to_dlt_column_type(INT64) == {"data_type": "bigint"}
    assert to_dlt_column_type({"code": "NUMERIC"}) == {
        "data_type": "decimal",
        "precision": 38,
        "scale": 9,
    }
    assert to_dlt_column_type({"code": "TIMESTAMP"}) == {"data_type": "timestamp", "timezone": True}
    assert to_dlt_column_type({"code": "FLOAT32"}) == {"data_type": "double"}
    assert to_dlt_column_type({"code": "ENUM"}) == {"data_type": "bigint"}
    assert to_dlt_column_type({"code": "PROTO"}) == {"data_type": "binary"}
    assert to_dlt_column_type(_array(STRING)) == {"data_type": "json"}
    assert to_dlt_column_type({"code": "SOMETHING_NEW"}) == {"data_type": "text"}


def test_to_dlt_val_decodes_change_stream_encoding() -> None:
    assert to_dlt_val(None, INT64) is None
    assert to_dlt_val("9007199254740993", INT64) == 9007199254740993  # beyond float precision
    assert to_dlt_val("12.345", {"code": "NUMERIC"}) == Decimal("12.345")
    assert to_dlt_val(1.5, {"code": "FLOAT64"}) == 1.5
    nan = to_dlt_val("NaN", {"code": "FLOAT64"})
    assert nan != nan
    assert to_dlt_val("-Infinity", {"code": "FLOAT32"}) == float("-inf")
    assert to_dlt_val(True, {"code": "BOOL"}) is True
    assert to_dlt_val("AAE=", {"code": "BYTES"}) == b"\x00\x01"
    assert to_dlt_val("2024-01-02", {"code": "DATE"}) == datetime.date(2024, 1, 2)
    ts = to_dlt_val("2024-01-02T03:04:05.123456789Z", {"code": "TIMESTAMP"})
    assert ts == datetime.datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.timezone.utc)
    assert to_dlt_val('{"a":{"b":1}}', {"code": "JSON"}) == {"a": {"b": 1}}
    assert to_dlt_val("3", {"code": "ENUM"}) == 3
    assert to_dlt_val("abc", {"code": "UUID"}) == "abc"


def test_arrays_match_between_snapshot_and_change_stream() -> None:
    """A snapshot batch from ConnectorX and a change stream mod yield the same JSON."""
    types = {
        "ints": _array(INT64),
        "floats": _array({"code": "FLOAT64"}),
        "nums": _array({"code": "NUMERIC"}),
        "strs": _array(STRING),
        "dates": _array({"code": "DATE"}),
        "docs": _array({"code": "JSON"}),
        "blobs": _array({"code": "BYTES"}),
    }
    # ConnectorX: typed arrays as Arrow lists, other arrays as their API encoding in JSON text
    snapshot = pa.table(
        {
            "id": [1, 2],
            "ints": pa.array([[1, None, 9007199254740993], None], pa.list_(pa.int64())),
            "floats": pa.array([[1.5, float("nan"), float("inf")], []], pa.list_(pa.float64())),
            "nums": pa.array([[Decimal("1.25")], None], pa.list_(pa.decimal128(38, 9))),
            "strs": pa.array([["a", "NULL", None], None], pa.list_(pa.string())),
            "dates": pa.array(['["2024-01-02",null]', None]),
            "docs": pa.array(['["{\\"a\\":1}"]', None]),
            "blobs": pa.array(['["AAE="]', None]),
        }
    )
    converted = arrays_to_json_text(snapshot, types)
    assert converted.column("id").to_pylist() == [1, 2]
    assert all(converted.schema.field(name).type == pa.string() for name in types)
    snapshot_rows = [
        {name: json.loads(v) if v is not None else None for name, v in row.items() if name != "id"}
        for row in converted.to_pylist()
    ]

    # the change stream encodes the same values like the Spanner API
    mod_values: List[Dict[str, Any]] = [
        {
            "ints": ["1", None, "9007199254740993"],
            "floats": [1.5, "NaN", "Infinity"],
            "nums": ["1.25"],
            "strs": ["a", "NULL", None],
            "dates": ["2024-01-02", None],
            "docs": ['{"a":1}'],
            "blobs": ["AAE="],
        },
        {name: [] if name == "floats" else None for name in types},
    ]
    cdc_rows = [{name: to_dlt_val(v, types[name]) for name, v in row.items()} for row in mod_values]
    assert snapshot_rows == cdc_rows
    assert snapshot_rows[0]["ints"] == [1, None, 9007199254740993]
    assert snapshot_rows[0]["floats"] == [1.5, "NaN", "Infinity"]
    assert snapshot_rows[0]["strs"] == ["a", "NULL", None]  # only non-string NULLs are rewritten
    assert snapshot_rows[0]["docs"] == [{"a": 1}]


def test_emulator_null_array_elements() -> None:
    assert to_dlt_val(["1", "NULL"], _array(INT64)) == [1, None]
    assert to_dlt_val(["NULL"], _array(STRING)) == ["NULL"]


COLUMNS_INFO = {
    "t": [
        ColumnInfo("id", INT64, False),
        ColumnInfo("tags", _array(STRING), True),
        ColumnInfo("kind", {"code": "ENUM"}, True),
        ColumnInfo("msg", {"code": "PROTO"}, True),
        ColumnInfo("we`ird", STRING, True),
    ]
}


def test_build_column_hints_and_snapshot_query() -> None:
    hints = build_column_hints(COLUMNS_INFO)["t"]
    assert hints["id"] == {"name": "id", "data_type": "bigint"}
    assert hints["tags"] == {"name": "tags", "data_type": "json"}
    assert hints["kind"]["data_type"] == "bigint"
    assert hints["msg"]["data_type"] == "binary"

    assert (
        build_snapshot_query("t", "", COLUMNS_INFO["t"])
        == "SELECT `id`, `tags`, CAST(`kind` AS INT64) AS `kind`, CAST(`msg` AS BYTES) AS `msg`,"
        " `we\\`ird` FROM `t`"
    )
    assert build_snapshot_query("t", "s", COLUMNS_INFO["t"][:1]) == "SELECT `id` FROM `s`.`t`"
    with pytest.raises(ValueError):
        build_snapshot_query("t", "", [])


def test_connectorx_conn() -> None:
    assert connectorx_conn("p", "i", "d") == "spanner://projects/p/instances/i/databases/d"
    ts = _ts("2026-01-02T03:04:05.123456789Z")
    assert (
        connectorx_conn("p", "i", "d", read_timestamp=ts, data_boost=True)
        == "spanner://projects/p/instances/i/databases/d"
        "?read_timestamp=2026-01-02T03%3A04%3A05.123456789Z&data_boost=true"
    )


def test_timestamps() -> None:
    ts = _ts("2026-01-02T03:04:05.123456789Z")
    assert timestamp_ns(ts) == 1767323045123456789
    plain = datetime.datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.timezone.utc)
    assert timestamp_ns(plain) == 1767323045123456000
    assert to_rfc3339(ts) == "2026-01-02T03:04:05.123456789Z"
    assert to_rfc3339(plain) == "2026-01-02T03:04:05.123456Z"
    assert _ts(to_rfc3339(ts)) == ts and timestamp_ns(_ts(to_rfc3339(ts))) == timestamp_ns(ts)


def test_parse_duration() -> None:
    assert parse_duration("7d") == datetime.timedelta(days=7)
    assert parse_duration("36h") == datetime.timedelta(hours=36)
    assert parse_duration("'90m'") == datetime.timedelta(minutes=90)
    assert parse_duration("3600s") == datetime.timedelta(hours=1)
    assert parse_duration(None) is None
    with pytest.raises(ValueError):
        parse_duration("1w")


def test_filter_tables() -> None:
    tables = ["users", "orders", "order_items", "audit_log"]
    assert filter_tables(tables) == tables
    assert filter_tables(tables, "order*") == ["orders", "order_items"]
    assert filter_tables(tables, None, ["audit_*", "order_items"]) == ["users", "orders"]
    assert filter_tables(tables, ["order*", "users"], "orders") == ["users", "order_items"]


def test_decode_value_maps_structs_by_field_name() -> None:
    record_type = Type(
        code=TypeCode.ARRAY,
        array_element_type=Type(
            code=TypeCode.STRUCT,
            struct_type=StructType(
                fields=[
                    StructType.Field(
                        name="heartbeat_record",
                        type_=Type(
                            code=TypeCode.ARRAY,
                            array_element_type=Type(
                                code=TypeCode.STRUCT,
                                struct_type=StructType(
                                    fields=[
                                        StructType.Field(
                                            name="timestamp", type_=Type(code=TypeCode.TIMESTAMP)
                                        )
                                    ]
                                ),
                            ),
                        ),
                    ),
                    StructType.Field(name="table_name", type_=Type(code=TypeCode.STRING)),
                ]
            ),
        ),
    )
    assert decode_value([[[["ts"]], "t"], [[], None]], record_type) == [
        {"heartbeat_record": [{"timestamp": "ts"}], "table_name": "t"},
        {"heartbeat_record": [], "table_name": None},
    ]


# ---------------------------------------------------------------------------
# change records
# ---------------------------------------------------------------------------

T0 = _ts("2026-01-01T00:00:00Z")


def _column_types(*extra: str) -> List[Dict[str, Any]]:
    columns = [
        {"name": "id", "type": INT64, "is_primary_key": True, "ordinal_position": 1},
        {"name": "name", "type": STRING, "is_primary_key": False, "ordinal_position": 2},
    ]
    for i, name in enumerate(extra):
        columns.append(
            {"name": name, "type": INT64, "is_primary_key": False, "ordinal_position": 3 + i}
        )
    return columns


def _record(
    seconds: float,
    mod_type: str,
    mods: List[Dict[str, Any]],
    table: str = "t",
    column_types: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    return {
        "commit_timestamp": T0 + datetime.timedelta(seconds=seconds),
        "table_name": table,
        "column_types": column_types or _column_types(),
        "mods": mods,
        "mod_type": mod_type,
    }


def _mod(
    key: int, new: Optional[Dict[str, Any]] = None, old: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    return {"keys": {"id": str(key)}, "new_values": new or {}, "old_values": old or {}}


def _segments(consumer: ChangeConsumer) -> List[Any]:
    items = list(consumer.take_items())
    return [(items[i], items[i + 1]) for i in range(0, len(items), 2)]


def test_consumer_rows_and_hints() -> None:
    consumer = ChangeConsumer(
        "",
        ["t"],
        after=T0,
        columns={"t": {"name": {"data_type": "json"}, "dropped": {"data_type": "text"}}},
    )
    consumer.process(_record(0, "INSERT", [_mod(9, {"name": "old"})]))  # at `after`: skipped
    consumer.process(_record(1, "INSERT", [_mod(1, {"name": "a"}), _mod(2, {"name": "b"})]))
    consumer.process(_record(2, "UPDATE", [_mod(1, {"name": "a2"}, {"name": "a"})]))
    consumer.process(_record(3, "DELETE", [_mod(2, None, {"name": "b"})]))
    consumer.process(_record(3, "DELETE", [_mod(3)]))  # NEW_ROW: no old values
    consumer.process(_record(4, "INSERT", [_mod(7, {"name": "x"})], table="other"))
    assert consumer.n_rows == 5

    [(meta, rows)] = _segments(consumer)
    hints = meta.meta.hints
    assert hints["table_name"] == "t"
    assert hints["write_disposition"] == "merge"
    assert hints["primary_key"] == ["id"]
    assert hints["columns"]["id"]["data_type"] == "bigint"
    assert hints["columns"]["name"]["data_type"] == "json"  # user hint wins
    assert "dropped" not in hints["columns"]
    assert hints["columns"]["_dlt_lsn"]["dedup_sort"] == "desc"
    assert hints["columns"]["_dlt_deleted_ts"]["hard_delete"] is True

    assert rows.meta.table_name == "t"
    ns = timestamp_ns(T0)
    t3 = T0 + datetime.timedelta(seconds=3)
    assert rows.data == [
        {"id": 1, "name": "a", "_dlt_lsn": ns + 1_000_000_000},
        {"id": 2, "name": "b", "_dlt_lsn": ns + 1_000_000_000},
        {"id": 1, "name": "a2", "_dlt_lsn": ns + 2_000_000_000},
        {"id": 2, "name": "b", "_dlt_lsn": ns + 3_000_000_000, "_dlt_deleted_ts": t3},
        {"id": 3, "_dlt_lsn": ns + 3_000_000_000, "_dlt_deleted_ts": t3},
    ]
    assert consumer.n_rows == 0 and list(consumer.take_items()) == []


def test_consumer_schema_change_starts_new_segment() -> None:
    consumer = ChangeConsumer("", ["t", "u"], after=T0, write_disposition="append")
    consumer.process(_record(1, "INSERT", [_mod(1, {"name": "a"})]))
    consumer.process(_record(2, "INSERT", [_mod(5, {"name": "u"})], table="u"))
    added = _column_types("extra")
    consumer.process(
        _record(3, "INSERT", [_mod(2, {"name": "b", "extra": "7"})], column_types=added)
    )
    # same schema in a different order of column_types: same segment
    consumer.process(
        _record(4, "INSERT", [_mod(3, {"name": "c", "extra": "8"})], column_types=added[::-1])
    )
    segments = _segments(consumer)
    assert [(m.meta.hints["table_name"], len(r.data)) for m, r in segments] == [
        ("t", 1),
        ("u", 1),
        ("t", 2),
    ]
    assert "extra" not in segments[0][0].meta.hints["columns"]
    assert segments[2][0].meta.hints["columns"]["extra"]["data_type"] == "bigint"
    assert segments[2][1].data[0]["extra"] == 7
    assert segments[0][0].meta.hints["write_disposition"] == "append"


def test_consumer_named_schema() -> None:
    consumer = ChangeConsumer("sales", ["t"], after=T0)
    consumer.process(_record(1, "INSERT", [_mod(1, {"name": "a"})], table="t"))
    consumer.process(_record(1, "INSERT", [_mod(2, {"name": "b"})], table="sales.t"))
    [(meta, rows)] = _segments(consumer)
    assert meta.meta.hints["table_name"] == "t"
    assert [r["id"] for r in rows.data] == [2]


# ---------------------------------------------------------------------------
# partitions
# ---------------------------------------------------------------------------


def _children(
    start: datetime.datetime, *tokens: str, parents: Sequence[str] = ()
) -> Dict[str, Any]:
    return {
        "child_partitions_record": [
            {
                "start_timestamp": start,
                "record_sequence": "0",
                "child_partitions": [
                    {"token": t, "parent_partition_tokens": list(parents)} for t in tokens
                ],
            }
        ]
    }


def _data(
    name: str, seconds: float = 1, sequence: str = "0", txn: Optional[str] = None
) -> Dict[str, Any]:
    return {
        "data_change_record": [
            {
                "table_name": name,
                "commit_timestamp": T0 + datetime.timedelta(seconds=seconds),
                "server_transaction_id": txn or name,
                "record_sequence": sequence,
            }
        ]
    }


def _heartbeat(seconds: float) -> Dict[str, Any]:
    return {"heartbeat_record": [{"timestamp": T0 + datetime.timedelta(seconds=seconds)}]}


FAST_RETRY = RetryPolicy(attempts=2, backoff=0.01)


def test_reader_reads_children_after_all_parents() -> None:
    t1 = T0 + datetime.timedelta(seconds=1)
    end = T0 + datetime.timedelta(seconds=10)
    partitions = {
        None: [_children(T0, "a", "b")],
        "a": [_data("a1"), _children(t1, "c", parents=["a", "b"])],
        "b": [_data("b1"), _children(t1, "c", parents=["a", "b"]), _heartbeat(2)],
        "c": [_data("c1", 3), _data("c2", 4)],
    }
    calls: List[Any] = []
    events: List[Any] = []
    lock = threading.Lock()

    def read(
        token: Optional[str], start: datetime.datetime, stop: datetime.datetime
    ) -> Iterator[Dict[str, Any]]:
        with lock:
            calls.append((token, start, stop))
            events.append(("start", token))
        yield from partitions[token]
        with lock:
            events.append(("end", token))

    reader = ChangeStreamReader(read, T0, end, max_workers=4)
    assert sorted(r["table_name"] for r in reader) == ["a1", "b1", "c1", "c2"]
    assert sorted(calls, key=lambda c: c[0] or "") == [
        (None, T0, end),
        ("a", T0, end),
        ("b", T0, end),
        ("c", t1, end),  # announced by both parents, read once from the merge time
    ]
    # the merged child starts only after both parents finished, children after the root
    assert events.index(("start", "c")) > events.index(("end", "a"))
    assert events.index(("start", "c")) > events.index(("end", "b"))
    assert events.index(("start", "a")) > events.index(("end", None))
    assert reader.partitions_read == 4


def test_reader_orders_split_children_after_parent() -> None:
    t1 = T0 + datetime.timedelta(seconds=1)
    partitions = {
        None: [_children(T0, "a")],
        "a": [_data("a1"), _children(t1, "b", "c", parents=["a"]), _data("a2", 2)],
        "b": [_data("b1", 3)],
        "c": [_data("c1", 3)],
    }
    order: List[str] = []

    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        yield from partitions[token]

    for record in ChangeStreamReader(read, T0, T0, max_workers=8):
        order.append(record["table_name"])
    assert order[:2] == ["a1", "a2"]  # all records of the parent come first
    assert sorted(order[2:]) == ["b1", "c1"]


def test_reader_raises_partition_errors() -> None:
    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        if token is None:
            yield _children(T0, "a")
        else:
            yield _data("x")
            raise RuntimeError("partition failed")

    with pytest.raises(RuntimeError, match="partition failed"):
        list(ChangeStreamReader(read, T0, T0, retry_policy=FAST_RETRY))


def test_reader_retries_from_last_record_without_duplicates() -> None:
    calls: List[Any] = []

    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        calls.append((token, start))
        if token is None:
            yield _children(T0, "a")
        elif len(calls) == 2:
            yield _data("d1", 1)
            yield _data("d2", 2, "0", txn="t2")
            raise ServiceUnavailable("connection reset")
        else:
            # the retry starts at the last record and gets it again
            yield _data("d2", 2, "0", txn="t2")
            yield _data("d3", 2, "1", txn="t2")
            yield _data("d4", 3)

    reader = ChangeStreamReader(read, T0, T0, retry_policy=FAST_RETRY)
    assert [r["table_name"] for r in reader] == ["d1", "d2", "d3", "d4"]
    assert calls[1:] == [("a", T0), ("a", T0 + datetime.timedelta(seconds=2))]
    assert reader.retries == 1


def test_reader_gives_up_after_retries() -> None:
    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        if token is None:
            yield _children(T0, "a")
        else:
            raise ServiceUnavailable("down")

    reader = ChangeStreamReader(read, T0, T0, retry_policy=FAST_RETRY)
    with pytest.raises(ServiceUnavailable):
        list(reader)
    assert reader.retries == 2


def test_reader_retries_stalled_partition() -> None:
    release = threading.Event()
    attempts: List[Any] = []

    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        if token is None:
            yield _children(T0, "a")
            return
        attempts.append(start)
        if len(attempts) == 1:
            yield _data("before stall", 1)
            release.wait(10)  # the query hangs
            yield _data("from stalled query", 2)
        else:
            yield _data("after retry", 2)

    reader = ChangeStreamReader(
        read, T0, T0, retry_policy=FAST_RETRY, stall_timeout=0.3, poll_interval=0.05
    )
    try:
        assert [r["table_name"] for r in reader] == ["before stall", "after retry"]
    finally:
        release.set()
    assert attempts == [T0, T0 + datetime.timedelta(seconds=1)]
    assert reader.retries == 1


def test_reader_slow_consumer_is_no_stall() -> None:
    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        if token is None:
            yield _children(T0, "a")
            return
        for i in range(5):
            yield _data(f"d{i}", i + 1)

    reader = ChangeStreamReader(read, T0, T0, queue_size=1, stall_timeout=0.2, poll_interval=0.05)
    rows = []
    for record in reader:
        time.sleep(0.1)  # blocks the workers on the full queue
        rows.append(record["table_name"])
    assert rows == [f"d{i}" for i in range(5)]
    assert reader.retries == 0


def test_reader_fails_on_unknown_parent() -> None:
    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        if token is None:
            yield _children(T0, "a", parents=["missing"])

    with pytest.raises(RuntimeError, match="never announced"):
        list(ChangeStreamReader(read, T0, T0))


def test_consumer_excludes_transactions() -> None:
    consumer = ChangeConsumer(
        "",
        ["t"],
        after=T0,
        exclude_system_transactions=True,
        exclude_transaction_tags=["backfill-*"],
    )
    consumer.process({**_record(1, "DELETE", [_mod(1)]), "is_system_transaction": True})
    consumer.process({**_record(1, "INSERT", [_mod(2)]), "transaction_tag": "backfill-42"})
    consumer.process({**_record(1, "INSERT", [_mod(3)]), "transaction_tag": "app"})
    [(_, rows)] = _segments(consumer)
    assert [r["id"] for r in rows.data] == [3]


def test_retry_policy_delays() -> None:
    policy = RetryPolicy(attempts=4, backoff=1, max_backoff=3)
    delays = list(policy.delays())
    assert len(delays) == 4
    for delay, cap in zip(delays, [1, 2, 3, 3]):
        assert cap / 2 <= delay <= cap

    calls: List[int] = []

    def flaky() -> str:
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("reset")
        return "ok"

    assert call_with_retry(flaky, ConnectionError, policy, "read", sleep=lambda _: None) == "ok"
    with pytest.raises(ValueError):
        call_with_retry(
            lambda: (_ for _ in ()).throw(ValueError("bad")), ConnectionError, policy, "read"
        )


def test_reader_stops_workers_when_closed_early() -> None:
    produced = threading.Event()

    def read(token: Optional[str], start: Any, end: Any) -> Iterator[Dict[str, Any]]:
        if token is None:
            yield _children(T0, "a")
            return
        for i in range(10_000):
            produced.set()
            yield _data("x", 1, str(i))

    reader = iter(ChangeStreamReader(read, T0, T0, queue_size=2))
    next(reader)
    assert produced.wait(5)
    reader.close()  # returns once the worker saw the stop signal


# ---------------------------------------------------------------------------
# snapshot chunks
# ---------------------------------------------------------------------------


def _key(name: str, code: str) -> ColumnInfo:
    return ColumnInfo(name, {"code": code}, True)


def test_sql_literals() -> None:
    assert sql_literal(42, INT64) == "42"
    assert sql_literal(True, {"code": "BOOL"}) == "TRUE"
    # strings and bytes travel base64 encoded: quotes, backslashes and unicode need no escaping
    tricky = 'it\'s a \\ "test" ✓'
    literal = sql_literal(tricky, STRING)
    assert literal.startswith("CAST(FROM_BASE64('") and literal.endswith("') AS STRING)")
    import base64

    assert (
        base64.b64decode(literal[len("CAST(FROM_BASE64('") : -len("') AS STRING)")]).decode()
        == tricky
    )
    # the client returns BYTES base64 encoded (b"\x00'" as b"ACc="); encoding it again would
    # never match the key and the chunks would not advance
    assert sql_literal(b"ACc=", {"code": "BYTES"}) == "FROM_BASE64('ACc=')"
    ts = DatetimeWithNanoseconds(
        2026, 1, 2, 3, 4, 5, nanosecond=123456789, tzinfo=datetime.timezone.utc
    )
    assert sql_literal(ts, {"code": "TIMESTAMP"}) == "TIMESTAMP '2026-01-02T03:04:05.123456789Z'"
    assert sql_literal(datetime.date(2026, 1, 2), {"code": "DATE"}) == "DATE '2026-01-02'"
    assert sql_literal(Decimal("1E-9"), {"code": "NUMERIC"}) == "NUMERIC '0.000000001'"
    assert (
        sql_literal("6F9619FF-8B86-D011-B42D-00C04FC964FF", {"code": "UUID"})
        == "CAST('6f9619ff-8b86-d011-b42d-00c04fc964ff' AS UUID)"
    )
    with pytest.raises(ValueError):
        sql_literal("x", {"code": "UUID"})  # not a UUID: never pasted into SQL
    with pytest.raises(ValueError):
        sql_literal(1.5, {"code": "FLOAT64"})


def test_key_range_filter_single_key() -> None:
    keys = [_key("id", "INT64")]
    assert key_range_filter(keys, None, None) == ""
    assert key_range_filter(keys, (5,), None) == "((`id` > 5))"
    assert key_range_filter(keys, None, (9,)) == "(((`id` IS NULL OR `id` < 9)) OR (`id` = 9))"
    assert (
        key_range_filter(keys, (5,), (9,))
        == "((`id` > 5)) AND (((`id` IS NULL OR `id` < 9)) OR (`id` = 9))"
    )
    # NULL sorts first: after NULL is every non-NULL key, up to NULL is only NULL
    assert key_range_filter(keys, (None,), None) == "((`id` IS NOT NULL))"
    assert key_range_filter(keys, None, (None,)) == "((FALSE) OR (`id` IS NULL))"


def test_key_range_filter_composite_key() -> None:
    keys = [_key("a", "INT64"), _key("b", "INT64")]
    assert key_range_filter(keys, (1, 2), None) == "((`a` > 1) OR (`a` = 1 AND `b` > 2))"
    assert (
        key_range_filter(keys, None, (1, None))
        == "(((`a` IS NULL OR `a` < 1)) OR (`a` = 1 AND FALSE) OR (`a` = 1 AND `b` IS NULL))"
    )


def _eval_after(row: Tuple[Any, ...], after: Tuple[Any, ...]) -> bool:
    """Python model of the ascending, NULL-first order of the filters."""

    def norm(v: Any) -> Tuple[Any, ...]:
        return (0, 0) if v is None else (1, v)

    return tuple(map(norm, row)) > tuple(map(norm, after))


def test_chunks_cover_all_keys_once() -> None:
    rows = sorted(
        [(a, b) for a in (None, 1, 2) for b in (None, 1, 2)],
        key=lambda r: tuple((0, 0) if v is None else (1, v) for v in r),
    )

    def next_boundary(after: Optional[Tuple[Any, ...]]) -> Optional[Tuple[Any, ...]]:
        rest = [r for r in rows if after is None or _eval_after(r, after)]
        return rest[1] if len(rest) >= 2 else None  # LIMIT 1 OFFSET 1: chunks of 2 rows

    chunks = []
    for after, up_to in iter_key_chunks(next_boundary):
        chunks.append(
            [
                r
                for r in rows
                if (after is None or _eval_after(r, after))
                and (up_to is None or not _eval_after(r, up_to))
            ]
        )
    assert [r for chunk in chunks for r in chunk] == rows
    assert [len(c) for c in chunks] == [2, 2, 2, 2, 1]


def test_chunk_boundary_query_and_keys() -> None:
    keys = [_key("a", "STRING"), _key("b", "INT64")]
    assert (
        chunk_boundary_query("t", "", keys, None, 100)
        == "SELECT `a`, `b` FROM `t` ORDER BY `a`, `b` LIMIT 1 OFFSET 99"
    )
    query = chunk_boundary_query("t", "s", keys, ("x", 1), 10)
    assert query.startswith("SELECT `a`, `b` FROM `s`.`t` WHERE (")
    assert query.endswith(" ORDER BY `a`, `b` LIMIT 1 OFFSET 9")
    columns = [_key("a", "STRING"), _key("b", "INT64"), _key("f", "FLOAT64")]
    assert [k.name for k in chunk_keys(columns, ["b", "a"])] == ["b", "a"]
    assert chunk_keys(columns, []) is None
    assert chunk_keys(columns, ["f"]) is None  # NaN compares false
    assert (
        build_snapshot_query("t", "", columns[:1], "`a` > 1") == "SELECT `a` FROM `t` WHERE `a` > 1"
    )
