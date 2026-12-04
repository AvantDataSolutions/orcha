"""
Tests for ``orcha.utils.write_errors``: a database rejecting the rows of a
DataFrame write is raised as a ``DataWriteError`` naming the column, the rows
(by index label) and their values, rather than the driver error with the whole
batch's SQL.

The Postgres tests self-skip unless ORCHA_CORE_* point at a Postgres (see the
``postgres`` fixture in conftest); the sqlite and DB-free tests always run.
"""
from __future__ import annotations

import os

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import BigInteger, Column, Integer, MetaData, Numeric, SmallInteger, String, Table, text
from sqlalchemy.exc import DataError, IntegrityError, ProgrammingError

import orcha.core.module_base as module_base
from orcha.common.modules.postgres import PostgresEntity
from orcha.common.modules.sqlite import SQLiteEntity
from orcha.core.module_base import DatabaseSink
from orcha.utils.sqlalchemy import postgres_upsert, sqlalchemy_replace, sqlite_upsert
from orcha.utils.write_errors import DataWriteError, to_write_error


def _cols():
    return [
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("name", String(5)),
        Column("amt", Numeric(5, 2)),
        Column("qty", Integer, nullable=False),
    ]


def _frame(n=2500, **overrides):
    """n good rows, with {column: {position: value}} overrides; index is 100+position."""
    data = pd.DataFrame(
        {"id": range(n), "name": ["a"] * n, "amt": [1.0] * n, "qty": [1] * n},
        index=range(100, 100 + n),
    )
    for column, values in overrides.items():
        data[column] = data[column].astype(object)
        for position, value in values.items():
            data.iloc[position, data.columns.get_loc(column)] = value
    return data


def _only_problem(err: DataWriteError):
    assert len(err.problems) == 1, str(err)
    return err.problems[0]


# --- Postgres: data errors carry no column or row, so they are found by type --

@pytest.mark.parametrize("write", [postgres_upsert, sqlalchemy_replace])
def test_integer_out_of_range_names_column_rows_and_values(postgres, write):
    table = postgres.make_table("we_int_range", _cols())
    data = _frame(qty={1700: 3_000_000_000, 2400: -5_000_000_000})

    with pytest.raises(DataWriteError) as exc_info:
        write(postgres.s_maker, table, data, chunksize=1000)

    err = exc_info.value
    problem = _only_problem(err)
    assert (problem.column, problem.positions, problem.index) == ("qty", [1700, 2400], [1800, 2500])
    assert problem.values == [3_000_000_000, -5_000_000_000]
    assert err.sqlstate == "22003"
    assert err.db_message == "integer out of range"
    assert err.table == "public.we_int_range"
    assert err.batch == (1000, 2000)  # the first bad row is in the second batch
    assert list(err.rows.index) == [1800, 2500]
    assert isinstance(err.__cause__, DataError)
    message = str(err)
    assert "qty: 2 rows with a value outside the INTEGER range" in message
    assert "1800 = 3000000000" in message
    assert "INSERT" not in message  # no SQL dump
    assert postgres.rows(table) == []  # nothing committed


def test_string_too_long(postgres):
    table = postgres.make_table("we_str_len", _cols())

    with pytest.raises(DataWriteError) as exc_info:
        sqlalchemy_replace(postgres.s_maker, table, _frame(10, name={3: "toolongname", 4: "abcde   "}))

    # 'abcde   ' is fine: Postgres drops trailing spaces past the limit
    problem = _only_problem(exc_info.value)
    assert (problem.column, problem.index, problem.values) == ("name", [103], ["toolongname"])
    assert exc_info.value.sqlstate == "22001"


def test_numeric_overflow(postgres):
    table = postgres.make_table("we_numeric", _cols())

    with pytest.raises(DataWriteError) as exc_info:
        postgres_upsert(postgres.s_maker, table, _frame(10, amt={2: 999.99, 6: 1000.0}))

    problem = _only_problem(exc_info.value)
    assert (problem.column, problem.index) == ("amt", [106])
    assert "10^3" in exc_info.value.detail


def test_invalid_integer_text(postgres):
    table = postgres.make_table("we_bad_text", _cols())

    with pytest.raises(DataWriteError) as exc_info:
        postgres_upsert(postgres.s_maker, table, _frame(10, qty={4: "abc", 5: " 42 "}))

    problem = _only_problem(exc_info.value)
    assert (problem.column, problem.index, problem.values) == ("qty", [104], ["abc"])
    assert exc_info.value.sqlstate == "22P02"


# --- Postgres: integrity errors -------------------------------------------

def test_not_null(postgres):
    table = postgres.make_table("we_not_null", _cols())

    with pytest.raises(DataWriteError) as exc_info:
        postgres_upsert(postgres.s_maker, table, _frame(10, qty={7: None}))

    err = exc_info.value
    assert (err.sqlstate, err.column) == ("23502", "qty")
    assert _only_problem(err).index == [107]


def test_foreign_key_points_at_the_row_with_the_missing_key(postgres):
    parent = postgres.make_table("we_parent", [Column("id", Integer, primary_key=True, autoincrement=False)])
    child = postgres.make_table("we_child", [
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("pid", Integer),
    ])
    with postgres.engine.begin() as conn:
        conn.execute(parent.insert().values([{"id": 1}]))
        conn.execute(text("ALTER TABLE public.we_child ADD FOREIGN KEY (pid) REFERENCES public.we_parent (id)"))

    with pytest.raises(DataWriteError) as exc_info:
        postgres_upsert(postgres.s_maker, child, pd.DataFrame({"id": [1, 2, 3], "pid": [1, 99, 1]}))

    err = exc_info.value
    problem = _only_problem(err)
    assert (problem.column, problem.index, problem.values) == ("pid", [1], [99])
    assert 'not present in referenced table "we_parent"' in problem.reason
    assert err.constraint == "we_child_pid_fkey"


def test_upsert_batch_repeating_a_key(postgres):
    table = postgres.make_table("we_dup_batch", _cols())

    with pytest.raises(DataWriteError) as exc_info:
        postgres_upsert(postgres.s_maker, table, _frame(10, id={0: 5}))

    err = exc_info.value
    problem = _only_problem(err)
    assert err.sqlstate == "21000"
    assert (problem.column, problem.index, problem.values) == ("id", [100, 105], [5, 5])


def test_unconstrained_failure_reports_the_batch(postgres):
    table = postgres.make_table("we_check", _cols())
    with postgres.engine.begin() as conn:
        conn.execute(text("ALTER TABLE public.we_check ADD CONSTRAINT qty_nonneg CHECK (qty >= 0)"))

    with pytest.raises(DataWriteError) as exc_info:
        postgres_upsert(postgres.s_maker, table, _frame(2500, qty={1500: -1}), chunksize=1000)

    err = exc_info.value
    assert err.problems == [] and err.rows.empty
    assert err.batch == (1000, 2000)
    assert "Failing row contains (1500, a, 1.00, -1)" in err.detail
    assert "it failed on rows 1000 to 1999" in str(err)


def test_errors_that_are_not_about_the_data_pass_through(postgres):
    # Never created in the database
    table = Table("we_missing", MetaData(schema="public"), *_cols())

    with pytest.raises(ProgrammingError):
        postgres_upsert(postgres.s_maker, table, _frame(3))


# --- Postgres: missing values are written as NULL ---------------------------

def test_upsert_writes_nan_as_null(postgres):
    # pandas makes an integer column with a gap float64; the NaN used to reach
    # Postgres and fail as 'integer out of range', or be stored as 'NaN' text.
    table = postgres.make_table("we_nan", [
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("val", Integer),
        Column("name", String(10)),
    ])

    postgres_upsert(postgres.s_maker, table, pd.DataFrame({"id": [1, 2], "val": [5, np.nan], "name": ["x", np.nan]}))

    assert postgres.rows(table, order_by=[table.c.id]) == [(1, 5, "x"), (2, None, None)]


# --- Postgres: through a sink -----------------------------------------------

@pytest.fixture
def pg_entity(postgres):
    # Same database as the ``postgres`` fixture; its server includes the port.
    entity = PostgresEntity(
        module_idk="we_entity", description="",
        user_name=os.environ["ORCHA_CORE_USER"], password=os.environ["ORCHA_CORE_PASSWORD"],
        host=os.environ["ORCHA_CORE_SERVER"], port=5432, database_name=os.environ["ORCHA_CORE_DB"],
    )
    yield entity
    entity.engine.dispose()


@pytest.mark.parametrize("if_exists", ["append", "upsert"])
def test_sink_raises_data_write_error_without_retrying(postgres, pg_entity, monkeypatch, if_exists):
    table = postgres.make_table(f"we_sink_{if_exists}", _cols())
    pg_entity._tables.append(table)
    sink = DatabaseSink(
        module_idk="daily_sales_sink", description="", data_entity=pg_entity,
        table=table, if_exists=if_exists,
    )
    sleeps = []
    monkeypatch.setattr(module_base.time, "sleep", sleeps.append)

    with pytest.raises(DataWriteError) as exc_info:
        sink.save(_frame(10, qty={2: 3_000_000_000}))

    err = exc_info.value
    assert err.module_idk == "daily_sales_sink"
    assert str(err).startswith("daily_sales_sink: integer out of range")
    assert _only_problem(err).index == [102]
    assert sleeps == []  # a data error is not retried


def test_sink_append_key_already_in_table(postgres, pg_entity):
    table = postgres.make_table("we_sink_exists", _cols())
    pg_entity._tables.append(table)
    sink = DatabaseSink(
        module_idk="orders_sink", description="", data_entity=pg_entity, table=table, if_exists="append",
    )
    sink.save(_frame(3))

    with pytest.raises(DataWriteError) as exc_info:
        sink.save(_frame(3).assign(id=[10, 2, 11]))

    problem = _only_problem(exc_info.value)
    assert (problem.column, problem.index, problem.values) == ("id", [101], [2])
    assert "already in the table" in problem.reason


# --- sqlite -----------------------------------------------------------------

def test_sqlite_not_null_skips_type_checks(sqlite):
    # sqlite stores any value in any column, so a big number in an INTEGER
    # column is not a problem there and must not be reported as one.
    table = sqlite.make_table("we_sqlite", _cols())

    with pytest.raises(DataWriteError) as exc_info:
        sqlite_upsert(sqlite.s_maker, table, _frame(5, qty={1: None}, amt={2: 1e9}))

    err = exc_info.value
    problem = _only_problem(err)
    assert (problem.column, problem.index) == ("qty", [101])
    assert isinstance(err.__cause__, IntegrityError)


def test_sqlite_duplicate_key(sqlite):
    table = sqlite.make_table("we_sqlite_dup", _cols())

    with pytest.raises(DataWriteError) as exc_info:
        sqlalchemy_replace(sqlite.s_maker, table, _frame(5, id={3: 0}))

    problem = _only_problem(exc_info.value)
    assert (problem.column, problem.index) == ("id", [100, 103])


@pytest.mark.parametrize("if_exists", ["append", "upsert"])
def test_sqlite_sink_raises_data_write_error_without_retrying(sqlite, monkeypatch, if_exists):
    # The sink test that needs no database service. 'append' goes through
    # pandas to_sql, which (pandas >= 3) wraps the driver error in its own
    # DatabaseError; the sink must still see a data error and not retry it.
    table = sqlite.make_table(f"we_sqlite_sink_{if_exists}", _cols())
    entity = SQLiteEntity(module_idk="we_sqlite_entity", description="", database_path=sqlite.engine.url.database)
    entity._tables.append(table)
    sink = DatabaseSink(
        module_idk="orders_sink", description="", data_entity=entity, table=table, if_exists=if_exists,
    )
    sleeps = []
    monkeypatch.setattr(module_base.time, "sleep", sleeps.append)

    try:
        with pytest.raises(DataWriteError) as exc_info:
            sink.save(_frame(5, qty={1: None}))
    finally:
        entity.engine.dispose()

    err = exc_info.value
    assert err.module_idk == "orders_sink"
    assert isinstance(err.__cause__, IntegrityError)
    problem = _only_problem(err)
    assert (problem.column, problem.index) == ("qty", [101])
    assert sleeps == []  # a data error is not retried
    assert sqlite.rows(table) == []


# --- to_write_error without a database --------------------------------------

def _data_error(message="integer out of range"):
    return DataError("INSERT ...", {}, Exception(message))


def _types_table():
    return Table(
        "t", MetaData(),
        Column("small", SmallInteger), Column("big", BigInteger), Column("i", Integer),
        Column("s", String(3)),
    )


def test_non_database_errors_are_left_alone():
    assert to_write_error(ValueError("x"), table=_types_table(), data=pd.DataFrame()) is None


def test_type_checks_across_dtypes():
    data = pd.DataFrame({
        "small": pd.array([1, 40_000, None], dtype="Int64"),       # nullable integer dtype
        "big": [1, 2**63, -1],                                       # object dtype: fits no numpy int
        "i": [np.inf, 2_147_483_647.4, 2_147_483_647.6],             # float: inf and rounding
        "s": pd.array(["abc", None, "abcd"], dtype="string"),        # nullable string dtype
    })

    err = to_write_error(_data_error(), table=_types_table(), data=data, dialect="postgresql")

    found = {p.column: p.positions for p in err.problems}
    assert found == {"small": [1], "big": [1], "i": [0, 2], "s": [2]}
    assert str(err).startswith("integer out of range writing 3 rows to t")


def test_values_the_checks_do_not_understand_are_skipped():
    data = pd.DataFrame({"i": [{"a": 1}, 5_000_000_000]})  # a dict, then a real problem

    err = to_write_error(_data_error(), table=_types_table(), data=data)

    assert [p.positions for p in err.problems] == [[1]]
