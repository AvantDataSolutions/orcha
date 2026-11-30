"""
Turn a database's rejection of a DataFrame write into a ``DataWriteError`` that
names the column, the offending rows and their values.

Postgres reports data errors such as ``integer out of range`` (SQLSTATE 22003)
or ``value too long for type character varying(5)`` (22001) with no column, no
row and no detail. All the driver error adds is the whole multi-row INSERT and
its bind parameters, which for a 1000-row batch is unreadable. So the culprits
are found here instead, by checking the data against the target table's column
definitions. That check runs only once a write has already failed, so a write
that succeeds pays nothing for it.

Integrity errors (23xxx) are different: Postgres names the constraint and, in
its DETAIL line, the key (``Key (id)=(5) already exists.``), which is used to
point at the rows carrying that key.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy import BigInteger, Enum, Float, Integer, Numeric, SmallInteger, String, Table
from sqlalchemy.exc import DataError, DBAPIError, IntegrityError

__all__ = ['DataWriteError', 'ValueProblem', 'to_write_error']

# SQLSTATE classes meaning "this data was rejected", as opposed to the
# statement, the connection or permissions being at fault: 21 cardinality
# violation (an upsert batch that hits the same key twice), 22 data exception,
# 23 integrity constraint violation.
_ROW_LEVEL_SQLSTATE_CLASSES = ('21', '22', '23')

_SAMPLE_SIZE = 5
"""How many offending values each problem lists in the error message."""

_KEY_DETAIL = re.compile(
    r'Key \((?P<columns>[^)]*)\)=\((?P<values>.*)\) '
    r'(?P<kind>already exists|is not present in table "(?P<ref>[^"]+)")'
)
"""Postgres DETAIL for unique and foreign key violations."""

_INTEGER_TEXT = re.compile(r'^\s*[+-]?\d+\s*$')


@dataclass
class ValueProblem:
    """Values in one column (or key) that the target table cannot accept."""
    column: str
    reason: str
    positions: list[int]
    """Row positions in the data written, as for ``DataFrame.iloc``."""
    index: list[Any]
    """Index labels of the same rows, aligned with ``positions``."""
    values: list[Any]
    """The offending values, aligned with ``positions``."""

    def describe(self) -> str:
        count = len(self.positions)
        shown = ', '.join(
            f'{_short(label)} = {_short(value)}'
            for label, value in zip(self.index[:_SAMPLE_SIZE], self.values[:_SAMPLE_SIZE])
        )
        more = f', and {count - _SAMPLE_SIZE} more' if count > _SAMPLE_SIZE else ''
        return f'{self.column}: {_rows(count)} {self.reason}, at index {shown}{more}'


class DataWriteError(Exception):
    """
    The database rejected rows of a DataFrame write.

    Attributes:
    - table: the target table, schema-qualified
    - db_message: the database's own message, e.g. 'integer out of range'
    - sqlstate: the SQLSTATE code, where the driver gives one, e.g. '22003'
    - detail: the database's DETAIL line, if any
    - constraint: the violated constraint, if the database named one
    - column: the column the database named, if any (it does for NOT NULL)
    - problems: what was found wrong with the data, per column; empty when the
      error could not be traced to particular values
    - rows: the offending rows, with their original index; empty likewise
    - batch: (start, stop) row positions of the batch being written when the
      database raised, for writes done in batches, else None
    - total_rows: the number of rows in the whole write
    - module_idk: the module that did the write, set by ``module_function``
    """

    def __init__(
            self, *, table: str, db_message: str, total_rows: int,
            sqlstate: str | None = None, detail: str | None = None,
            constraint: str | None = None, column: str | None = None,
            problems: list[ValueProblem] | None = None,
            rows: pd.DataFrame | None = None,
            batch: tuple[int, int] | None = None,
            module_idk: str | None = None,
    ):
        super().__init__(db_message)
        self.table = table
        self.db_message = db_message
        self.total_rows = total_rows
        self.sqlstate = sqlstate
        self.detail = detail
        self.constraint = constraint
        self.column = column
        self.problems = problems or []
        self.rows = rows if rows is not None else pd.DataFrame()
        self.batch = batch
        self.module_idk = module_idk

    def __str__(self) -> str:
        head = self.db_message
        if self.sqlstate:
            head += f' (SQLSTATE {self.sqlstate})'
        head += f' writing {_rows(self.total_rows)} to {self.table}'
        if self.module_idk:
            head = f'{self.module_idk}: {head}'
        lines = [head]
        if self.detail:
            lines.append(f'  detail: {self.detail}')
        lines.extend(f'  - {problem.describe()}' for problem in self.problems)
        if not self.problems:
            where = ''
            if self.batch is not None:
                where = f'; it failed on rows {self.batch[0]} to {self.batch[1] - 1} (by position)'
            lines.append(f'  - could not trace this to particular values{where}')
        return '\n'.join(lines)


def to_write_error(
        exc: BaseException, *, table: Table, data: pd.DataFrame,
        dialect: str | None = None, batch: tuple[int, int] | None = None,
) -> DataWriteError | None:
    """
    Return a ``DataWriteError`` for ``exc`` if it is the database rejecting the
    data written, else None, so the caller re-raises ``exc`` unchanged.

    - table: the table being written to
    - data: the whole DataFrame being written, which is checked in full so one
      error reports every bad row, not only those in the failing batch
    - dialect: the SQLAlchemy dialect name; for 'sqlite', which stores any
      value in any column, type and length checks are skipped
    - batch: (start, stop) row positions of the batch that failed, if known
    """
    if not _is_row_level(exc):
        return None
    orig = getattr(exc, 'orig', None)
    diag = getattr(orig, 'diag', None)
    sqlstate = _sqlstate(exc)
    db_message = getattr(diag, 'message_primary', None) or _first_line(orig if orig is not None else exc)
    detail = getattr(diag, 'message_detail', None)
    constraint = getattr(diag, 'constraint_name', None)
    column = getattr(diag, 'column_name', None)

    try:
        problems = _find_problems(
            data, table, dialect=dialect, sqlstate=sqlstate,
            message=db_message, detail=detail, column=column,
        )
        positions = sorted({p for problem in problems for p in problem.positions})
        rows = data.iloc[positions]
    except Exception:
        # Finding the culprits is a courtesy: it must never hide the error.
        problems, rows = [], None

    return DataWriteError(
        table=table.fullname, db_message=db_message, total_rows=len(data),
        sqlstate=sqlstate, detail=detail, constraint=constraint, column=column,
        problems=problems, rows=rows, batch=batch,
    )


# --- classifying the error -------------------------------------------------

def _sqlstate(exc: BaseException) -> str | None:
    orig = getattr(exc, 'orig', None)
    # psycopg 3 names it sqlstate, psycopg2 pgcode
    return getattr(orig, 'sqlstate', None) or getattr(orig, 'pgcode', None)


def _is_row_level(exc: BaseException) -> bool:
    if not isinstance(exc, DBAPIError):
        return False
    if isinstance(exc, (DataError, IntegrityError)):
        return True
    sqlstate = _sqlstate(exc)
    return bool(sqlstate) and sqlstate[:2] in _ROW_LEVEL_SQLSTATE_CLASSES


def _is_unique_violation(sqlstate: str | None, message: str) -> bool:
    if sqlstate is not None:
        return sqlstate in ('21000', '23505')
    # Drivers without SQLSTATE (sqlite3, pymssql): go by the message.
    return re.search(r'unique|duplicate|primary key', message, re.IGNORECASE) is not None


# --- finding the offending values ------------------------------------------

def _find_problems(
        data: pd.DataFrame, table: Table, *, dialect: str | None,
        sqlstate: str | None, message: str, detail: str | None, column: str | None,
) -> list[ValueProblem]:
    problems: list[ValueProblem] = []
    check_types = dialect != 'sqlite'
    for col in table.columns:
        if col.name not in data.columns:
            continue
        try:
            series = data[col.name]
            if not col.nullable or col.name == column:
                problems += _null_problems(data, series, col.name)
            if check_types:
                problems += _type_problems(data, series, col)
        except Exception:
            # One column that can't be checked shouldn't stop the others.
            continue

    key = _parse_key_detail(detail)
    if _is_unique_violation(sqlstate, message):
        columns = key[0] if key else [c.name for c in table.primary_key.columns]
        duplicates = _duplicate_problems(data, columns)
        problems += duplicates
        if key and not duplicates:
            # Not repeated within the data, so it collides with a row already
            # in the table.
            problems += _key_problems(data, key, 'already in the table')
    elif key and key[2]:
        problems += _key_problems(data, key, f'not present in referenced table "{key[2]}"')
    return problems


def _problem(data: pd.DataFrame, column: str, reason: str, mask, values=None) -> list[ValueProblem]:
    positions = np.flatnonzero(np.asarray(mask, dtype=bool)).tolist()
    if not positions:
        return []
    if values is None:
        values = data[column]
    return [ValueProblem(
        column=column,
        reason=reason,
        positions=positions,
        index=data.index[positions].tolist(),
        values=values.iloc[positions].tolist(),
    )]


def _null_problems(data: pd.DataFrame, series: pd.Series, column: str) -> list[ValueProblem]:
    return _problem(data, column, 'with a null, but the column is NOT NULL', series.isna())


def _type_problems(data: pd.DataFrame, series: pd.Series, col) -> list[ValueProblem]:
    col_type = col.type
    if isinstance(col_type, Integer):
        return _integer_problems(data, series, col.name, *_integer_bounds(col_type))
    if isinstance(col_type, Numeric) and not isinstance(col_type, Float) and col_type.precision is not None:
        return _numeric_problems(data, series, col.name, col_type.precision, col_type.scale or 0)
    if isinstance(col_type, String) and not isinstance(col_type, Enum) and col_type.length:
        return _length_problems(data, series, col.name, col_type.length)
    return []


def _integer_bounds(col_type) -> tuple[str, int, int]:
    if type(col_type).__name__.upper() == 'TINYINT':  # SQL Server
        return 'TINYINT', 0, 255
    if isinstance(col_type, SmallInteger):
        return 'SMALLINT', -2**15, 2**15 - 1
    if isinstance(col_type, BigInteger):
        return 'BIGINT', -2**63, 2**63 - 1
    return 'INTEGER', -2**31, 2**31 - 1


def _integer_problems(
        data: pd.DataFrame, series: pd.Series, column: str, name: str, low: int, high: int,
) -> list[ValueProblem]:
    present = series.notna().to_numpy()
    if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
        values = series.to_numpy(dtype='float64', na_value=np.nan)
        # The database rounds a float to the nearest integer; inf is out of
        # range. Compare against high + 1, which unlike high is exact as a
        # float for every integer type.
        rounded = np.rint(values)
        out_of_range = present & ~((rounded >= low) & (rounded < float(high + 1)))
        invalid = np.zeros(len(series), dtype=bool)
    else:
        verdicts = [_integer_verdict(v, low, high) if p else None for v, p in zip(series, present)]
        out_of_range = np.array([v == 'range' for v in verdicts], dtype=bool)
        invalid = np.array([v == 'invalid' for v in verdicts], dtype=bool)
    return (
        _problem(data, column, f'with a value outside the {name} range [{low}, {high}]', out_of_range)
        + _problem(data, column, f'with a value that is not a valid {name}', invalid)
    )


def _integer_verdict(value, low: int, high: int) -> str | None:
    """For one value bound to an integer column: 'range', 'invalid' or None (fine)."""
    if isinstance(value, (bool, np.bool_)):
        return None
    if isinstance(value, (int, np.integer)):
        number = int(value)
    elif isinstance(value, str):
        if not _INTEGER_TEXT.match(value):
            return 'invalid'
        number = int(value)
    else:
        try:
            as_float = float(value)
        except (TypeError, ValueError, OverflowError):
            return None  # not something this check understands
        if not np.isfinite(as_float):
            return 'range'
        number = int(np.rint(as_float))
    return 'range' if number < low or number > high else None


def _numeric_problems(
        data: pd.DataFrame, series: pd.Series, column: str, precision: int, scale: int,
) -> list[ValueProblem]:
    limit = 10.0 ** (precision - scale)
    present = series.notna().to_numpy()
    numbers = pd.to_numeric(series, errors='coerce').to_numpy(dtype='float64', na_value=np.nan)
    invalid = present & np.isnan(numbers)
    with np.errstate(invalid='ignore'):
        overflow = present & ~invalid & ~(np.abs(np.round(numbers, scale)) < limit)
    name = f'NUMERIC({precision}, {scale})'
    return (
        _problem(data, column, f'with a value too large for {name}, which must round to less than 10^{precision - scale}', overflow)
        + _problem(data, column, f'with a value that is not a valid {name}', invalid)
    )


def _length_problems(data: pd.DataFrame, series: pd.Series, column: str, length: int) -> list[ValueProblem]:
    present = series.notna().to_numpy()
    # Postgres silently drops trailing spaces past the limit, hence the rstrip.
    lengths = series.astype(str).str.rstrip(' ').str.len().to_numpy(dtype='float64', na_value=np.nan)
    too_long = present & (lengths > length)
    return _problem(data, column, f'with a value longer than {length} characters', too_long)


def _duplicate_problems(data: pd.DataFrame, columns: list[str]) -> list[ValueProblem]:
    if not columns or not all(c in data.columns for c in columns):
        return []
    repeated = data.duplicated(subset=columns, keep=False).to_numpy()
    label = ', '.join(columns)
    keys = data[columns[0]] if len(columns) == 1 else pd.Series(list(data[columns].itertuples(index=False, name=None)))
    return _problem(data, label, 'with a key that appears more than once in the data', repeated, values=keys)


def _parse_key_detail(detail: str | None) -> tuple[list[str], list[str], str | None] | None:
    """('Key (a, b)=(1, x) ...') -> (['a', 'b'], ['1', 'x'], referenced table or None)."""
    if not detail:
        return None
    match = _KEY_DETAIL.search(detail)
    if match is None:
        return None
    columns = [c.strip().strip('"') for c in match['columns'].split(',')]
    values = [match['values']] if len(columns) == 1 else match['values'].split(', ')
    if len(values) != len(columns):
        return None  # a value contains ', ', so the split is ambiguous
    return columns, values, match['ref']


def _key_problems(data: pd.DataFrame, key: tuple[list[str], list[str], str | None], reason: str) -> list[ValueProblem]:
    columns, values, _ = key
    if not all(c in data.columns for c in columns):
        return []
    mask = np.ones(len(data), dtype=bool)
    for column, text in zip(columns, values):
        mask &= _equals_text(data[column], text)
    label = ', '.join(columns)
    keys = data[columns[0]] if len(columns) == 1 else pd.Series(list(data[columns].itertuples(index=False, name=None)))
    return _problem(data, label, f'with a key {reason}', mask, values=keys)


def _equals_text(series: pd.Series, text: str) -> np.ndarray:
    """Which values of ``series`` the database would print as ``text``."""
    try:
        number = float(text)
    except ValueError:
        return (series.astype(str) == text).to_numpy()
    return (pd.to_numeric(series, errors='coerce') == number).to_numpy()


# --- formatting ------------------------------------------------------------

def _rows(count: int) -> str:
    return f'{count} row' if count == 1 else f'{count} rows'


def _short(value: Any, limit: int = 40) -> str:
    text = repr(value) if isinstance(value, str) else str(value)
    return text if len(text) <= limit else text[:limit - 1] + '…'


def _first_line(exc: BaseException) -> str:
    lines = str(exc).strip().splitlines()
    return lines[0] if lines else type(exc).__name__
