from __future__ import annotations

import re
from secrets import token_hex
from typing import Literal

import pandas as pd
from sqlalchemy import (
    TIMESTAMP,
    Column,
    DateTime,
    Index,
    MetaData,
    String,
    Table,
    create_engine,
    delete,
    inspect,
)
from sqlalchemy import insert as sqla_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.mssql import NVARCHAR
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Engine
from sqlalchemy.engine.row import Row
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.declarative import DeclarativeMeta
from sqlalchemy.orm import Session, sessionmaker, declarative_base
from sqlalchemy.schema import CreateSchema
from sqlalchemy.sql import text as sql

from orcha.utils.write_errors import to_write_error

_SCAFFOLD_CACHE: dict[str, tuple[DeclarativeMeta, Engine, sessionmaker[Session]]] = {}

CHUNK_SIZE = 1000
"""
mssql has a limit of 1000 rows per insert statement
however we use this as a general limit for all databases
to keep performance and memory more consistent across
all database types
"""

def postgres_partial_scaffold(
        user: str,
        passwd: str,
        server: str,
        db: str,
        application_name: str
    ):
    """
    Creates a connection to a database without a schema or
    declarative base object. Returns the engine and sessionmaker.
    Postgres specific connection parameters are set here.
    """
    engine = create_engine(
        f'postgresql+psycopg://{user}:{passwd}@{server}/{db}?application_name={application_name}',
        pool_size=50,
        max_overflow=2,
        pool_recycle=300,
        pool_use_lifo=True
    )
    session = sessionmaker(bind=engine, expire_on_commit=False)
    return engine, session


def postgres_scaffold(
        user: str,
        passwd: str,
        server: str,
        db: str,
        schema: str,
        application_name: str
    ):
    """
    Creates a connection to a specific database and schema,
    and returns the SQLAlchemy Base object, engine and sessionmaker.
    Postgres specific connection parameters are set here.
    """
    if schema not in _SCAFFOLD_CACHE:
        engine, session = postgres_partial_scaffold(
            user, passwd, server, db, application_name
        )
        Base = declarative_base(metadata=MetaData(schema=schema))

        _SCAFFOLD_CACHE[schema] = (Base, engine, session)
    if schema in _SCAFFOLD_CACHE:
        return _SCAFFOLD_CACHE[schema]
    else:
        raise Exception('Failed to create scaffold for: ' + schema)


def mssql_partial_scaffold(user: str, passwd: str, server: str, db: str):
    """
    Creates a connection to a database without a schema or
    declarative base object. Returns the engine and sessionmaker.
    MSSQL specific connection parameters are set here.
    """
    engine = create_engine(
        f'mssql+pymssql://{user}:{passwd}@{server}/{db}'
    )
    session = sessionmaker(bind=engine)
    return engine, session


def sqlite_partial_scaffold(db_path: str):
    """
    Creates a connection to a SQLite database without a schema or
    declarative base object. Returns the engine and sessionmaker.
    SQLite specific connection parameters are set here.
    """
    engine = create_engine(f'sqlite:///{db_path}')
    session = sessionmaker(bind=engine)
    return engine, session


def sqlalchemy_build(base: DeclarativeMeta, engine: Engine, schema_name: str):
    """
    General build function for SQLAlchemy schema and tables.
    Uses the provided engine so is database agnostic.
    """
    sqlalchemy_build_schema(schema_name, engine)

    # Load the metadata from the existing database
    existing_metadata = MetaData()
    existing_metadata.reflect(bind=engine)

    # Compare the existing metadata to the metadata in your code
    for table_name, table in base.metadata.tables.items():
        if table_name in existing_metadata.tables:
            if existing_metadata.tables is None:
                continue
            existing_table = existing_metadata.tables[table_name]
            if not tables_match(table, existing_table):
                raise Exception(f'Table {table} does not match the definition in the code.')


    base.metadata.create_all(engine, checkfirst=True)


def sqlalchemy_build_schema(schema_name: str, engine: Engine):
    """
    Creates a schema in the database if it does not already exist.
    """
    engine_inspect = inspect(engine)
    if engine_inspect is None:
        raise Exception('Engine inspect failed for schema: ' + schema_name)
    if schema_name not in engine_inspect.get_schema_names():
        with engine.begin() as db:
            db.execute(CreateSchema(schema_name))


def sqlalchemy_build_table(table: Table, engine: Engine):
    """
    Creates a table in the database if it does not already exist.
    """
    table.create(engine, checkfirst=True)


def check_definitions(table: Table, engine: Engine, match_indexes: bool = True):
    """
    Loads the existing table from the database and checks that the
    provided table definition matches that in the database.
    Raises an exception if the definitions do not match or returns True for convenience.
    """
    engine_inspect = inspect(engine)
    if engine_inspect is None:
        raise Exception('Engine inspect failed for table: ' + table.name)
    # If the table exists, check that the columns match
    existing_table = Table(table.name, MetaData(schema=table.schema), autoload_with=engine)
    table_match, match_str = tables_match(table, existing_table)
    if not table_match:
        raise Exception(f'Table "{table}" does not match the database table defintion: {match_str}')
    # If the table exists, check that the indexes match
    if match_indexes:
        index_match, match_str = indexes_match(table, existing_table)
        if not index_match:
            raise Exception(f'Table "{table}" does not match the database table defintion: {match_str}')
    return True

def indexes_match(table1, table2):
    """
    Checks if the indexes of two SQLAlchemy tables match.
    """
    if len(table1.indexes) != len(table2.indexes):
        return False, 'Index count mismatch'
    for index1 in table1.indexes:
        index2 = None
        for index in table2.indexes:
            if index.name == index1.name:
                index2 = index
                break

        if index2 is None:
            return False, f'Index {index1.name} not in {table2.name}'

        index1_cols = [col.name for col in index1.columns]
        index2_cols = [col.name for col in index2.columns]
        for col_name in index1_cols:
            if col_name not in index2_cols:
                return False, f'Index column mismatch: definition columns {index1_cols}, database columns {index2_cols}'

    return True, ''


def tables_match(table1, table2):
    """
    Checks if the column names and types of two SQLAlchemy tables match.
    """
    t1_missing_names = set(table1.columns.keys()) - set(table2.columns.keys())
    t2_missing_names = set(table2.columns.keys()) - set(table1.columns.keys())

    if len(t1_missing_names) > 0:
        return False, f'Table {table1.name} is missing columns: {t1_missing_names}'
    if len(t2_missing_names) > 0:
        return False, f'Table {table2.name} is missing columns: {t2_missing_names}'

    for column1 in table1.columns:
        column2 = table2.columns[column1.name]
        # DateTime and TIMESTAMP are functionally equivalent so mark them as equal
        if isinstance(column1.type, DateTime) and isinstance(column2.type, TIMESTAMP):
            continue
        if isinstance(column2.type, DateTime) and isinstance(column1.type, TIMESTAMP):
            continue
        # Make sure column types match exactly, this includes length,
        # precision, collation, etc. Must compare text representations
        # of the types as the types themselves compare to false.
        if str(column1.type) != str(column2.type):
            return False, f'Column {column1.name} type mismatch: {column1.type} != {column2.type}'
    return True, ''


def create_table(
        schema_name: str | None,  table_name: str,
        engine: Engine,
        columns: list[Column], indexes: list[Index] = [],
        match_definition: bool = True,
        match_indexes: bool = True,
        build_table: bool = True
    ):
    """
    Returns an SQLAlchemy Table object with the given name, column definitions.
    Optionally can build this table in the database or not.
    """
    # Typically for sqlite which doesnt use schemas
    if schema_name is None:
        metadata = MetaData()
    else:
        metadata = MetaData(schema=schema_name)
    table = Table(
        table_name,
        metadata,
        *columns,
        *indexes
    )
    if build_table:
        sqlalchemy_build_table(table, engine)
    if match_definition:
        check_definitions(table, engine, match_indexes)

    return table


def sqlalchemy_replace(
        session: sessionmaker, table: Table, data: pd.DataFrame, chunksize: int = CHUNK_SIZE
    ):
    """
    Replaces the data in a table with the data in a dataframe.
    Uses the session to execute the replace statement and chunk the data
    to reduce memory usage.
    """
    with session.begin() as db:
        delete_stmt = delete(table)
        db.execute(delete_stmt)
        # Chunk data to reduce peak memory usage
        # when converting large dataframes to rows
        for start in range(0, len(data), chunksize):
            rows = _records(data.iloc[start:start+chunksize])
            insert_stmt = sqla_insert(table).values(rows)
            _execute_batch(db, insert_stmt, table, data, start, start + len(rows))


def _records(chunk: pd.DataFrame) -> list[dict]:
    """
    The rows of ``chunk`` as dicts to insert, with missing values (NaN, NaT,
    pd.NA) as None so they are written as NULL. Left as NaN, a missing value in
    a Postgres integer column fails with 'integer out of range' (pandas makes an
    integer column with a gap float64) and in a text column is stored as the
    string 'NaN'; pymssql cannot bind NaN at all:
    https://stackoverflow.com/questions/52862703/error-while-inserting-records-with-null-values-into-sql-server-using-pymssql
    """
    rows = chunk.to_dict('records')
    for r in rows:
        for k, v in r.items():
            # is_scalar keeps list/dict values (ARRAY, JSON columns) away from
            # pd.isna, which would return an array for them
            if v is not None and pd.api.types.is_scalar(v) and pd.isna(v):
                r[k] = None
    return rows


def _execute_batch(db: Session, stmt, table: Table, data: pd.DataFrame, start: int, stop: int) -> None:
    """
    Execute one batch of a write of ``data`` to ``table``. If the database
    rejects the rows, raise a ``DataWriteError`` naming the offending column,
    rows and values instead of the driver error with the whole batch's SQL.
    """
    try:
        db.execute(stmt)
    except DBAPIError as e:
        write_error = to_write_error(
            e, table=table, data=data,
            dialect=db.get_bind().dialect.name, batch=(start, stop)
        )
        if write_error is None:
            raise
        raise write_error from e


def postgres_upsert(
        session: sessionmaker, table: Table, data: pd.DataFrame, chunksize: int = CHUNK_SIZE
    ) -> None:
    """
    Performs an upsert operation on a PostgreSQL table using
    on_conflict_do_update. This is done in chunks to reduce memory
    usage when upserting large dataframes.
    """
    if len(data) == 0:
        return None

    with session.begin() as db:
        table_inspect = inspect(table)
        if table_inspect is None:
            return None
        index_elements = [column.name for column in table_inspect.primary_key]
        if len(index_elements) == 0:
            raise Exception('Cannot upsert on table with no Primary Key')
        for start in range(0, len(data), chunksize):
            rows = _records(data.iloc[start:start+chunksize])
            stmt = pg_insert(table).values(rows)
            update_dict = {}
            for column in table_inspect.columns:
                if column.primary_key:
                    continue
                update_dict[column.name] = getattr(stmt.excluded, column.name)
            stmt = stmt.on_conflict_do_update(
                index_elements=index_elements,
                set_=update_dict
            )
            _execute_batch(db, stmt, table, data, start, start + len(rows))


def sqlite_upsert(
        session: sessionmaker, table: Table, data: pd.DataFrame, chunksize: int = CHUNK_SIZE
    ) -> None:
    """
    Performs an upsert operation on a SQLite table using
    OR REPLACE. This is done in chunks to reduce memory
    usage when upserting large dataframes.
    """
    if len(data) == 0:
        return None

    with session.begin() as db:
        table_inspect = inspect(table)
        if table_inspect is None:
            return None
        index_elements = [column.name for column in table_inspect.primary_key]
        if len(index_elements) == 0:
            raise Exception('Cannot upsert on table with no Primary Key')
        for start in range(0, len(data), chunksize):
            rows = _records(data.iloc[start:start+chunksize])
            stmt = sqlite_insert(table).values(rows)
            stmt = stmt.prefix_with('OR REPLACE')
            _execute_batch(db, stmt, table, data, start, start + len(rows))


_MSSQL_COLLATION_CACHE: dict[str, tuple[str, str]] = {}
"""
Cache of ``(server_collation, database_collation)`` keyed by engine URL. Both
are static for a given server/database, so we look them up once rather than on
every upsert.
"""

_COLLATABLE_TYPES = ('varchar', 'char', 'text', 'nchar', 'nvarchar', 'ntext')


def _needs_collation(column_type: str) -> bool:
    """True if the column type is a string type that carries a collation."""
    lowered = column_type.lower()
    return any(t in lowered for t in _COLLATABLE_TYPES)


def _already_has_collation(column_type: str) -> bool:
    """True if the column type string already specifies a COLLATE clause."""
    return 'collate' in column_type.lower()


def _mssql_collations(session, conn) -> tuple[str, str]:
    """
    Return ``(server_collation, database_collation)`` for the connection,
    caching the result by engine URL (collations don't change at runtime).
    """
    key = str(conn.engine.url)
    cached = _MSSQL_COLLATION_CACHE.get(key)
    if cached is not None:
        return cached
    row = session.execute(sql('''
        SELECT
            CAST(SERVERPROPERTY('Collation') AS VARCHAR) AS ServerCollation,
            CAST(DATABASEPROPERTYEX(:db, 'Collation') AS VARCHAR) AS DatabaseCollation;
    ''').bindparams(db=conn.engine.url.database)).fetchone()
    if row is None or row.ServerCollation is None or row.DatabaseCollation is None:
        raise Exception('Failed to get server/database collation')
    result = (row.ServerCollation, row.DatabaseCollation)
    _MSSQL_COLLATION_CACHE[key] = result
    return result
 
 
def _mssql_temp_table_dtypes(data: pd.DataFrame, table: Table) -> dict[str, NVARCHAR]:
    """
    The SQL types of the text columns of the temporary table ``mssql_upsert``
    stages ``data`` in, so text goes in as NVARCHAR.
 
    Text is any object column, or a pandas string dtype: ``string`` (pd.NA for
    missing) or ``str``, the default for text from pandas 3 (NaN for missing).
    Left to pandas, a string-dtype column is created as TEXT, which isn't
    Unicode: characters outside the database code page come back as '?'.
    """
    dtypes: dict[str, NVARCHAR] = {}
    for col in data.columns:
        col = str(col)
        dtype = data[col].dtype
        if not (pd.api.types.is_object_dtype(dtype) or pd.api.types.is_string_dtype(dtype)):
            continue
        col_def = table.columns.get(col)
        if col_def is not None and isinstance(col_def.type, String):
            # Honor the table's declared length. A length of None means
            # VARCHAR/NVARCHAR(MAX); preserve it (NVARCHAR(None) renders as
            # NVARCHAR(max)) rather than collapsing it to a finite,
            # truncating length.
            dtypes[col] = NVARCHAR(col_def.type.length)
        else:
            # Not a declared string column (e.g. an extra column in the data,
            # or a non-string type): size from the max length observed in the
            # data (capped at 4000, or 200 as a safe default).
            try:
                sample_max = int(data[col].astype(str).str.len().max())
                length = max(1, min(4000, sample_max or 200))
            except Exception:
                length = 200
            dtypes[col] = NVARCHAR(length)
    return dtypes
 
 
def mssql_upsert(
        data: pd.DataFrame,
        s_maker: sessionmaker[Session],
        table: Table,
        chunksize: int = CHUNK_SIZE,
        **kwargs
    ):
    """
    Performs an upsert operation on a MSSQL table using
    MERGE. This is done in chunks to reduce memory
    usage when upserting large dataframes.
    A temporary table is created to hold the data and then
    merged with the target table.
    """
    if len(data) == 0:
        return None
    with s_maker.begin() as session:
        conn = session.connection()
        table_inspect = inspect(table)
        if table_inspect is None:
            return None
 
        temp_table = f'#temp_{token_hex(16)}'
        merge_on = [column.name for column in table_inspect.primary_key]
        non_pk_cols = [
            c.name
            for c in table_inspect.columns if c.name not in merge_on
        ]
        # Remove any columns that aren't in the data to avoid column
        # name errors; e.g. __valid_to in temporal tables
        non_pk_cols = [c for c in non_pk_cols if c in data.columns]
 
        if len(merge_on) == 0:
            raise Exception('Cannot upsert on table with no Primary Key')
 
        schema_str = str(table.schema)
        if schema_str is None:
            raise Exception('Table schema is None')
        if schema_str[0] != '[':
            schema_str = '[' + schema_str
        if schema_str[-1] != ']':
            schema_str = schema_str + ']'
 
        data.to_sql(
            name=temp_table,
            schema=schema_str,
            con=conn,
            method='multi',
            chunksize=chunksize,
            index=False,
            dtype=_mssql_temp_table_dtypes(data, table)
        )

        # The temp table inherits the *server* collation, so if the target
        # database has a different collation the MERGE join on string columns
        # would raise a collation conflict. Realign the temp table's string
        # columns to the database collation to prevent that. When the two
        # collations already match this is a no-op, so it's skipped entirely.
        server_collation, collation = _mssql_collations(session, conn)
        alter_stmts: list[str] = []
        for column in data.columns:
            # Compile against the MSSQL dialect so MAX and length survive; a plain
            # str() renders a MAX column as bare 'VARCHAR', which SQL Server treats
            # as VARCHAR(1) and would silently truncate the temp column to 1 char.
            column_type = str(table_inspect.columns[column].type.compile(dialect=conn.dialect))
            if not _needs_collation(column_type):
                continue
            if _already_has_collation(column_type):
                # Use whatever collation the column type already specifies
                # (stripping any stray quotes from the reflected type string).
                alter_stmts.append(
                    f'ALTER TABLE {temp_table} '
                    f'ALTER COLUMN [{column}] {column_type.replace(chr(34), "")}'
                )
            elif collation != server_collation:
                alter_stmts.append(
                    f'ALTER TABLE {temp_table} '
                    f'ALTER COLUMN [{column}] {column_type} COLLATE {collation}'
                )
        if alter_stmts:
            # One round trip rather than one per column.
            session.execute(sql(';\n'.join(alter_stmts)))

        merge_stmt = f'''
            MERGE {schema_str}.{table.name} WITH (HOLDLOCK, UPDLOCK) AS target
            USING {temp_table} AS source
            ON (
                {' AND '.join(f'source.[{c}] = target.[{c}]' for c in merge_on)}
            )
            WHEN NOT MATCHED BY TARGET THEN
                INSERT ({', '.join([f'[{c}]' for c in data.columns])})
                VALUES ({', '.join(f'source.[{c}]' for c in data.columns)})'''
        # Only emit WHEN MATCHED when there is something to update; a table whose
        # columns are all part of the primary key has no non-PK columns, and an
        # empty SET clause is a syntax error.
        if non_pk_cols:
            merge_stmt += f'''
            WHEN MATCHED THEN UPDATE SET
                {', '.join(f'target.[{c}] = source.[{c}]' for c in non_pk_cols)}'''
        merge_stmt += ';'
        session.execute(sql(merge_stmt))
        session.execute(sql(f'DROP TABLE {temp_table}'))


def _sanitize_sql(input_str: str) -> str:
    # drop ; and --
    sanitized_str = re.sub(r';|--', '', input_str)
    # If the string has changed, call the function again
    if sanitized_str != input_str:
        return _sanitize_sql(sanitized_str)
    # Return the sanitized string
    return sanitized_str


def _split_table_name(table_name: str) -> tuple[str, str]:
    if '.' not in table_name:
        raise Exception('Table name must be in the format: schema.table')
    if '].[' in table_name:
        split = table_name.split('].[')
        split[0] = split[0] + ']'
        split[1] = '[' + split[1]
    elif '].' in table_name:
        split = table_name.split('].')
        split[0] = split[0] + ']'
    elif '.[' in table_name:
        split = table_name.split('.[')
        split[1] = '[' + split[1]
    else:
        split = table_name.split('.')
    if len(split) != 2:
        raise Exception('Table name must be in the format: schema.table')

    return (f'{split[0]}', f'{split[1]}')


def get(
        s_maker: sessionmaker[Session],
        table: str,
        select_columns: list | Literal['*'],
        match_pairs: list[tuple[str, str, str]] = [],
        match_type: Literal['AND', 'OR'] = 'AND'
    ) -> list[Row]:
    """
    Returns rows from a database table that match the specified criteria.

    Args:
        session: The SQLAlchemy session to use for the database connection.
        table: The name of the database table to query; 'schema.table' format.
        select_columns: A list of column names to include in the query results.
        match_pairs: A list of tuples representing the column name and value to match.
            Defaults to an empty list, which returns all rows in the table.
        match_type: The type of join to use for the match_pairs. Must be 'AND' or 'OR'.
            Defaults to 'AND'.

    Returns:
        A list of tuples representing the query results.
    """
    match_type = _sanitize_sql(match_type) # type: ignore - literal is a string
    if isinstance(select_columns, list):
        # If it's a list, make the appropriate string,
        # otherwise we just leave it as '*'
        select_columns = ', '.join([_sanitize_sql(c) for c in select_columns])  # type: ignore

    # Just make sure nothing funny was passed through accidentally
    schema, table_name = _split_table_name(table)
    table_name = _sanitize_sql(table_name)
    schema = _sanitize_sql(schema)
    match_pairs = [(col, compr, test) for col, compr, test in match_pairs]

    # add an index column to match_pairs to handle duplicate keys
    # e.g. where id=5 or id=6, without the index only the last 'id' would be used
    mp_indexed = [(i, col, compr, test) for i, (col, compr, test) in enumerate(match_pairs)]
    if len(match_pairs) == 0:
        pairs_query = ''
    else:
        pairs_query = [f'{_sanitize_sql(k)} {compr} :{f"{i}_{k}"}' for i, k , compr, _ in mp_indexed]
        pairs_query = f' {match_type} '.join(pairs_query)

    q_str = f'''
        SELECT {select_columns}
        FROM {schema}.{table_name}
        {f'WHERE {pairs_query}' if pairs_query else ''}
    '''
    with s_maker.begin() as session:
        # only keep the first and last values of each key
        mp_sql_params = {f'{i}_{k}': v for i, k, c, v in mp_indexed}
        # print(sql(q_str).bindparams(**mp_sql_params).compile(
        #     dialect=postgresql.dialect(),
        #     compile_kwargs={"literal_binds": True}
        # ))
        return list(session.execute(sql(q_str).bindparams(**mp_sql_params)).all())



def get_latest_versions(
        session_maker: sessionmaker[Session],
        table: str,
        key_columns: list, version_column: str,
        select_columns: list | Literal['*'], match_pairs: list[tuple[str, str, str]] = [],
        match_type: Literal['AND', 'OR'] = 'AND'
    ) -> list[Row]:
    """
    Returns the latest versions of rows in a database table that match the specified criteria.
    This is used when a table contains multiple versions of the same key.

    Args:
        session_maker: The SQLAlchemy session maker to use for the database connection.
        table: The name of the database table to query; 'schema.table' format.
        key_columns: A list of column names that make up the primary key of the table.
        version_column: The name of the column that contains the version number.
        select_columns: A list of column names to include in the query results.
        match_pairs: A list of tuples representing the column name and value to match.
            Defaults to an empty list, which returns all rows in the table.
        match_type: The type of join to use for the match_pairs. Must be 'AND' or 'OR'.
            Defaults to 'AND'.

    Returns:
        A list of tuples representing the query results.
    """
    match_type = _sanitize_sql(match_type) # type: ignore - literal is a string
    # add an index column to match_pairs to handle duplicate keys
    # e.g. where id=5 or id=6, without the index only the last 'id' would be used
    mp_indexed = [(i, col, compr, test) for i, (col, compr, test) in enumerate(match_pairs)]
    if len(match_pairs) == 0:
        pairs_query = ''
    else:
        pairs_query = [f'{_sanitize_sql(k)} {compr} :{f"{i}_{k}"}' for i, k , compr, _ in mp_indexed]
        pairs_query = f' {match_type} '.join(pairs_query)

    if isinstance(select_columns, list):
        # If it's a list, make the appropriate string,
        # otherwise we just leave it as '*'
        select_columns = ', '.join([_sanitize_sql(c) for c in select_columns])  # type: ignore

    # Just make sure nothing funny was passed through accidentally
    key_columns = [_sanitize_sql(c) for c in key_columns]
    version_column = _sanitize_sql(version_column)

    q_str = f'''
        SELECT DISTINCT ON({', '.join(key_columns)})
            {select_columns}
        FROM {table}
        {f'WHERE {pairs_query}' if pairs_query else ''}
        ORDER BY {', '.join(key_columns)}, {version_column} DESC
    '''
    with session_maker.begin() as tx:
        # only keep the first and last values of each key
        mp_sql_params = {f'{i}_{k}': v for i, k, c, v in mp_indexed}
        # print(sql(q_str).bindparams(**mp_sql_params).compile(
        #     dialect=postgresql.dialect(),
        #     compile_kwargs={"literal_binds": True}
        # ))
        data = tx.execute(sql(q_str).bindparams(**mp_sql_params)).all()

    return list(data)