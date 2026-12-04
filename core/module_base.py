from __future__ import annotations

import inspect as py_inspect
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import wraps
from typing import Concatenate, Generic, Literal, TypeVar

import pandas as pd
from sqlalchemy import Column, Index, MetaData, Table, inspect
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.sql import text as sql

from orcha import current_time
from orcha.utils import kvdb
from orcha.utils.log import LogManager
from orcha.utils.sqlalchemy import create_table
from orcha.utils.write_errors import DataWriteError, to_write_error

_module_log = LogManager('module_base')

ModuleTypes = Literal[
    'SourceBase',
    'SinkBase',
    'TransformBase',
    'Other'
]


@dataclass
class ModuleConfig():
    """
    This class is used to store module configuration.
    ### Options
    - max_retries(int): The maximum number of retries to attempt.
    - retry_interval(int): The interval in seconds at which to retry.
    - notebook_mode(bool): If true, this will print exceptions rather than
        raising them *where possible*. This is intended for use in notebooks
        where only partial credentials are provided for using a few modules
        and the rest of the modules are not intended to be run and therefore
        not require credentials to be set. Calling functions of modules that
        require credentials will still raise an exception, often NoneType
        ValueError exceptions.
    - kvdb_local_fallback(bool): If true, will attempt to fall back to
        local kvdb storage when postgres is not available.
    - log_to_console(bool): If true, will print log entries to the console
        instead of sending them to the database.
    """
    max_retries: int = 1
    retry_interval: int = 10
    notebook_mode: bool = False
    kvdb_local_fallback: bool = False
    log_to_console: bool = False


GLOBAL_MODULE_CONFIG: ModuleConfig = ModuleConfig()
"""
Config used for all modules. Care should be taken when changing this
to make sure it is in scope for all modules intended to be affected.
"""


def _module_table_references(module_base: ModuleBase) -> list[dict[str, str | None]]:
    """Return stable table identity data carried by a source or sink module."""
    table_objects: list[object] = []
    tables = getattr(module_base, 'tables', None)
    if tables is not None:
        if isinstance(tables, (list, tuple, set, frozenset)):
            table_objects.extend(tables)
        else:
            table_objects.append(tables)

    table = getattr(module_base, 'table', None)
    if table is not None:
        table_objects.append(table)

    references: list[dict[str, str | None]] = []
    seen: set[tuple[str | None, str]] = set()
    for table_object in table_objects:
        table_name = getattr(table_object, 'name', None)
        if not table_name:
            continue
        schema = getattr(table_object, 'schema', None)
        reference = {
            'schema': str(schema) if schema is not None else None,
            'name': str(table_name),
        }
        key = (reference['schema'], reference['name'])
        if key not in seen:
            seen.add(key)
            references.append(reference)
    return references


def module_function(func):
    """
    Decorator for module functions that will catch any exceptions and
    raise them with the relevant module information
    """
    @wraps(func)
    def wrapper(module_base: ModuleBase, *args, **kwargs):
        owner_cls = py_inspect.getmro(module_base.__class__)[0]
        module_type = 'Other'
        entity: EntityBase | None = None
        if owner_cls is not None:
            if issubclass(owner_cls, SourceBase):
                entity = getattr(module_base, 'data_entity', None)
                module_type = 'SourceBase'
            elif issubclass(owner_cls, SinkBase):
                entity = getattr(module_base, 'data_entity', None)
                module_type = 'SinkBase'
            elif issubclass(owner_cls, TransformBase):
                module_type = 'TransformBase'
        # Either use a retry config quietly passed in via kwargs or the global
        # one. Pop it so it is not forwarded: module functions hand their
        # kwargs on (e.g. a sink's save passes them to pandas to_sql).
        module_config = kwargs.pop('module_config', GLOBAL_MODULE_CONFIG)
        if not isinstance(module_config, ModuleConfig):
            raise TypeError(
                f'{module_base.module_idk} module: module_config must be of type '
                f'ModuleConfig, not {type(module_config).__name__}'
            )

        retry_count = 0
        retry_exceptions = []
        func_complete = False
        func_return_value = None

        # get the current run times to be updated later
        current_run_times = kvdb.get(
            key='current_run_times', as_type=list,
            storage_type='local'
        )
        if current_run_times is None:
            current_run_times = []

        start_time = current_time()
        while retry_count <= module_config.max_retries and not func_complete:
            try:
                func_return_value = func(module_base, *args, **kwargs)
                end_time = current_time()
                # if the run was successful then update the current run times
                # and set the function complete flag to break the loop
                duration = (end_time - start_time).total_seconds()
                current_run_times.append({
                    'module_idk': module_base.module_idk,
                    'module_type' : module_type,
                    'module_entity': entity.module_idk if entity else None,
                    'module_tables': _module_table_references(module_base),
                    'start_time_posix': start_time.timestamp(),
                    'end_time_posix': end_time.timestamp(),
                    'duration_seconds': round(duration, 3),
                    'retry_count': retry_count,
                    'retry_exceptions': retry_exceptions,
                })
                func_complete = True
            except Exception as e:
                if isinstance(e, DataWriteError):
                    # The database rejected the data itself, so a retry would
                    # fail the same way. Raise it unwrapped so callers can
                    # catch it by type; it already names the table and rows.
                    e.module_idk = module_base.module_idk
                    raise
                # if the function failed then we should retry
                # increment the retry count and record the exception
                retry_count = retry_count + 1
                retry_exceptions.append(str(e))

                # if we're on the last retry then we should raise the exception
                # (retry_count now equals the number of attempts made)
                if retry_count > module_config.max_retries:
                    raise Exception(
                        f'Exception ({type(e).__name__}) in {module_base.module_idk} '
                        f'module: {e} (total attempts: {retry_count})'
                    ) from e
                else:
                    # if we're not on the last retry then we should wait
                    time.sleep(module_config.retry_interval)

        # save the updated run times back to the kvdb
        kvdb.store(
            storage_type='local',
            key='current_run_times',
            value=current_run_times
        )
        # print the entire kvdb for debugging
        # print(kvdb.)
        # return the value from the function
        return func_return_value

    return wrapper


@dataclass
class ModuleBase():
    """
    This is the base class for all modules. It provides a consistent module_idk
    and description for all modules.
    """
    module_idk: str
    description: str
    # TODO Some form of lineage
    # upstream: list[ModuleBase]
    # downstream: list[ModuleBase]


def wrap_all_methods_with_try_except(obj):
    """
    This is used when the module is in notebook mode
    and we want to ignore the bulk of exceptions
    """
    for attr_name in dir(obj):
        if attr_name.startswith("__"):
            continue
        attr = getattr(obj, attr_name)
        if callable(attr):
            def make_wrapper(method):
                def wrapper(*args, **kwargs):
                    try:
                        return method(*args, **kwargs)
                    except Exception as e:
                        print(f'Exception in {obj.module_idk} module: {e}')
                        # Optionally: raise
                return wrapper
            setattr(obj, attr_name, make_wrapper(attr))


@dataclass
class EntityBase(ModuleBase):
    """
    The base class for all entities which provides authentication
    details for sources and sinks to support convenient ways to
    swap in different credentials for dev, prod, etc.
    This is typically extended by a specific entity type; postgres,
    mysql, etc. to provide auth handling for that entity type.
    """
    user_name: str
    password: str
    # is_connected: bool

    # TODO Alternative approach to the wrapping of methods
    # to use an 'is_connected' check and print warnings instead
    # def __getattribute__(self, name):
    #     attr = object.__getattribute__(self, name)
    #     if callable(attr) and not name.startswith("__"):
    #         def wrapper(*args, **kwargs):
    #             if not self.is_connected:
    #                 print(f'Warning: {self.module_idk} is not connected.')
    #                 print(f'   > Skipping call to {name}()')
    #             else:
    #                 return attr(*args, **kwargs)
    #         return wrapper
    #     return attr

    def __post_init__(self):
        # Only wrap in notebook made to keep overheads down
        # rather than checking notebook_mode on every call
        if GLOBAL_MODULE_CONFIG.notebook_mode:
            wrap_all_methods_with_try_except(self)



@dataclass
class DatabaseEntity(EntityBase):
    """
    The base class for all database entities which provides the
    connection details for the database which includes the host,
    port, and database name.
    """
    host: str
    port: int
    database_name: str
    engine: Engine | None = None
    sessionmaker: sessionmaker[Session] | None = None
    _tables: list[Table] = field(default_factory=list)

    def run_query(self, query: str, bindparams: dict, return_values: bool):
        """
        Execute a query on the database using the sessionmaker
        and return the results as a dataframe.
        ### Parameters:
        - query: The query to execute
        - bindparams: The bind parameters for the query
        - return_values: If True, the results will be returned as a dataframe
        otherwise None will be returned. This is used for non-returning queries.
        """
        if self.sessionmaker is None:
            raise Exception('No sessionmaker set')
        with self.sessionmaker.begin() as db:
            result = db.execute(sql(query).bindparams(**bindparams))
            if return_values:
                return pd.DataFrame(result.mappings().all())
            else:
                return None

    def load_table(self, schema_name: str, table_name: str):
        """
        Loads a table from the database into the entity. This is a shortcut
        for registering the table with the entity without having to define it.
        """
        if self.engine is None:
            raise Exception('No engine set')
        try:
            t = Table(
                table_name,
                MetaData(schema=schema_name),
                autoload_with=self.engine
            )
            self._tables.append(t)
            return t
        except Exception as e:
            _module_log.add_entry(
                actor='load_table',
                category='load_table',
                text='Failed to load table',
                json={
                    'module_idk': self.module_idk,
                    'schema_name': schema_name,
                    'table_name': table_name,
                    'error': str(e),
                    'traceback': traceback.format_exc(),
                }
            )
            raise Exception(
                f'Error loading table {table_name} from {schema_name} schema'
            ) from e

    def define_table(
            self, schema_name: str | None,  table_name: str,
            columns: list[Column] = [], indexes: list[Index] = [],
            build=True, match_definition=True, match_indexes=True
        ):
        """
        Define a table with the given name, columns, and primary key.
        build: If True, the table will be created in the database if it does not already exist and
            checks if the column names match. If False no column name checks will be done.
        """
        if self.engine is None:
            raise Exception('No engine set')

        try:
            table = create_table(
                schema_name=schema_name,
                table_name=table_name,
                columns=columns,
                indexes=indexes,
                engine=self.engine,
                build_table=build,
                match_definition=match_definition,
                match_indexes=match_indexes
            )
        except Exception as e:
            _module_log.add_entry(
                actor='define_table',
                category='define_table',
                text='Failed to define table',
                json={
                    'module_idk': self.module_idk,
                    'schema_name': schema_name,
                    'table_name': table_name,
                    'error': str(e),
                    'traceback': traceback.format_exc(),
                }
            )
            raise e
        self._tables.append(table)
        return table

    def get_all_tables(self, schema_name: str) -> list[Table]:
        """
        Get all tables from the database
        """
        if self.engine is None:
            raise Exception('No engine set')

        tables = []
        inspector = inspect(self.engine)
        schemas = inspector.get_schema_names()

        for schema in schemas:
            if schema == schema_name or True:
                for table_name in inspector.get_table_names(schema=schema):
                    tables.append(Table(table_name, MetaData(schema=schema), autoload_with=self.engine))

        return tables

    def get_database_table(self, schema_name: str, table_name: str) -> Table:
        """
        Get a table from the database
        """
        if self.engine is None:
            raise Exception('No engine set')

        return Table(table_name, MetaData(schema=schema_name), autoload_with=self.engine)

    def read_sql(self, query: str, **kwargs) -> pd.DataFrame:
        """
        This is a wrapper around pd.read_sql
        """
        if self.engine is None:
            raise Exception('No engine set')
        return pd.read_sql(query, self.engine, **kwargs)

    def to_sql(
            self, data: pd.DataFrame, table: Table,
            if_exists: Literal['fail', 'replace', 'delete_replace', 'append', 'upsert'] = 'fail',
            index: bool = False, **kwargs
        ) -> None:
        """
        This is a wrapper around pd.to_sql except where 'upsert' is used
        and database specific upserts are used
        """
        if if_exists == 'upsert':
            raise NotImplementedError(f'{__class__.__name__} does not implement upsert')
        elif if_exists == 'delete_replace':
            raise NotImplementedError(f'{__class__.__name__} does not implement delete_replace')
        elif self.engine is None:
            raise Exception('No engine set')
        # Hand pandas a connection in a transaction we own. Given an engine,
        # pandas commits its own transaction even when the write fails, which
        # keeps the rows before the failing one on backends (e.g. sqlite) that
        # do not abort the transaction on error. Ours rolls back on error.
        with self.engine.begin() as conn:
            data.to_sql(table.name, conn, if_exists=if_exists, index=index, **kwargs)


@dataclass
class RestEntity(EntityBase):
    """
    The base class for all rest entities which provides the url.
    """
    url: str


@dataclass
class PythonEntity(EntityBase):
    """
    The base class for all python entities which provides the data.
    ### Attributes
    - credentials: A dictionary of arbitrary credentials to be used by the entity.
    """
    credentials: dict | None = None


@dataclass
class SourceBase(ModuleBase):
    """
    This is the base class for all sources. This is always extended
    by a specific source type; postgres, mysql, etc.
    While this class is abstract, it is not marked as such and will
    raise an exception if used directly.
    """
    data_entity: EntityBase | None

    # def __getattribute__(self, name):
    #     # Intercept access to "get" and return a wrapper that prints the
    #     # concrete class name before delegating to the real method.
    #     if name == 'get':
    #         try:
    #             orig = object.__getattribute__(self, name)
    #         except AttributeError:
    #             raise
    #         if callable(orig):
    #             from functools import wraps
    #             # bind orig and classname into default args to avoid creating closure freevars
    #             def _get_wrapper(*args, _orig=orig, _cls_name=self.__class__.__name__, **kwargs):
    #                 # Print the extending class name once
    #                 print(_cls_name)
    #                 # Call the original exactly once and capture its result
    #                 result = _orig(*args, **kwargs)
    #                 # Inspect the single returned value without re-calling the function
    #                 try:
    #                     import pandas as _pd  # local import to avoid heavy import at module load
    #                     if isinstance(result, _pd.DataFrame):
    #                         row_count = len(result)
    #                         print(f'rows: {row_count}')
    #                         # optional metadata store; swallow errors to avoid breaking the call
    #                         try:
    #                             kvdb.store(
    #                                 storage_type='local',
    #                                 key=f'last_get_{self.module_idk}',
    #                                 value={
    #                                     'module_idk': self.module_idk,
    #                                     'timestamp': dt.now().isoformat(),
    #                                     'row_count': row_count
    #                                 }
    #                             )
    #                         except Exception:
    #                             pass
    #                 except Exception:
    #                     # if pandas isn't available or inspection fails, ignore
    #                     pass
    #                 return result
    #             _get_wrapper = wraps(orig)(_get_wrapper)
    #             return _get_wrapper
    #     return object.__getattribute__(self, name)

    @module_function
    def get(self, **kwargs) -> pd.DataFrame | None:
        """
        The get method is used to get data from the source. Implementations
        are specific to the source type. Raises an exception if called directly
        on a SourceBase instance.
        """
        raise NotImplementedError(f'{__class__.__name__} does not implement get')


@dataclass
class DatabaseSource(SourceBase):
    """
    A generic source that executes arbitrary SQL queries
    to return any data that is required.
    Returns a dataframe.
    """
    data_entity: DatabaseEntity | None
    tables: list[Table]
    query: str

    @module_function
    def get(self, **kwargs) -> pd.DataFrame:
        """
        Get the data from the database using the query provided
        and calling the read_sql method on the data entity.
        """
        if self.data_entity is None:
            raise Exception('No data entity set for source')
        elif self.tables is None or self.tables == []:
            raise Exception('No tables set for source')
        else:
            return self.data_entity.read_sql(self.query, **kwargs)


# Used by PythonSource to bind a specific source type to its callable
GenericEntity = TypeVar('GenericEntity', bound=EntityBase)
# What a PythonSource's function returns: bound to a DataFrame or None, so sources stay
# dataframe-only. It lets get() be typed as exactly what the function declares
# (DataFrame, or DataFrame | None) rather than always DataFrame | None.
SourceData = TypeVar('SourceData', bound=pd.DataFrame | None)
 
@dataclass
class PythonSource(SourceBase, Generic[GenericEntity, SourceData]):
    """
    A generic source that executes arbitrary python code
    to return any data that is required.
    The function is called with the data entity, then any keyword
    arguments given to get(), and returns a dataframe (or None);
    get() returns what the function returns.
    """
    data_entity: GenericEntity | None
    function: Callable[Concatenate[GenericEntity, ...], SourceData]
    tables: list[Table] = field(default_factory=list)
 
    @module_function
    def get(self, **kwargs) -> SourceData:
        """
        Calls the source function with the data entity
        as the first argument and any kwargs after that
        """
        if self.data_entity is None:
            raise Exception('No data entity set for source')
        else:
            return self.function(self.data_entity, **kwargs)
 

@dataclass
class NonDataSinkBase(ModuleBase):
    """
    This is the base class for all sinks that do not use dataframes.
    This is primarily provided for value-add sinks that send non-dataframe
    data to any arbitrary destination; binary files, images, etc.
    """
    pass


@dataclass
class SinkBase(ModuleBase):
    """
    This is the base class for all sinks. This is always extended
    by a specific sink type; postgres, mysql, etc.
    While this class is abstract, it is not marked as such and will
    raise an exception if used directly.
    """
    data_entity: EntityBase | None

    def __init__(self, data_entity: EntityBase) -> None:
        """
        data_entity: The data entity to use for this sink
        """
        raise NotImplementedError(f'{__class__.__name__} does not implement __init__')

    @module_function
    def save(self, data: pd.DataFrame, **kwargs) -> None:
        """
        The save method is used to save data to the sink. Implementations
        are specific to the sink type.
        """
        raise NotImplementedError(f'{__class__.__name__} does not implement save')


@dataclass
class DatabaseSink(SinkBase):
    data_entity: DatabaseEntity
    table: Table
    if_exists: Literal['fail', 'replace', 'delete_replace', 'append', 'upsert'] = 'fail'
    index: bool = False

    @module_function
    def save(self, data: pd.DataFrame, **kwargs) -> None:
        """
        Save the data to the database using the to_sql method
        provided by the data entity.
        """
        if self.data_entity is None:
            raise Exception('No data entity set for sink')
        elif self.table is None:
            raise Exception('No table set for sink')

        # should be the first touch point for all saves, so one spot to
        # make sure the columns match and raise a nice error
        data_cols = set(data.columns)
        table_cols = set([c.name for c in self.table.columns])
        if not data_cols.issubset(table_cols):
            missing_cols = data_cols - table_cols
            raise KeyError(
                f'Columns in data provided ({missing_cols}) not found in table {self.table.name}'
            )

        try:
            self.data_entity.to_sql(
                data=data,
                table=self.table,
                if_exists=self.if_exists,
                index=self.index,
                **kwargs
            )
        except (DBAPIError, pd.errors.DatabaseError) as e:
            # Writes done in batches (upsert, delete_replace) already raise a
            # DataWriteError; this covers the rest (pandas to_sql, MSSQL MERGE).
            # pandas >= 3 wraps the SQLAlchemy error from to_sql in its own
            # DatabaseError, so look through that to the driver error.
            db_error = (e.__cause__ or e) if isinstance(e, pd.errors.DatabaseError) else e
            engine = getattr(self.data_entity, 'engine', None)
            write_error = to_write_error(
                db_error, table=self.table, data=data,
                dialect=engine.dialect.name if engine is not None else None
            )
            if write_error is None:
                raise
            raise write_error from db_error


@dataclass
class BinarySink(NonDataSinkBase):
    """
    A generic sink that takes arbitrary bytes and writes them out.
    The save_bytes method is to be implemented by the specific sink type.
    """

    @module_function
    def save(self, data: pd.DataFrame, **kwargs) -> None:
        raise NotImplementedError('save() is not a valid method for BinarySink, use save_bytes() instead')

    @module_function
    def save_bytes(self, *args, **kwargs):
        """
        Calls the sink function with the data as the first argument
        and the data entity as the second argument and any kwargs after that
        """
        raise NotImplementedError(f'{__class__.__name__} does not implement save_bytes')


# Define the type of the inputs for Transformers and Validations
T = TypeVar('T')

@dataclass
class TransformBase(ModuleBase, Generic[T]):
    transform_func: Callable[[T], pd.DataFrame]
    create_inputs: type[T]

    @module_function
    def transform(self, inputs:T, **kwargs) -> pd.DataFrame:
        """
        Perform a transformation on the inputs and return a dataframe.
        This is a wrapper around the transform_func provided and
        create_inputs is used to ensure the correct type of inputs.
        This is enables logging of module run times and retries for
        long or error-prone transformations.
        """
        return self.transform_func(inputs)


@dataclass
class ValidationBase(ModuleBase, Generic[T]):
    validate_func: Callable[[pd.DataFrame, T], bool]
    create_inputs: type[T]

    @module_function
    def validate(self, data: pd.DataFrame, inputs:T, **kwargs) -> bool:
        """
        Perform a validation on the data and inputs and return a boolean.
        This is a wrapper around the validate_func provided and
        create_inputs is used to ensure the correct type of inputs.
        This is primarily for re-use of custom validation functions.
        """
        return self.validate_func(data, inputs, **kwargs)


@dataclass
class PipelineBase(ModuleBase):
    """
    Not implemented yet
    """
    not_implemented = NotImplementedError('This method is not implemented')