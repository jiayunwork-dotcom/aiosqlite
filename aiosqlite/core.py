# Copyright Amethyst Reese
# Licensed under the MIT license

"""
Core implementation of aiosqlite proxies
"""

import asyncio
import contextlib
import logging
import sqlite3
from collections.abc import AsyncIterator, Generator, Iterable
from functools import partial
from pathlib import Path
from queue import Empty, Queue, SimpleQueue
from threading import Thread
from typing import Any, Callable, Literal, Optional, Union
from warnings import warn

from .context import contextmanager
from .cursor import Cursor
from .scope import ReadScope

__all__ = ["connect", "Connection", "Cursor"]

AuthorizerCallback = Callable[[int, str, str, str, str], int]

LOG = logging.getLogger("aiosqlite")


IsolationLevel = Optional[Literal["DEFERRED", "IMMEDIATE", "EXCLUSIVE"]]


def set_result(fut: asyncio.Future, result: Any) -> None:
    """Set the result of a future if it hasn't been set already."""
    if not fut.done():
        fut.set_result(result)


def set_exception(fut: asyncio.Future, e: BaseException) -> None:
    """Set the exception of a future if it hasn't been set already."""
    if not fut.done():
        fut.set_exception(e)


_STOP_RUNNING_SENTINEL = object()
_TxQueue = SimpleQueue[tuple[Optional[asyncio.Future], Callable[[], Any]]]


def _close_connection_quietly(conn: sqlite3.Connection) -> None:
    """Close a throwaway staging connection, never raising from cleanup."""
    with contextlib.suppress(sqlite3.Error):
        conn.close()


def _connection_worker_thread(tx: _TxQueue):
    """
    Execute function calls on a separate thread.

    :meta private:
    """
    while True:
        # Continues running until all queue items are processed,
        # even after connection is closed (so we can finalize all
        # futures)

        future, function = tx.get()

        try:
            LOG.debug("executing %s", function)
            result = function()

            if future:
                future.get_loop().call_soon_threadsafe(set_result, future, result)
            LOG.debug("operation %s completed", function)

            if result is _STOP_RUNNING_SENTINEL:
                break

        except BaseException as e:  # noqa B036
            LOG.debug("returning exception %s", e)
            if future:
                future.get_loop().call_soon_threadsafe(set_exception, future, e)


class Connection:
    def __init__(
        self,
        connector: Callable[[], sqlite3.Connection],
        iter_chunk_size: int,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        refreshable: bool = False,
    ) -> None:
        self._running = True
        self._connection: Optional[sqlite3.Connection] = None
        self._connector = connector
        self._tx: _TxQueue = SimpleQueue()
        self._iter_chunk_size = iter_chunk_size
        self._thread = Thread(target=_connection_worker_thread, args=(self._tx,))
        # Most recent authorizer installed through set_authorizer(); scope
        # queries compose their own gate with this callback per execution.
        self._authorizer: Optional[AuthorizerCallback] = None
        # True only for connections created with
        # ``aiosqlite.connect(..., refreshable=True)``; such a connection may
        # be the target of an atomic replace-snapshot backup refresh.
        self._refreshable = refreshable
        # Bumped on every successful replace-snapshot publish.  Cursors record
        # the generation they were created against and refuse all fetches
        # once it changes, so pre-swap cursors can no longer read old rows.
        self._snapshot_epoch = 0
        # Guards against concurrent refreshes targeting this connection.
        self._refresh_in_progress = False

        if loop is not None:
            warn(
                "aiosqlite.Connection no longer uses the `loop` parameter",
                DeprecationWarning,
            )

    @property
    def refreshable(self) -> bool:
        """``True`` if this connection may be atomically refreshed by backup."""
        return self._refreshable

    def __del__(self):
        if self._connection is None:
            return

        warn(
            (
                f"{self!r} was deleted before being closed. "
                "Please use 'async with' or '.close()' to close the connection properly."
            ),
            ResourceWarning,
            stacklevel=1,
        )

        # Don't try to be creative here, the event loop may have already been closed.
        # Simply stop the worker thread, and let the underlying sqlite3 connection
        # be finalized by its own __del__.
        self.stop()

    def stop(self) -> Optional[asyncio.Future]:
        """Stop the background thread. Prefer `async with` or `await close()`"""
        self._running = False

        def close_and_stop():
            if self._connection is not None:
                self._connection.close()
                self._connection = None
            return _STOP_RUNNING_SENTINEL

        try:
            future = asyncio.get_event_loop().create_future()
        except Exception:
            future = None

        self._tx.put_nowait((future, close_and_stop))
        return future

    @property
    def _conn(self) -> sqlite3.Connection:
        if self._connection is None:
            raise ValueError("no active connection")

        return self._connection

    def _execute_insert(self, sql: str, parameters: Any) -> Optional[sqlite3.Row]:
        cursor = self._conn.execute(sql, parameters)
        cursor.execute("SELECT last_insert_rowid()")
        return cursor.fetchone()

    def _execute_fetchall(self, sql: str, parameters: Any) -> Iterable[sqlite3.Row]:
        cursor = self._conn.execute(sql, parameters)
        return cursor.fetchall()

    async def _execute(self, fn, *args, **kwargs):
        """Queue a function with the given arguments for execution."""
        if not self._running or not self._connection:
            raise ValueError("Connection closed")

        function = partial(fn, *args, **kwargs)
        future = asyncio.get_event_loop().create_future()

        self._tx.put_nowait((future, function))

        return await future

    async def _connect(self) -> "Connection":
        """Connect to the actual sqlite database."""
        if self._connection is None:
            try:
                future = asyncio.get_event_loop().create_future()
                self._tx.put_nowait((future, self._connector))
                self._connection = await future
            except BaseException:
                self.stop()
                self._connection = None
                raise

        return self

    def __await__(self) -> Generator[Any, None, "Connection"]:
        self._thread.start()
        return self._connect().__await__()

    async def __aenter__(self) -> "Connection":
        return await self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    @contextmanager
    async def cursor(self) -> Cursor:
        """Create an aiosqlite cursor wrapping a sqlite3 cursor object."""
        return Cursor(self, await self._execute(self._conn.cursor))

    async def commit(self) -> None:
        """Commit the current transaction."""
        await self._execute(self._conn.commit)

    async def rollback(self) -> None:
        """Roll back the current transaction."""
        await self._execute(self._conn.rollback)

    async def close(self) -> None:
        """Complete queued queries/cursors and close the connection."""

        if self._connection is None:
            return

        try:
            await self._execute(self._conn.close)
        except Exception:
            LOG.info("exception occurred while closing connection")
            raise
        finally:
            self._connection = None
            future = self.stop()
            if future:
                await future

    @contextmanager
    async def execute(
        self, sql: str, parameters: Optional[Iterable[Any]] = None
    ) -> Cursor:
        """Helper to create a cursor and execute the given query."""
        if parameters is None:
            parameters = []
        cursor = await self._execute(self._conn.execute, sql, parameters)
        return Cursor(self, cursor)

    @contextmanager
    async def execute_insert(
        self, sql: str, parameters: Optional[Iterable[Any]] = None
    ) -> Optional[sqlite3.Row]:
        """Helper to insert and get the last_insert_rowid."""
        if parameters is None:
            parameters = []
        return await self._execute(self._execute_insert, sql, parameters)

    @contextmanager
    async def execute_fetchall(
        self, sql: str, parameters: Optional[Iterable[Any]] = None
    ) -> Iterable[sqlite3.Row]:
        """Helper to execute a query and return all the data."""
        if parameters is None:
            parameters = []
        return await self._execute(self._execute_fetchall, sql, parameters)

    @contextmanager
    async def executemany(
        self, sql: str, parameters: Iterable[Iterable[Any]]
    ) -> Cursor:
        """Helper to create a cursor and execute the given multiquery."""
        cursor = await self._execute(self._conn.executemany, sql, parameters)
        return Cursor(self, cursor)

    @contextmanager
    async def executescript(self, sql_script: str) -> Cursor:
        """Helper to create a cursor and execute a user script."""
        cursor = await self._execute(self._conn.executescript, sql_script)
        return Cursor(self, cursor)

    async def interrupt(self) -> None:
        """Interrupt pending queries."""
        return self._conn.interrupt()

    async def create_function(
        self, name: str, num_params: int, func: Callable, deterministic: bool = False
    ) -> None:
        """
        Create user-defined function that can be later used
        within SQL statements. Must be run within the same thread
        that query executions take place so instead of executing directly
        against the connection, we defer this to `run` function.

        If ``deterministic`` is true, the created function is marked as deterministic,
        which allows SQLite to perform additional optimizations. This flag is supported
        by SQLite 3.8.3 or higher, ``NotSupportedError`` will be raised if used with
        older versions.
        """
        await self._execute(
            self._conn.create_function,
            name,
            num_params,
            func,
            deterministic=deterministic,
        )

    @property
    def in_transaction(self) -> bool:
        return self._conn.in_transaction

    @property
    def isolation_level(self) -> Optional[str]:
        return self._conn.isolation_level

    @isolation_level.setter
    def isolation_level(self, value: IsolationLevel) -> None:
        self._conn.isolation_level = value

    @property
    def row_factory(self) -> Optional[type]:
        return self._conn.row_factory

    @row_factory.setter
    def row_factory(self, factory: Optional[type]) -> None:
        self._conn.row_factory = factory

    @property
    def text_factory(self) -> Callable[[bytes], Any]:
        return self._conn.text_factory

    @text_factory.setter
    def text_factory(self, factory: Callable[[bytes], Any]) -> None:
        self._conn.text_factory = factory

    @property
    def total_changes(self) -> int:
        return self._conn.total_changes

    async def enable_load_extension(self, value: bool) -> None:
        await self._execute(self._conn.enable_load_extension, value)  # type: ignore

    async def load_extension(self, path: str):
        await self._execute(self._conn.load_extension, path)  # type: ignore

    async def set_progress_handler(
        self, handler: Callable[[], Optional[int]], n: int
    ) -> None:
        await self._execute(self._conn.set_progress_handler, handler, n)

    async def set_trace_callback(self, handler: Callable) -> None:
        await self._execute(self._conn.set_trace_callback, handler)

    async def set_authorizer(
        self, authorizer_callback: Optional[AuthorizerCallback]
    ) -> None:
        """
        Set an authorizer callback to control database access.

        The authorizer callback is invoked for each SQL statement that is prepared,
        and controls whether specific operations are permitted.

        Example::

            import sqlite3

            def restrict_drops(action_code, arg1, arg2, db_name, trigger_name):
                # Deny all DROP operations
                if action_code == sqlite3.SQLITE_DROP_TABLE:
                    return sqlite3.SQLITE_DENY
                # Allow everything else
                return sqlite3.SQLITE_OK

            await conn.set_authorizer(restrict_drops)

        See ``sqlite3`` documentation for details:
        https://docs.python.org/3/library/sqlite3.html#sqlite3.Connection.set_authorizer

        :param authorizer_callback: An optional callable that receives five arguments:

            - ``action_code`` (int): The action to be authorized (e.g., ``SQLITE_READ``)
            - ``arg1`` (str): First argument, meaning depends on ``action_code``
            - ``arg2`` (str): Second argument, meaning depends on ``action_code``
            - ``db_name`` (str): Database name (e.g., ``"main"``, ``"temp"``)
            - ``trigger_name`` (str): Name of trigger or view that is doing the access,
              or ``None``

            The callback should return:

            - ``SQLITE_OK`` (0): Allow the operation
            - ``SQLITE_DENY`` (1): Deny the operation, raise ``sqlite3.DatabaseError``
            - ``SQLITE_IGNORE`` (2): Treat operation as no-op

            Pass ``None`` to remove the authorizer.
        """
        await self._execute(self._conn.set_authorizer, authorizer_callback)
        self._authorizer = authorizer_callback

    def read_scope(self, tables: tuple[str, ...]) -> ReadScope:
        """
        Create a restricted read scope for report-style SQL.

        The returned object is an async context manager.  When the scope is
        created the given ``tables`` tuple is validated and frozen as the fixed
        allowlist; every query executed through the scope's reader is a single
        ``SELECT`` that may only read ordinary user tables in the ``main``
        schema whose actual SQLite names match the allowlist exactly
        (case-sensitively).

        System catalogs, views, virtual tables, temporary tables, attached
        databases, function calls and any non-SELECT operation are rejected
        with :class:`PermissionError` before the database can change.  The
        authorizer currently installed with :meth:`set_authorizer` is composed
        with the scope's own restrictions, so its denials and masks continue
        to apply and its denials still raise ``sqlite3`` exceptions.  Other
        SQL errors propagate unchanged from ``sqlite3``.

        The scope's cursor snapshots the transaction view at query execution
        time; later writes, rollbacks or authorizer changes on the ordinary
        connection do not affect rows already handed out.  The ordinary
        connection and multiple scopes may be used concurrently and
        interleaved without waiting for a scope to exit.

        Example::

            async with db.read_scope(tables=("orders", "customers")) as reader:
                cursor = await reader.execute(
                    "SELECT o.id, c.name "
                    "FROM orders AS o "
                    "JOIN customers AS c ON c.id = o.customer_id "
                    "WHERE o.status = ?",
                    parameters=("paid",),
                )
                rows = await cursor.fetchall()

        ``tables`` must be a tuple of non-empty strings; an empty tuple is
        valid and permits only queries that read no tables (such as
        ``SELECT 1``).  Any other shape raises :class:`ValueError`.  After the
        context exits, the reader and its cursors raise :class:`RuntimeError`.

        :param tables: Fixed tuple of allowed ``main`` ordinary table names,
            matched case-sensitively against the names in ``sqlite_master``.
        """
        return ReadScope(self, tables)

    async def iterdump(self) -> AsyncIterator[str]:
        """
        Return an async iterator to dump the database in SQL text format.

        Example::

            async for line in db.iterdump():
                ...

        """
        dump_queue: Queue = Queue()

        def dumper():
            try:
                for line in self._conn.iterdump():
                    dump_queue.put_nowait(line)
                dump_queue.put_nowait(None)

            except Exception:
                LOG.exception("exception while dumping db")
                dump_queue.put_nowait(None)
                raise

        fut = self._execute(dumper)
        task = asyncio.ensure_future(fut)

        while True:
            try:
                line: Optional[str] = dump_queue.get_nowait()
                if line is None:
                    break
                yield line

            except Empty:
                if task.done():
                    LOG.warning("iterdump completed unexpectedly")
                    break

                await asyncio.sleep(0.01)

        await task

    async def backup(
        self,
        target: Union["Connection", sqlite3.Connection],
        *,
        pages: int = 0,
        progress: Optional[Callable[[int, int, int], None]] = None,
        name: str = "main",
        sleep: float = 0.250,
        replace_snapshot: bool = False,
    ) -> None:
        """
        Make a backup of the current database to the target database.

        Takes either a standard sqlite3 or aiosqlite Connection object as the target.

        With ``replace_snapshot=True`` the backup runs in *refresh mode*: the
        source database is first copied into a private staging database while
        the target keeps serving its current snapshot, and the target's live
        database is then switched over atomically at publish time.  The target
        must be an :class:`Connection` created with
        ``aiosqlite.connect(":memory:", refreshable=True)``, ``name`` must be
        ``"main"`` and source and target must be distinct open connections.

        A refresh that fails before publish (uncommitted transactions, a
        concurrent refresh, cancellation, a closed target or a progress
        callback error) leaves the target's data and cursors untouched.  After
        a successful publish every cursor created on the target beforehand
        raises :class:`RuntimeError` on fetch, while new queries read the
        refreshed database and connection settings such as ``row_factory``
        and the installed authorizer keep working.
        """
        if not replace_snapshot:
            if isinstance(target, Connection):
                target = target._conn

            await self._execute(
                self._conn.backup,
                target,
                pages=pages,
                progress=progress,
                name=name,
                sleep=sleep,
            )
            return

        await self._backup_replace_snapshot(
            target,
            pages=pages,
            progress=progress,
            name=name,
            sleep=sleep,
        )

    async def _backup_replace_snapshot(
        self,
        target: Union["Connection", sqlite3.Connection],
        *,
        pages: int,
        progress: Optional[Callable[[int, int, int], None]],
        name: str,
        sleep: float,
    ) -> None:
        """Staged copy followed by an atomic whole-database publish."""
        if name != "main":
            raise ValueError(
                "replace_snapshot refresh only supports name='main', "
                f"got name={name!r}"
            )

        if not isinstance(target, Connection):
            raise ValueError(
                "replace_snapshot refresh requires an open aiosqlite.Connection "
                "target created with aiosqlite.connect(..., refreshable=True); "
                f"got {type(target).__name__!r}"
            )

        if target is self:
            raise ValueError(
                "replace_snapshot refresh requires distinct source and target "
                "connections"
            )

        if not target._refreshable:
            raise ValueError(
                "replace_snapshot refresh target must be created with "
                "aiosqlite.connect(':memory:', refreshable=True)"
            )

        if self._connection is None or not self._running:
            raise ValueError("source connection is not open")

        if target._connection is None or not target._running:
            raise ValueError("target connection is not open")

        if target._refresh_in_progress:
            raise RuntimeError(
                "target connection already has a snapshot refresh in progress"
            )

        # Claim the target before any await so concurrent callers see the
        # refresh even if their coroutine is scheduled later.
        target._refresh_in_progress = True

        # Private staging database.  check_same_thread=False because the copy
        # is driven by the source worker thread while the publish job runs on
        # the target worker thread; all access is ordered through the worker
        # queues and the copy future.
        staging = sqlite3.connect(":memory:", check_same_thread=False)
        published = False

        try:
            def copy_job() -> None:
                source_conn = self._connection
                assert source_conn is not None

                # The backup would otherwise copy a mix of committed and
                # uncommitted pages; refuse instead of publishing a partial
                # audit snapshot.  This runs on the source worker, after all
                # previously queued source operations have completed.
                if source_conn.in_transaction:
                    raise RuntimeError(
                        "cannot refresh the target snapshot while the source "
                        "connection has an uncommitted transaction; commit or "
                        "roll back before calling backup()"
                    )

                source_conn.backup(
                    staging,
                    pages=pages,
                    progress=progress,
                    name=name,
                    sleep=sleep,
                )

            # The copy runs on the source's worker thread.  The target has its
            # own worker and live connection, so queries against the old
            # snapshot keep working here even when ``progress`` blocks.
            await self._execute(copy_job)

            if target._connection is None or not target._running:
                raise RuntimeError(
                    "target connection was closed before the refreshed "
                    "snapshot could be published"
                )

            def publish_job() -> None:
                old_conn = target._connection
                if old_conn is None or not target._running:
                    raise RuntimeError(
                        "target connection is closed; cannot publish the "
                        "refreshed snapshot"
                    )

                try:
                    target_tx_open = old_conn.in_transaction
                except sqlite3.Error as exc:
                    # The target may have been closed by a concurrent close()
                    # job just before this publish job ran on the worker.
                    raise RuntimeError(
                        "target connection is no longer usable; cannot publish "
                        "the refreshed snapshot"
                    ) from exc

                # Publishing over a connection with an open transaction would
                # split the target's view; reject without touching the live
                # database or invalidating any cursor.
                if target_tx_open:
                    raise RuntimeError(
                        "cannot publish the refreshed snapshot while the "
                        "target connection has an uncommitted transaction; "
                        "commit or roll back the target transaction first"
                    )

                # Carry connection-level settings onto the new raw connection
                # so the target's existing configuration keeps applying to
                # queries served from the refreshed database.
                staging.row_factory = old_conn.row_factory
                with contextlib.suppress(Exception):
                    staging.text_factory = old_conn.text_factory
                with contextlib.suppress(Exception):
                    staging.isolation_level = old_conn.isolation_level
                # The cached callback is the same object installed through
                # Connection.set_authorizer(); None clears the gate.
                staging.set_authorizer(target._authorizer)  # type: ignore[arg-type]

                # Atomic switch: every subsequent job on the target worker uses
                # the staging connection, and the generation bump invalidates
                # every cursor created against the previous snapshot.
                target._connection = staging
                target._snapshot_epoch += 1

                # The previous raw connection is intentionally not closed
                # here: pre-swap cursors must remain closeable and their
                # underlying cursors are still valid until released.  It is
                # closed by sqlite3 when the detached connection and its
                # cursors are garbage collected (or via explicit cursor
                # close() calls).

            await target._execute(publish_job)
            published = True
            return None

        finally:
            target._refresh_in_progress = False
            if not published:
                # The copy job may still be executing on the source worker when
                # the awaiter was cancelled or the copy raised.  Queue the
                # staging cleanup behind that job on the same worker queue so
                # the temporary connection is closed only after the backup is
                # done with it.
                self._tx.put_nowait(
                    (None, partial(_close_connection_quietly, staging))
                )


def connect(
    database: Union[str, Path],
    *,
    iter_chunk_size=64,
    loop: Optional[asyncio.AbstractEventLoop] = None,
    refreshable: bool = False,
    **kwargs: Any,
) -> Connection:
    """Create and return a connection proxy to the sqlite database.

    Set ``refreshable=True`` for an in-memory target that will receive
    atomic snapshot refreshes via
    :meth:`Connection.backup` with ``replace_snapshot=True``.
    """

    if loop is not None:
        warn(
            "aiosqlite.connect() no longer uses the `loop` parameter",
            DeprecationWarning,
        )

    def connector() -> sqlite3.Connection:
        if isinstance(database, str):
            loc = database
        elif isinstance(database, bytes):
            loc = database.decode("utf-8")
        else:
            loc = str(database)

        return sqlite3.connect(loc, **kwargs)

    return Connection(connector, iter_chunk_size, refreshable=refreshable)
