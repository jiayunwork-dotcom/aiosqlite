# Copyright Amethyst Reese
# Licensed under the MIT license

"""
Restricted read scopes for report-style SQL.

A :class:`ReadScope` is entered with :meth:`aiosqlite.Connection.read_scope`
and gives untrusted SQL a cursor that can only run a single ``SELECT`` against
an explicit, case-sensitive allowlist of ordinary ``main`` schema tables.

Enforcement happens at two layers:

* the SQL text is scanned to reject anything that is not a single
  ``SELECT``/``WITH`` statement (multiple statements and ``EXPLAIN`` are
  rejected before touching the database);
* while the query is prepared, a scope authorizer is composed with the
  authorizer currently installed on the connection via
  :meth:`aiosqlite.Connection.set_authorizer`.  SQLite's own authorizer
  reports every table, column, database and function the statement touches,
  so views, virtual tables, system catalogs, temporary/attached tables and
  function calls are all rejected.  Denials made by the scope itself are
  surfaced as :class:`PermissionError`; denials made by the caller's own
  authorizer keep propagating as ``sqlite3`` exceptions.

The complete result set is materialized when the query executes, so the
returned cursor keeps the exact transaction view of that moment even if the
ordinary connection later writes, rolls back or replaces its authorizer.
"""

import contextlib
import re
import sqlite3
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, NamedTuple, Optional

from .context import contextmanager
from .cursor import Cursor

if TYPE_CHECKING:
    from .core import Connection

__all__ = ["ReadScope", "ReadCursor"]

#: Matches the DDL of a virtual table, e.g. ``CREATE VIRTUAL TABLE foo USING …``
_VIRTUAL_TABLE_DDL = re.compile(r"^\s*CREATE\s+VIRTUAL\s+TABLE\b", re.IGNORECASE)

#: First identifier token of a statement.
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class _ScopeResult(NamedTuple):
    rows: list[Any]
    cursor: sqlite3.Cursor


def _validate_tables(tables: object) -> tuple[str, ...]:
    """Validate the fixed table allowlist passed to ``read_scope``."""
    if not isinstance(tables, tuple):
        raise ValueError(
            "read_scope tables must be a tuple of non-empty strings, "
            f"got {type(tables).__name__!r}"
        )

    for table in tables:
        if not isinstance(table, str) or table == "":
            raise ValueError(
                "read_scope tables must be a tuple of non-empty strings; "
                f"invalid entry: {table!r}"
            )

    return tables


def _has_statement_content(sql: str, start: int, end: int) -> bool:
    """Return True if ``sql[start:end]`` contains anything but comments/space."""
    i = start
    while i < end:
        ch = sql[i]
        if ch.isspace():
            i += 1
        elif ch == "-" and i + 1 < end and sql[i + 1] == "-":
            newline = sql.find("\n", i + 2, end)
            i = end if newline == -1 else newline + 1
        elif ch == "/" and i + 1 < end and sql[i + 1] == "*":
            close = sql.find("*/", i + 2, end)
            i = end if close == -1 else close + 2
        else:
            return True
    return False


def _validate_select_sql(sql: str) -> None:
    """
    Reject SQL that is not exactly one read-only SELECT statement.

    The scan is aware of SQL comments and quoted identifiers/string literals
    so semicolons inside them are not mistaken for statement separators.
    """
    if not isinstance(sql, str):
        raise TypeError(f"sql must be a string, got {type(sql).__name__!r}")

    i = 0
    n = len(sql)
    first_word: Optional[str] = None

    while i < n:
        ch = sql[i]

        if ch.isspace():
            i += 1
            continue

        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            newline = sql.find("\n", i + 2)
            i = n if newline == -1 else newline + 1
            continue

        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            close = sql.find("*/", i + 2)
            i = n if close == -1 else close + 2
            continue

        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            while i < n:
                if sql[i] == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue

        if ch == "[":
            close = sql.find("]", i + 1)
            i = n if close == -1 else close + 1
            continue

        if ch == ";":
            if _has_statement_content(sql, i + 1, n):
                raise PermissionError(
                    "read_scope only accepts a single SELECT statement; "
                    "multiple statements are not allowed"
                )
            i += 1
            continue

        if first_word is None:
            match = _IDENTIFIER.match(sql, i)
            if match is None:
                # Punctuation such as a leading parenthesis; keep looking.
                i += 1
                continue
            first_word = match.group(0).upper()
            if first_word not in ("SELECT", "WITH"):
                raise PermissionError(
                    "read_scope only allows SELECT queries, "
                    f"but the statement starts with {match.group(0)!r}"
                )
            i = match.end()
            continue

        i += 1


class _ScopeAuthorizer:
    """
    Authorizer enforcing one scope's table allowlist.

    The scope policy is applied first; the connection's existing authorizer
    is then invoked for every action the scope permits.  A scope denial is
    recorded so the executing job can translate SQLite's ``not authorized``
    error into :class:`PermissionError`, while a denial from the caller's
    authorizer is left for sqlite3 to report.
    """

    __slots__ = (
        "allowed",
        "ordinary",
        "user_authorizer",
        "scope_denial",
        "user_denied",
    )

    def __init__(
        self,
        allowed: frozenset[str],
        ordinary: frozenset[str],
        user_authorizer: Optional[object],
    ) -> None:
        self.allowed = allowed
        self.ordinary = ordinary
        self.user_authorizer = user_authorizer
        self.scope_denial: Optional[tuple] = None
        self.user_denied = False

    def _scope_allows(
        self,
        action: int,
        arg1: Optional[str],
        arg2: Optional[str],
        db_name: Optional[str],
    ) -> bool:
        if action == sqlite3.SQLITE_SELECT:
            return True

        if action == sqlite3.SQLITE_READ:
            table = arg1 or ""
            if db_name == "main":
                return table in self.allowed and table in self.ordinary
            # SQLite emits internal marker reads (empty column, no database)
            # for expressions such as CAST; validate the named table anyway.
            if db_name is None and arg2 == "":
                return table in self.allowed and table in self.ordinary
            # temp schema, attached databases, and anything else are out.
            return False

        # SQLITE_FUNCTION (including operators SQLite implements as
        # functions, e.g. LIKE), PRAGMA, DML, DDL, ATTACH, RECURSIVE, …
        return False

    def __call__(self, action: int, arg1, arg2, db_name, trigger_name) -> int:
        if self.scope_denial is None and not self._scope_allows(
            action, arg1, arg2, db_name
        ):
            self.scope_denial = (action, arg1, arg2, db_name, trigger_name)
            return sqlite3.SQLITE_DENY

        if self.user_authorizer is not None:
            result = self.user_authorizer(  # type: ignore[call-arg]
                action, arg1, arg2, db_name, trigger_name
            )
            if result == sqlite3.SQLITE_DENY:
                self.user_denied = True
                return sqlite3.SQLITE_DENY
            if result == sqlite3.SQLITE_IGNORE:
                return sqlite3.SQLITE_IGNORE

        return sqlite3.SQLITE_OK


class ReadCursor(Cursor):
    """
    Async cursor over a materialized, scope-checked SELECT snapshot.

    Supports :meth:`fetchone`, :meth:`fetchmany`, :meth:`fetchall`, async
    iteration and :meth:`close` exactly like :class:`aiosqlite.Cursor`.  The
    result rows are captured at query execution time and are unaffected by
    later transactions or authorizer changes on the underlying connection.
    Metadata (``description``, ``arraysize``, ``row_factory``, …) is
    delegated to the repository's real sqlite3 cursor.

    Re-executing the cursor with :meth:`execute`, :meth:`executemany` or
    :meth:`executescript` is rejected with :class:`PermissionError`; a scope
    cursor is bound to its single SELECT.
    """

    def __init__(
        self,
        conn: "Connection",
        scope: "ReadScope",
        result: _ScopeResult,
    ) -> None:
        super().__init__(conn, result.cursor)
        self._scope = scope
        self._snapshot: list[Any] = result.rows
        self._position = 0
        self._invalid = False
        self._close_started = False

    def _ensure_available(self) -> None:
        if (
            self._invalid
            or not self._scope.active
            or self._snapshot_epoch != self._conn._snapshot_epoch
        ):
            raise RuntimeError("read scope cursor is no longer available")

    def _ensure_row_visible(self) -> None:
        # Async iteration delivers buffered snapshot rows one at a time; apply
        # the full availability gate before each row, not only at chunk
        # boundaries.
        self._ensure_available()

    def _invalidate(self) -> None:
        """Drop the buffered snapshot when the owning scope exits."""
        self._invalid = True
        self._snapshot = []
        self._position = 0

    async def fetchone(self) -> Optional[Any]:
        """Fetch the next row of the snapshot, or ``None`` at the end."""
        self._ensure_available()
        if self._position >= len(self._snapshot):
            return None
        row = self._snapshot[self._position]
        self._position += 1
        return row

    async def fetchmany(self, size: Optional[int] = None) -> list[Any]:
        """Fetch up to ``size`` rows (or ``arraysize``) from the snapshot."""
        self._ensure_available()
        if size is None:
            size = self.arraysize
        size = max(0, int(size))
        chunk = self._snapshot[self._position : self._position + size]
        self._position += len(chunk)
        return chunk

    async def fetchall(self) -> list[Any]:
        """Fetch all remaining rows of the snapshot."""
        self._ensure_available()
        remaining = self._snapshot[self._position :]
        self._position = len(self._snapshot)
        return remaining

    async def close(self) -> None:
        """Close the cursor and release its buffered rows.  Idempotent."""
        if self._close_started:
            return
        self._close_started = True
        self._invalidate()
        self._scope._discard_cursor(self)
        # Close the underlying sqlite3 cursor on the connection's worker
        # thread, matching the base Cursor.close() dispatch.
        try:
            await self._execute(self._cursor.close)
        except sqlite3.Error:
            pass

    async def execute(
        self, sql: str, parameters: Optional[Iterable[Any]] = None
    ) -> "ReadCursor":
        raise PermissionError(
            "a read scope cursor is bound to a single SELECT; "
            "execute/executemany/executescript are not allowed"
        )

    async def executemany(
        self, sql: str, parameters: Iterable[Iterable[Any]]
    ) -> "ReadCursor":
        raise PermissionError(
            "a read scope cursor is bound to a single SELECT; "
            "execute/executemany/executescript are not allowed"
        )

    async def executescript(self, sql_script: str) -> "ReadCursor":
        raise PermissionError(
            "a read scope cursor is bound to a single SELECT; "
            "execute/executemany/executescript are not allowed"
        )


class ReadScope:
    """
    An async context manager bounding report SQL to named main tables.

    Instances are created by :meth:`aiosqlite.Connection.read_scope`; do not
    instantiate directly.  The table tuple is validated and frozen when the
    scope is created, and every query is checked against that fixed list using
    exact, case-sensitive matching against the names stored in SQLite's
    ``sqlite_master``.

    Example::

        async with db.read_scope(tables=("orders", "customers")) as reader:
            cursor = await reader.execute(
                "SELECT o.id, c.name "
                "FROM orders o JOIN customers c ON c.id = o.customer_id "
                "WHERE o.status = ?",
                parameters=("paid",),
            )
            async for row in cursor:
                ...
            await cursor.close()

    The scope may be used by multiple coroutines and interleaved with ordinary
    connection calls and other scopes; no lock is held for the scope's
    lifetime.  After the ``async with`` block exits, using the reader or any
    cursor it handed out raises :class:`RuntimeError`.
    """

    def __init__(self, conn: "Connection", tables: tuple[str, ...]) -> None:
        self._conn = conn
        # Copy into a plain tuple so the fixed list cannot share storage
        # with any caller-provided tuple subclass.
        self._tables: tuple[str, ...] = tuple(_validate_tables(tables))
        self._allowed: frozenset[str] = frozenset(self._tables)
        self._active = True
        self._cursors: set[ReadCursor] = set()

    @property
    def tables(self) -> tuple[str, ...]:
        """The fixed, validated allowlist for this scope."""
        return self._tables

    @property
    def active(self) -> bool:
        """``True`` until the scope context exits or :meth:`close` runs."""
        return self._active

    async def __aenter__(self) -> "ReadScope":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the scope and invalidate every cursor it handed out."""
        if not self._active:
            return
        self._active = False
        cursors = list(self._cursors)
        self._cursors.clear()
        for cursor in cursors:
            cursor._invalidate()
        # Best-effort release of the underlying sqlite3 cursors.  Fetching is
        # already impossible; never let cleanup mask the body's exception.
        for cursor in cursors:
            try:
                await cursor.close()
            except Exception:  # noqa: BLE001
                pass

    def _discard_cursor(self, cursor: ReadCursor) -> None:
        self._cursors.discard(cursor)

    @contextmanager
    async def execute(
        self, sql: str, parameters: Any = ()
    ) -> ReadCursor:
        """
        Run one scoped SELECT and return a snapshot :class:`ReadCursor`.

        The query is validated against the scope's fixed table list and the
        authorizer currently installed on the connection is composed with the
        scope's own restrictions.  Placeholders and ordinary table joins are
        supported.  Scope violations raise :class:`PermissionError`; other
        SQL errors propagate as ``sqlite3`` exceptions.
        """
        if not self._active:
            raise RuntimeError(
                "read scope has been closed; cannot execute queries"
            )

        if parameters is None:
            parameters = ()

        _validate_select_sql(sql)

        result = await self._conn._execute(self._execute_job, sql, parameters)

        if not self._active:
            # The scope exited while this query was queued/running; the
            # materialized snapshot must not be delivered.  Release the raw
            # cursor on the worker thread before raising.
            with contextlib.suppress(sqlite3.Error, ValueError):
                await self._conn._execute(result.cursor.close)
            raise RuntimeError(
                "read scope has been closed; the query result is no longer "
                "available"
            )

        cursor = ReadCursor(self._conn, self, result)
        self._cursors.add(cursor)
        return cursor

    def _execute_job(self, sql: str, parameters: Any) -> _ScopeResult:
        """Worker-thread job: classify, authorize, execute, snapshot."""
        db = self._conn
        conn = db._conn
        user_authorizer: Any = db._authorizer

        # Build the set of actual ordinary main-schema user tables.  This
        # internal catalog inspection is not the report query, so run it
        # without the caller's authorizer in the way; the previous
        # authorizer is always restored below.
        conn.set_authorizer(None)
        try:
            catalog = conn.execute(
                "SELECT name, sql FROM main.sqlite_master "
                "WHERE type = 'table'"
            ).fetchall()
        finally:
            conn.set_authorizer(user_authorizer)

        ordinary: set[str] = set()
        for name, ddl in catalog:
            if not isinstance(name, str) or name.startswith("sqlite_"):
                continue
            if isinstance(ddl, str) and _VIRTUAL_TABLE_DDL.match(ddl):
                continue
            ordinary.add(name)

        gate = _ScopeAuthorizer(
            self._allowed, frozenset(ordinary), user_authorizer
        )
        conn.set_authorizer(gate)
        raw_cursor: Optional[sqlite3.Cursor] = None
        try:
            try:
                raw_cursor = conn.execute(sql, parameters)
                rows = raw_cursor.fetchall()
            except sqlite3.Error as exc:
                if raw_cursor is not None:
                    with contextlib.suppress(sqlite3.Error):
                        raw_cursor.close()
                if gate.scope_denial is not None and not gate.user_denied:
                    raise PermissionError(
                        _denial_message(gate.scope_denial, self._tables)
                    ) from exc
                raise

            return _ScopeResult(rows=list(rows), cursor=raw_cursor)
        finally:
            conn.set_authorizer(user_authorizer)


def _denial_message(denial: tuple, tables: tuple[str, ...]) -> str:
    action, arg1, arg2, db_name, _trigger = denial
    allowlist = ", ".join(repr(t) for t in tables) or "<empty>"
    if action == sqlite3.SQLITE_READ:
        target = f"{db_name or 'main'}.{arg1!r}"
        return (
            f"read_scope denied access to {target}: only ordinary main-schema "
            f"user tables in the fixed allowlist [{allowlist}] are readable"
        )
    if action == sqlite3.SQLITE_FUNCTION:
        return (
            f"read_scope does not allow function calls "
            f"(function {arg2 or arg1!r}); allowlist [{allowlist}]"
        )
    action_name = {
        sqlite3.SQLITE_PRAGMA: "PRAGMA",
        sqlite3.SQLITE_INSERT: "INSERT",
        sqlite3.SQLITE_UPDATE: "UPDATE",
        sqlite3.SQLITE_DELETE: "DELETE",
        sqlite3.SQLITE_ATTACH: "ATTACH",
        sqlite3.SQLITE_RECURSIVE: "recursive CTE",
    }.get(action, f"action {action}")
    return f"read_scope does not allow {action_name} operations"
