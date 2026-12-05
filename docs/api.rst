
API Reference
=============

.. module:: aiosqlite

Connection
----------

.. autofunction:: connect

.. autoclass:: Connection
    :special-members: __aenter__, __aexit__, __await__

Cursors
-------

.. autoclass:: aiosqlite.cursor.Cursor
    :special-members: __aiter__, __anext__, __aenter__, __aexit__

Read Scopes
-----------

.. versionadded:: 0.23

``Connection.read_scope()`` opens a restricted context for running
untrusted, report-style SQL.  The scope is given a fixed tuple of table
names and every query is limited to a single ``SELECT`` that may only read
ordinary user tables in the ``main`` schema whose names match the tuple
case-sensitively:

.. code-block:: python

    async with aiosqlite.connect("report.db") as db:
        # The application's own writes on this connection are visible even
        # before they are committed; the report SQL cannot touch anything
        # outside the two named tables.
        async with db.read_scope(tables=("orders", "customers")) as reader:
            cursor = await reader.execute(
                "SELECT o.id, c.name "
                "FROM orders AS o "
                "JOIN customers AS c ON c.id = o.customer_id "
                "WHERE o.status = ?",
                parameters=("paid",),
            )
            async for row in cursor:
                print(row)

The ``tables`` argument must be a tuple of non-empty strings; an empty
tuple is valid and permits only queries that read no tables (such as
``SELECT 1``).  Any other shape raises ``ValueError`` when the scope is
created.

Access to system catalogs (``sqlite_master``/``sqlite_schema``), views,
virtual tables, temporary tables, attached databases, function calls
(including operators SQLite implements as functions such as ``LIKE``), and
any non-``SELECT`` statement is rejected with ``PermissionError`` before
the database can be modified.  Other SQL errors (missing tables, syntax
errors, bad parameters, …) propagate as the usual ``sqlite3`` exceptions.

The authorizer installed with :meth:`Connection.set_authorizer` is composed
with the scope's own restrictions at query execution time: denials and
``SQLITE_IGNORE`` masking from the caller's authorizer continue to apply,
and authorizer denials still raise ``sqlite3`` exceptions rather than
``PermissionError``.

Each scope cursor snapshots the result set at the moment the query
executes.  Rows already handed to the cursor remain available even if the
ordinary connection subsequently writes, commits, rolls back, or changes
its authorizer.  Cursors support ``fetchone()``, ``fetchmany()``,
``fetchall()``, async iteration and ``close()``; calling ``execute()``,
``executemany()`` or ``executescript()`` on a scope cursor raises
``PermissionError``.  After the scope context exits, using the reader or
any of its cursors raises ``RuntimeError``, including rows that were
prefetched but not yet delivered.

The ordinary connection and multiple scopes may be interleaved freely;
scopes do not hold a connection-wide lock for their lifetime, and
cancelling a waiting query does not affect the restrictions of other
calls.

.. autoclass:: aiosqlite.scope.ReadScope
    :special-members: __aenter__, __aexit__

.. autoclass:: aiosqlite.scope.ReadCursor
    :special-members: __aiter__, __aenter__, __aexit__

Refreshable snapshots
---------------------

.. versionadded:: 0.23

A long-lived in-memory connection can serve queryers while an audit process
replaces its contents with a sanitized database.  Open the serving target
with ``refreshable=True`` and refresh it from the sanitized source with
:meth:`Connection.backup` using ``replace_snapshot=True``:

.. code-block:: python

    import asyncio
    import aiosqlite

    async def audit_refresh(sanitized_path: str) -> None:
        # The sanitized database prepared by the audit pipeline.
        source = await aiosqlite.connect(sanitized_path)
        # The in-memory copy handed to queryers; it keeps serving the old
        # snapshot until the refresh is published.
        target = await aiosqlite.connect(":memory:", refreshable=True)

        def progress(status, remaining, total):
            print(f"backup pages: status={status} remaining={remaining} total={total}")

        # pages and progress are optional; name must stay "main".
        await source.backup(
            target,
            replace_snapshot=True,
            pages=1,
            progress=progress,
        )

        await source.close()

``progress`` is the usual sqlite3 backup callback, invoked as
``progress(status, remaining, total)`` on the source connection's worker
thread.  It may block (for example on a threading event used to throttle or
observe the copy): the target has its own worker thread and connection, so
queries against the old snapshot keep working while the copy is in progress.

The copy is first written to a private staging database.  Only after the
backup completes does the refresh publish, switching the target's live
database over in one step; a successful refresh returns ``None`` and every
new query on the target reads the new database.  Settings on the target
connection such as ``row_factory`` and the callback installed with
:meth:`Connection.set_authorizer` are carried onto the published database and
keep applying, including through :meth:`Connection.read_scope` queries.

Cursors created on the target before a successful publish — ordinary
:class:`Cursor` objects as well as :class:`ReadCursor` objects from
:meth:`Connection.read_scope` — are invalidated by the switch.  They can
still be ``await closed()``, but ``fetchone()``, ``fetchmany()`` and
``fetchall()`` raise :class:`RuntimeError`, as does taking the next row from
an async iteration, even when the next row was already prefetched into the
cursor's chunk buffer.  A scope that remains open can still run new queries,
which are served from the refreshed snapshot.

The new mode has strict preconditions; violations raise :class:`ValueError`:

- ``name`` must be ``"main"`` (the default);
- the target must be an open :class:`Connection` created with
  ``aiosqlite.connect(":memory:", refreshable=True)`` (a plain connection or
  a raw :mod:`sqlite3` connection is rejected);
- the source and target must be distinct, open aiosqlite connections.

The following situations raise :class:`RuntimeError` and leave the target's
data and existing cursors unchanged:

- the source has an uncommitted transaction when the copy starts;
- the target has an uncommitted transaction at publish time;
- the same target already has a refresh in progress (a concurrent second
  refresh is rejected immediately);
- the target connection has been closed before publish (the refresh raises
  :class:`RuntimeError`).

If the refresh task is cancelled before publish, the awaiter receives
:class:`asyncio.CancelledError`; no switch occurs.  If the ``progress``
callback raises and the refresh was not cancelled and the target is still
open, that exception propagates unchanged to the caller.  Any refresh that
does not reach a successful publish never modifies the target's data and
never invalidates its cursors; a later refresh can still succeed.

Ordinary ``Connection.backup()`` calls without ``replace_snapshot=True``
(including backups into raw :mod:`sqlite3` connections) keep the historical
direct-copy behavior unchanged.

Errors
------

.. autoexception:: Warning
    :members:

.. autoexception:: Error
    :members:

.. autoexception:: DatabaseError
    :members:

.. autoexception:: IntegrityError
    :members:

.. autoexception:: ProgrammingError
    :members:

.. autoexception:: OperationalError
    :members:

.. autoexception:: NotSupportedError
    :members:

Advanced
--------

.. autofunction:: register_adapter

.. autofunction:: register_converter

