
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

