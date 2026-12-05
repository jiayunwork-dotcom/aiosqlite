# Copyright Amethyst Reese
# Licensed under the MIT license

import asyncio
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest import IsolatedAsyncioTestCase

import aiosqlite


class ReadScopeTest(IsolatedAsyncioTestCase):
    def setUp(self):
        td = TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.dir = Path(td.name)
        self.db_path = self.dir / "test.db"
        self.ext_path = self.dir / "ext.db"

    async def make_db(self):
        db = await aiosqlite.connect(self.db_path)
        self.addAsyncCleanup(db.close)
        await db.execute(
            "CREATE TABLE users ("
            "id INTEGER PRIMARY KEY, name TEXT, email TEXT)"
        )
        await db.execute(
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, user_id INTEGER, "
            "amount REAL, status TEXT)"
        )
        await db.execute("CREATE TABLE MixedCase (id INTEGER PRIMARY KEY, label TEXT)")
        await db.executemany(
            "INSERT INTO users (id, name, email) VALUES (?, ?, ?)",
            [
                (1, "Alice", "alice@example.com"),
                (2, "Bob", "bob@example.com"),
                (3, "Carol", "carol@example.com"),
            ],
        )
        await db.executemany(
            "INSERT INTO orders (id, user_id, amount, status) "
            "VALUES (?, ?, ?, ?)",
            [
                (1, 1, 10.0, "paid"),
                (2, 1, 25.5, "pending"),
                (3, 2, 7.0, "paid"),
            ],
        )
        await db.execute("INSERT INTO MixedCase VALUES (1, 'mixed')")
        await db.commit()
        return db

    async def test_tables_validation(self):
        async with aiosqlite.connect(":memory:") as db:
            # Empty tuple is valid.
            scope = db.read_scope(tables=())
            self.assertIsInstance(scope, aiosqlite.ReadScope)
            self.assertEqual(scope.tables, ())

            # A real tuple of non-empty strings is accepted and retained.
            tables = ("users", "orders")
            scope = db.read_scope(tables=tables)
            self.assertEqual(scope.tables, ("users", "orders"))

            bad_values = [
                ["users"],
                ["users", "orders"],
                None,
                "users",
                ("",),
                ("users", ""),
                (1,),
                (None,),
                ("users", 3),
                (object(),),
            ]
            for bad in bad_values:
                with self.subTest(bad=bad):
                    with self.assertRaises(ValueError):
                        db.read_scope(tables=bad)

            # The original tuple cannot mutate the scope's fixed list.
            self.assertEqual(db.read_scope(tables=tables).tables, tables)

    async def test_empty_tuple_only_tableless_queries(self):
        db = await self.make_db()
        async with db.read_scope(tables=()) as reader:
            self.assertIsInstance(reader, aiosqlite.ReadScope)

            cursor = await reader.execute("SELECT 1")
            self.assertEqual(await cursor.fetchone(), (1,))
            await cursor.close()

            cursor = await reader.execute("SELECT ?", parameters=(42,))
            self.assertEqual(await cursor.fetchone(), (42,))
            await cursor.close()

            cursor = await reader.execute("SELECT ? + ?", parameters=(1, 2))
            self.assertEqual(await cursor.fetchone(), (3,))
            await cursor.close()

            with self.assertRaises(PermissionError):
                cursor = await reader.execute("SELECT * FROM users")
                await cursor.fetchall()

        await db.close()

    async def test_select_placeholders_and_joins(self):
        db = await self.make_db()
        async with db.read_scope(tables=("users", "orders")) as reader:
            cursor = await reader.execute(
                "SELECT u.name, o.amount, o.status "
                "FROM users AS u "
                "JOIN orders AS o ON o.user_id = u.id "
                "WHERE o.status = ? AND o.amount > ? "
                "ORDER BY o.id",
                parameters=("paid", 5.0),
            )
            rows = await cursor.fetchall()
            self.assertEqual(
                rows,
                [("Alice", 10.0, "paid"), ("Bob", 7.0, "paid")],
            )
            self.assertIsInstance(cursor, aiosqlite.Cursor)
            self.assertIsInstance(cursor, aiosqlite.ReadCursor)
            await cursor.close()

            # Keyword parameters / named placeholders also work.
            cursor = await reader.execute(
                "SELECT name FROM users WHERE id = :uid",
                parameters={"uid": 2},
            )
            self.assertEqual(await cursor.fetchone(), ("Bob",))
            await cursor.close()

        await db.close()

    async def test_case_sensitive_matching_against_actual_names(self):
        db = await self.make_db()

        async with db.read_scope(tables=("MixedCase",)) as reader:
            cursor = await reader.execute("SELECT label FROM MixedCase")
            self.assertEqual(await cursor.fetchall(), [("mixed",)])
            await cursor.close()

            # Query spelled with different case still reports the stored name.
            cursor = await reader.execute("SELECT label FROM mixedcase")
            self.assertEqual(await cursor.fetchall(), [("mixed",)])
            await cursor.close()

        async with db.read_scope(tables=("mixedcase",)) as reader:
            with self.assertRaises(PermissionError):
                cursor = await reader.execute("SELECT * FROM MixedCase")
                await cursor.fetchall()

        await db.close()

    async def test_system_catalogs_denied(self):
        db = await self.make_db()
        async with db.read_scope(
            tables=("users", "sqlite_master", "sqlite_schema")
        ) as reader:
            for sql in (
                "SELECT * FROM sqlite_master",
                "SELECT name FROM sqlite_schema",
                "SELECT * FROM main.sqlite_master",
                "SELECT type, name FROM sqlite_master WHERE type = 'table'",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(PermissionError):
                        cursor = await reader.execute(sql)
                        await cursor.fetchall()
        await db.close()

    async def test_views_denied(self):
        db = await self.make_db()
        await db.execute("CREATE VIEW users_view AS SELECT id, name FROM users")
        await db.commit()

        # View name is not an ordinary table even if explicitly listed.
        async with db.read_scope(tables=("users", "users_view")) as reader:
            with self.assertRaises(PermissionError):
                cursor = await reader.execute("SELECT * FROM users_view")
                await cursor.fetchall()

        # A scope listing only the base table cannot reach the view either.
        async with db.read_scope(tables=("users",)) as reader:
            with self.assertRaises(PermissionError):
                cursor = await reader.execute("SELECT * FROM users_view")
                await cursor.fetchall()

        await db.close()

    async def test_virtual_tables_denied(self):
        db = await self.make_db()
        try:
            await db.execute(
                "CREATE VIRTUAL TABLE docs_fts USING fts5(body)"
            )
        except sqlite3.Error:
            await db.close()
            self.skipTest("sqlite was built without FTS5 support")
        await db.execute("INSERT INTO docs_fts (body) VALUES ('hello report')")
        await db.commit()

        async with db.read_scope(tables=("docs_fts",)) as reader:
            with self.assertRaises(PermissionError):
                cursor = await reader.execute("SELECT * FROM docs_fts")
                await cursor.fetchall()
            with self.assertRaises(PermissionError):
                cursor = await reader.execute(
                    "SELECT body FROM docs_fts WHERE docs_fts MATCH 'hello'"
                )
                await cursor.fetchall()

        await db.close()

    async def test_temp_tables_denied(self):
        db = await self.make_db()
        await db.execute("CREATE TEMP TABLE temp_users (id INTEGER, name TEXT)")
        await db.execute("INSERT INTO temp_users VALUES (9, 'temp')")

        async with db.read_scope(tables=("temp_users",)) as reader:
            with self.assertRaises(PermissionError):
                cursor = await reader.execute("SELECT * FROM temp_users")
                await cursor.fetchall()

        await db.close()

    async def test_attached_databases_denied(self):
        ext = sqlite3.connect(self.ext_path)
        try:
            ext.execute("CREATE TABLE ext_users (id INTEGER PRIMARY KEY, name TEXT)")
            ext.execute("INSERT INTO ext_users VALUES (1, 'external')")
            ext.commit()
        finally:
            ext.close()

        db = await self.make_db()
        await db.execute(f"ATTACH DATABASE '{self.ext_path}' AS ext")
        await db.commit()

        async with db.read_scope(tables=("ext_users",)) as reader:
            with self.assertRaises(PermissionError):
                cursor = await reader.execute("SELECT * FROM ext.ext_users")
                await cursor.fetchall()

        # Main tables remain readable in a matching scope configuration.
        async with db.read_scope(tables=("users",)) as reader:
            cursor = await reader.execute("SELECT id FROM users ORDER BY id")
            self.assertEqual(await cursor.fetchall(), [(1,), (2,), (3,)])
            await cursor.close()

        await db.close()

    async def test_function_calls_denied(self):
        db = await self.make_db()
        await db.create_function("report_func", 0, lambda: "ok")

        async with db.read_scope(tables=("users",)) as reader:
            for sql in (
                "SELECT sqlite_version()",
                "SELECT COUNT(*) FROM users",
                "SELECT ABS(id) FROM users",
                "SELECT report_func()",
                "SELECT name FROM users WHERE name LIKE 'A%'",
            ):
                with self.subTest(sql=sql):
                    with self.assertRaises(PermissionError):
                        cursor = await reader.execute(sql)
                        await cursor.fetchall()

        await db.close()

    async def test_non_select_operations_denied_and_no_writes(self):
        db = await self.make_db()
        before = await (await db.execute("SELECT COUNT(*) FROM users")).fetchone()
        self.assertEqual(before, (3,))

        attacks = [
            ("INSERT INTO users (id, name) VALUES (99, 'intruder')", "users"),
            ("UPDATE users SET name = 'hacked' WHERE id = 1", "users"),
            ("DELETE FROM users", "users"),
            ("DROP TABLE users", "users"),
            ("ALTER TABLE users ADD COLUMN extra TEXT", "users"),
            ("CREATE TABLE new_table (id INTEGER)", "new_table"),
            ("DROP TABLE orders", "orders"),
            ("PRAGMA table_info(users)", "users"),
        ]
        async with db.read_scope(tables=("users", "orders")) as reader:
            for sql, _table in attacks:
                with self.subTest(sql=sql):
                    with self.assertRaises(PermissionError):
                        cursor = await reader.execute(sql)
                        await cursor.fetchall()

        # Nothing was written: rows intact and tables still exist.
        rows = await (
            await db.execute("SELECT id, name FROM users ORDER BY id")
        ).fetchall()
        self.assertEqual(
            rows,
            [(1, "Alice"), (2, "Bob"), (3, "Carol")],
        )
        orders = await (await db.execute("SELECT COUNT(*) FROM orders")).fetchone()
        self.assertEqual(orders, (3,))
        # ALTER/CREATE did not take effect.
        columns = [
            row[1]
            for row in await (
                await db.execute("PRAGMA table_info(users)")
            ).fetchall()
        ]
        self.assertEqual(columns, ["id", "name", "email"])

        await db.close()

    async def test_multiple_statements_and_explain_rejected(self):
        db = await self.make_db()
        async with db.read_scope(tables=("users",)) as reader:
            with self.assertRaises(PermissionError):
                cursor = await reader.execute(
                    "SELECT * FROM users; DROP TABLE users"
                )
                await cursor.fetchall()

            with self.assertRaises(PermissionError):
                cursor = await reader.execute("EXPLAIN SELECT * FROM users")
                await cursor.fetchall()

            with self.assertRaises(PermissionError):
                cursor = await reader.execute(
                    "EXPLAIN QUERY PLAN SELECT * FROM users"
                )
                await cursor.fetchall()

            # Semicolons inside string/identifier literals are harmless.
            cursor = await reader.execute(
                "SELECT ';' AS sep, \"a;b\" FROM users WHERE id = 1"
            )
            rows = await cursor.fetchall()
            self.assertEqual(len(rows), 1)
            await cursor.close()

            # A single trailing semicolon is accepted as one statement.
            cursor = await reader.execute("SELECT id FROM users ORDER BY id;")
            self.assertEqual(await cursor.fetchall(), [(1,), (2,), (3,)])
            await cursor.close()

        # The injected DROP never ran.
        self.assertEqual(
            await (await db.execute("SELECT COUNT(*) FROM users")).fetchone(),
            (3,),
        )
        await db.close()

    async def test_other_sql_errors_remain_sqlite_errors(self):
        db = await self.make_db()
        async with db.read_scope(tables=("users",)) as reader:
            with self.assertRaises(sqlite3.OperationalError):
                cursor = await reader.execute("SELECT * FROM missing_table")
                await cursor.fetchall()

            with self.assertRaises(sqlite3.Error):
                cursor = await reader.execute("SELECT FROM users")
                await cursor.fetchall()

            with self.assertRaises(sqlite3.Error):
                cursor = await reader.execute(
                    "SELECT * FROM users WHERE id = ?",
                    parameters=(object(),),
                )
                await cursor.fetchall()

        await db.close()

    async def test_authorizer_denial_still_raises_sqlite_error(self):
        db = await self.make_db()

        def deny_email(action, arg1, arg2, db_name, trigger_name):
            if action == sqlite3.SQLITE_READ and arg1 == "users" and arg2 == "email":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        await db.set_authorizer(deny_email)
        try:
            async with db.read_scope(tables=("users",)) as reader:
                with self.assertRaises(sqlite3.DatabaseError):
                    cursor = await reader.execute(
                        "SELECT id, email FROM users ORDER BY id"
                    )
                    await cursor.fetchall()

                # Columns the authorizer allows still work through the scope.
                cursor = await reader.execute("SELECT id, name FROM users ORDER BY id")
                self.assertEqual(
                    await cursor.fetchall(),
                    [(1, "Alice"), (2, "Bob"), (3, "Carol")],
                )
                await cursor.close()

                # Scope policy still takes precedence for out-of-list objects.
                with self.assertRaises(PermissionError):
                    cursor = await reader.execute("SELECT * FROM sqlite_master")
                    await cursor.fetchall()
        finally:
            await db.set_authorizer(None)

        await db.close()

    async def test_authorizer_ignore_mask_applies(self):
        db = await self.make_db()

        def mask_email(action, arg1, arg2, db_name, trigger_name):
            if action == sqlite3.SQLITE_READ and arg1 == "users" and arg2 == "email":
                return sqlite3.SQLITE_IGNORE
            return sqlite3.SQLITE_OK

        await db.set_authorizer(mask_email)
        try:
            async with db.read_scope(tables=("users",)) as reader:
                cursor = await reader.execute(
                    "SELECT id, email FROM users ORDER BY id"
                )
                rows = await cursor.fetchall()
                self.assertEqual([row[1] for row in rows], [None, None, None])
                await cursor.close()
        finally:
            await db.set_authorizer(None)

        await db.close()

    async def test_authorizer_exception_propagates_as_sqlite_error(self):
        db = await self.make_db()

        def raise_in_authorizer(action, arg1, arg2, db_name, trigger_name):
            raise ValueError("authorizer blew up")

        await db.set_authorizer(raise_in_authorizer)
        try:
            async with db.read_scope(tables=("users",)) as reader:
                with self.assertRaises(sqlite3.DatabaseError):
                    cursor = await reader.execute("SELECT id FROM users")
                    await cursor.fetchall()
        finally:
            await db.set_authorizer(None)

        await db.close()

    async def test_authorizer_restored_after_scope_exit(self):
        db = await self.make_db()

        def deny_drops(action, arg1, arg2, db_name, trigger_name):
            if action == sqlite3.SQLITE_DROP_TABLE:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        await db.set_authorizer(deny_drops)
        try:
            async with db.read_scope(tables=("users",)) as reader:
                cursor = await reader.execute("SELECT id FROM users")
                self.assertEqual(len(await cursor.fetchall()), 3)
                await cursor.close()

            # The caller's authorizer is fully in force on the ordinary conn.
            with self.assertRaises(sqlite3.DatabaseError):
                await db.execute("DROP TABLE users")

            # And a new scope query still composes with it.
            async with db.read_scope(tables=("orders",)) as reader:
                cursor = await reader.execute("SELECT id FROM orders")
                self.assertEqual(len(await cursor.fetchall()), 3)
                await cursor.close()
        finally:
            await db.set_authorizer(None)

        await db.close()

    async def test_scope_usable_after_denial_and_authorizer_restored(self):
        db = await self.make_db()

        def deny_email(action, arg1, arg2, db_name, trigger_name):
            if action == sqlite3.SQLITE_READ and arg1 == "users" and arg2 == "email":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        await db.set_authorizer(deny_email)
        try:
            async with db.read_scope(tables=("users",)) as reader:
                # A scope boundary denial raises PermissionError...
                with self.assertRaises(PermissionError):
                    cursor = await reader.execute("SELECT * FROM sqlite_master")
                    await cursor.fetchall()

                # ...the caller's authorizer denial still raises sqlite3...
                with self.assertRaises(sqlite3.DatabaseError):
                    cursor = await reader.execute(
                        "SELECT id, email FROM users ORDER BY id"
                    )
                    await cursor.fetchall()

                # ...and the same scope keeps serving permitted queries.
                cursor = await reader.execute(
                    "SELECT id, name FROM users ORDER BY id"
                )
                self.assertEqual(
                    await cursor.fetchall(),
                    [(1, "Alice"), (2, "Bob"), (3, "Carol")],
                )
                await cursor.close()

            # The composite gate was removed on scope exit; the caller's
            # authorizer remains active on the ordinary connection.
            with self.assertRaises(sqlite3.DatabaseError):
                await db.execute("SELECT email FROM users")
        finally:
            await db.set_authorizer(None)

        await db.close()

    async def test_snapshot_views_uncommitted_write_and_survives_rollback(self):
        db = await self.make_db()

        # Application writes through the ordinary connection, uncommitted.
        await db.execute(
            "INSERT INTO users (id, name, email) VALUES (4, 'Dave', 'd@x')"
        )

        async with db.read_scope(tables=("users",)) as reader:
            cursor = await reader.execute("SELECT id, name FROM users ORDER BY id")
            self.assertEqual(await cursor.fetchone(), (1, "Alice"))
            self.assertEqual(await cursor.fetchmany(2), [(2, "Bob"), (3, "Carol")])

            # Ordinary connection keeps writing and then rolls the whole
            # transaction back while the scope cursor is only half read.
            await db.execute(
                "INSERT INTO users (id, name, email) VALUES (5, 'Eve', 'e@x')"
            )
            await db.rollback()

            # The handed-out cursor still delivers the execution-time batch,
            # including the uncommitted row that has since been rolled back.
            self.assertEqual(await cursor.fetchall(), [(4, "Dave")])
            await cursor.close()

        # The ordinary connection now sees only the committed baseline.
        self.assertEqual(
            await (await db.execute("SELECT id FROM users ORDER BY id")).fetchall(),
            [(1,), (2,), (3,)],
        )
        await db.close()

    async def test_cursor_stable_after_later_commit_and_authorizer_change(self):
        db = await self.make_db()

        async with db.read_scope(tables=("users",)) as reader:
            cursor = await reader.execute("SELECT id FROM users ORDER BY id")
            self.assertEqual(await cursor.fetchone(), (1,))

            # Later committed write must not appear in the old cursor.
            await db.execute(
                "INSERT INTO users (id, name, email) VALUES (4, 'Dave', 'd@x')"
            )
            await db.commit()

            # Replacing the authorizer must not disturb the handed-out cursor.
            await db.set_authorizer(
                lambda *args: sqlite3.SQLITE_OK
            )

            self.assertEqual(await cursor.fetchall(), [(2,), (3,)])
            await cursor.close()

            # The new authorizer is active for subsequent scope queries.
            await db.set_authorizer(
                lambda action, *args: (
                    sqlite3.SQLITE_DENY
                    if action == sqlite3.SQLITE_READ
                    else sqlite3.SQLITE_OK
                )
            )
            with self.assertRaises(sqlite3.DatabaseError):
                cursor2 = await reader.execute("SELECT id FROM users")
                await cursor2.fetchall()
            await db.set_authorizer(None)

        await db.close()

    async def test_cursor_fetch_modes_async_for_and_context_manager(self):
        db = await aiosqlite.connect(":memory:")
        self.addAsyncCleanup(db.close)
        await db.execute("CREATE TABLE nums (n INTEGER)")
        await db.executemany("INSERT INTO nums VALUES (?)", [(i,) for i in range(10)])
        await db.commit()

        async with db.read_scope(tables=("nums",)) as reader:
            cursor = await reader.execute("SELECT n FROM nums ORDER BY n")
            self.assertEqual(await cursor.fetchone(), (0,))
            self.assertEqual(await cursor.fetchmany(3), [(1,), (2,), (3,)])
            self.assertEqual(await cursor.fetchmany(size=2), [(4,), (5,)])
            self.assertEqual(
                await cursor.fetchall(),
                [(6,), (7,), (8,), (9,)],
            )
            self.assertEqual(await cursor.fetchone(), None)
            await cursor.close()
            await cursor.close()  # idempotent

            # async for collects the whole snapshot in chunked fashion.
            cursor = await reader.execute("SELECT n FROM nums ORDER BY n")
            values = [row[0] async for row in cursor]
            self.assertEqual(values, list(range(10)))
            await cursor.close()

            # Repo-style async context manager around reader.execute.
            async with reader.execute(
                "SELECT n FROM nums WHERE n >= 7 ORDER BY n"
            ) as cursor:
                self.assertEqual(await cursor.fetchall(), [(7,), (8,), (9,)])
            with self.assertRaises(RuntimeError):
                await cursor.fetchone()

        await db.close()

    async def test_scope_cursor_rerun_methods_blocked(self):
        db = await self.make_db()
        async with db.read_scope(tables=("users",)) as reader:
            cursor = await reader.execute("SELECT * FROM users")
            with self.assertRaises(PermissionError):
                await cursor.execute("SELECT 2")
            with self.assertRaises(PermissionError):
                await cursor.executemany(
                    "INSERT INTO users (id, name) VALUES (?, ?)",
                    [(9, "x")],
                )
            with self.assertRaises(PermissionError):
                await cursor.executescript("SELECT 1;")
            # The original snapshot is still readable.
            self.assertEqual(len(await cursor.fetchall()), 3)
            await cursor.close()
        await db.close()

    async def test_exit_invalidates_reader_and_prefetched_rows(self):
        db = await self.make_db()
        scope = db.read_scope(tables=("users",))
        async with scope as reader:
            cursor = await reader.execute("SELECT id, name FROM users ORDER BY id")
            self.assertEqual(await cursor.fetchone(), (1, "Alice"))

        # Reader cannot start new queries.
        with self.assertRaises(RuntimeError):
            await reader.execute("SELECT 1")

        # Old cursor cannot deliver buffered or unread rows.
        with self.assertRaises(RuntimeError):
            await cursor.fetchone()
        with self.assertRaises(RuntimeError):
            await cursor.fetchmany(2)
        with self.assertRaises(RuntimeError):
            await cursor.fetchall()

        with self.assertRaises(RuntimeError):
            async for _row in cursor:
                pass

        # Closing an already invalidated cursor is harmless.
        await cursor.close()

        # Explicit close after the context exited is idempotent.
        await reader.close()
        await scope.close()
        await db.close()

    async def test_interleaved_scopes_and_ordinary_connection(self):
        db = await self.make_db()
        await db.execute("CREATE TABLE gadgets (id INTEGER PRIMARY KEY, name TEXT)")
        await db.executemany(
            "INSERT INTO gadgets VALUES (?, ?)", [(1, "g1"), (2, "g2"), (3, "g3")]
        )
        await db.commit()

        scope_users = db.read_scope(tables=("users",))
        scope_gadgets = db.read_scope(tables=("gadgets",))
        async with scope_users as users_reader, scope_gadgets as gadgets_reader:
            users_cur = await users_reader.execute("SELECT id FROM users ORDER BY id")
            gadgets_cur = await gadgets_reader.execute(
                "SELECT name FROM gadgets ORDER BY id"
            )

            self.assertEqual(await users_cur.fetchone(), (1,))
            self.assertEqual(await gadgets_cur.fetchone(), ("g1",))
            self.assertEqual(await users_cur.fetchmany(1), [(2,)])

            # Ordinary connection writes and commits between scope reads.
            await db.execute(
                "INSERT INTO gadgets (id, name) VALUES (4, 'g4')"
            )
            await db.commit()

            self.assertEqual(await gadgets_cur.fetchall(), [("g2",), ("g3",)])
            self.assertEqual(await users_cur.fetchall(), [(3,)])

            # A second query through the same reader uses the same fixed list.
            second = await users_reader.execute("SELECT name FROM users WHERE id=2")
            self.assertEqual(await second.fetchone(), ("Bob",))
            await second.close()

            await users_cur.close()
            await gadgets_cur.close()

        # Cross-scope list isolation after interleaving: a fresh scope with
        # the gadgets list cannot read users.
        async with db.read_scope(tables=("gadgets",)) as reader:
            with self.assertRaises(PermissionError):
                cur = await reader.execute("SELECT * FROM users")
                await cur.fetchall()

        await db.close()

    async def test_cancelled_waiting_query_keeps_restrictions_intact(self):
        db = await self.make_db()
        released = Event()
        self.addCleanup(released.set)

        loop = asyncio.get_running_loop()
        blocker_future = loop.create_future()
        db._tx.put_nowait((blocker_future, lambda: released.wait(5)))

        async with db.read_scope(tables=("users",)) as reader:
            task = asyncio.ensure_future(reader.execute("SELECT * FROM users"))
            await asyncio.sleep(0.1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

            released.set()
            await asyncio.sleep(0.2)

            rows = await (
                await reader.execute("SELECT id FROM users ORDER BY id")
            ).fetchall()
            self.assertEqual(rows, [(1,), (2,), (3,)])

            with self.assertRaises(PermissionError):
                cur = await reader.execute("SELECT * FROM orders")
                await cur.fetchall()

        # The per-query authorizer swap always restored the caller authorizer.
        def deny_drops(action, arg1, arg2, db_name, trigger_name):
            if action == sqlite3.SQLITE_DROP_TABLE:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        await db.set_authorizer(deny_drops)
        with self.assertRaises(sqlite3.DatabaseError):
            await db.execute("DROP TABLE users")
        await db.set_authorizer(None)

        await db.close()

    async def test_same_sql_reevaluated_against_each_scope_list(self):
        db = await self.make_db()
        sql = "SELECT id FROM users"

        # Ordinary connection has no scope restrictions.
        self.assertEqual(
            await (await db.execute(sql)).fetchall(), [(1,), (2,), (3,)]
        )

        async with db.read_scope(tables=("users",)) as reader:
            self.assertEqual(
                await (await reader.execute(sql)).fetchall(), [(1,), (2,), (3,)]
            )

        async with db.read_scope(tables=("orders",)) as reader:
            with self.assertRaises(PermissionError):
                await (await reader.execute(sql)).fetchall()

        async with db.read_scope(tables=("users",)) as reader:
            # Earlier runs never cached an authorization decision.
            self.assertEqual(
                await (await reader.execute(sql)).fetchall(), [(1,), (2,), (3,)]
            )

        await db.close()

    async def test_scope_cursor_honors_row_factory(self):
        db = await self.make_db()
        db.row_factory = aiosqlite.Row
        async with db.read_scope(tables=("users",)) as reader:
            cursor = await reader.execute(
                "SELECT id, name FROM users WHERE id = 1"
            )
            row = await cursor.fetchone()
            self.assertIsInstance(row, aiosqlite.Row)
            self.assertEqual(row["name"], "Alice")
            self.assertEqual(row[0], 1)
            await cursor.close()
        await db.close()

    async def test_ordinary_connection_behavior_unchanged(self):
        db = await self.make_db()
        async with db.read_scope(tables=("users",)) as reader:
            # Ordinary reads/writes/commit/rollback all keep working.
            await db.execute(
                "INSERT INTO users (id, name, email) VALUES (4, 'Dave', 'd@x')"
            )
            self.assertTrue(db.in_transaction)
            await db.rollback()
            self.assertFalse(db.in_transaction)

            await db.execute(
                "INSERT INTO users (id, name, email) VALUES (4, 'Dave', 'd@x')"
            )
            await db.commit()
            self.assertEqual(db.total_changes >= 1, True)

            cursor = await reader.execute("SELECT id FROM users ORDER BY id")
            self.assertEqual(await cursor.fetchall(), [(1,), (2,), (3,), (4,)])
            await cursor.close()

        async with db.execute("SELECT COUNT(*) FROM users") as cursor:
            self.assertEqual(await cursor.fetchone(), (4,))

        await db.close()
