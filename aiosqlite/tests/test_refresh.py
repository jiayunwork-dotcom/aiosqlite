# Copyright Amethyst Reese
# Licensed under the MIT license

"""
Tests for atomic snapshot refresh of ``refreshable`` in-memory targets.

The audit use case: a long-lived in-memory target serves queryers while a
sanitized database (the source) is copied into a private staging database.
The target keeps serving its old snapshot during the copy; the refresh is
published as one atomic whole-database switch, after which every cursor created
before the switch fails on fetch with ``RuntimeError`` while still being
closeable.
"""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest import IsolatedAsyncioTestCase

import aiosqlite


SCHEMA = "CREATE TABLE records (id INTEGER PRIMARY KEY, label TEXT, secret TEXT)"

OLD_ROWS = [
    (1, "alice", "SSN-111-22-3333"),
    (2, "bob", "SSN-444-55-6666"),
    (3, "carol", "SSN-777-88-9999"),
]

SANITIZED_ROWS = [
    (1, "alice", "redacted"),
    (2, "bob", "redacted"),
    (3, "carol", "redacted"),
    (4, "dave", "redacted"),
]


def blocking_progress(
    started: Event,
    release: Event,
    records: list[tuple[int, int, int]] | None = None,
):
    """Return a progress callback that blocks inside the worker thread."""

    def progress(status: int, remaining: int, total: int) -> None:
        if records is not None:
            records.append((status, remaining, total))
        started.set()
        # Bound the wait so a broken synchronization cannot hang the suite.
        release.wait(10.0)

    return progress


class RefreshSnapshotTest(IsolatedAsyncioTestCase):
    def gate(self) -> tuple[Event, Event]:
        started = Event()
        release = Event()
        # Guarantee the blocking callback is released even if a test fails
        # before releasing it explicitly, matching the repository's event
        # cleanup style.
        self.addCleanup(release.set)
        return started, release

    async def make_source(
        self,
        rows: list[tuple] | None = None,
        *,
        path: Path | None = None,
        many: int = 0,
    ) -> aiosqlite.Connection:
        if path is not None:
            source = await aiosqlite.connect(path)
        else:
            source = await aiosqlite.connect(":memory:")
        self.addAsyncCleanup(source.close)
        await source.execute(SCHEMA)
        data = list(rows if rows is not None else SANITIZED_ROWS)
        if many:
            data.extend(
                (1000 + i, f"row-{i}", "x" * 200) for i in range(many)
            )
        await source.executemany(
            "INSERT INTO records (id, label, secret) VALUES (?, ?, ?)", data
        )
        await source.commit()
        return source

    async def make_target(
        self, rows: list[tuple] | None = None, *, refreshable: bool = True
    ) -> aiosqlite.Connection:
        target = await aiosqlite.connect(":memory:", refreshable=refreshable)
        self.addAsyncCleanup(target.close)
        await target.execute(SCHEMA)
        await target.executemany(
            "INSERT INTO records (id, label, secret) VALUES (?, ?, ?)",
            rows if rows is not None else OLD_ROWS,
        )
        await target.commit()
        return target

    async def target_rows(self, target: aiosqlite.Connection) -> list[tuple]:
        cursor = await target.execute(
            "SELECT id, label, secret FROM records ORDER BY id"
        )
        return list(await cursor.fetchall())

    # ------------------------------------------------------------------ API

    async def test_connect_refreshable_flag(self):
        plain = await aiosqlite.connect(":memory:")
        self.addAsyncCleanup(plain.close)
        refreshed = await aiosqlite.connect(":memory:", refreshable=True)
        self.addAsyncCleanup(refreshed.close)

        self.assertFalse(plain.refreshable)
        self.assertTrue(refreshed.refreshable)
        self.assertIs(
            plain._snapshot_epoch, 0
        )  # noqa: SLF001 - internal generation
        self.assertEqual(refreshed._snapshot_epoch, 0)  # noqa: SLF001

    async def test_refresh_happy_path_with_pages_and_progress(self):
        source = await self.make_source(many=400)
        target = await self.make_target()

        records: list[tuple[int, int, int]] = []
        calls = []

        def callback(status, remaining, total):
            records.append((status, remaining, total))
            calls.append((status, remaining, total))

        result = await source.backup(
            target, replace_snapshot=True, pages=1, progress=callback
        )

        # Publish is a whole-database switch; the coroutine returns None.
        self.assertIsNone(result)
        self.assertEqual(calls, records)
        self.assertTrue(records)
        for status, remaining, total in records:
            self.assertIsInstance(status, int)
            self.assertIsInstance(remaining, int)
            self.assertIsInstance(total, int)
        self.assertEqual(records[-1][0], sqlite3.SQLITE_DONE)
        self.assertEqual(records[-1][1], 0)

        # New queries read the sanitized source database.
        self.assertEqual(await self.target_rows(target), list(SANITIZED_ROWS) + [
            (1000 + i, f"row-{i}", "x" * 200) for i in range(400)
        ])

    async def test_refresh_with_default_pages_and_progress(self):
        source = await self.make_source()
        target = await self.make_target()

        # pages and progress may be omitted entirely.
        await source.backup(target, replace_snapshot=True)

        self.assertEqual(await self.target_rows(target), list(SANITIZED_ROWS))

    async def test_refresh_usage_with_file_backed_audit_source(self):
        # The audit database is prepared as a real file (e.g. the sanitized
        # export); the serving target stays the refreshable memory copy.
        with TemporaryDirectory() as tmp:
            source_path = Path(tmp) / "sanitized.db"
            source = await self.make_source(path=source_path)
            target = await self.make_target()

            seen: list[tuple[int, int, int]] = []
            await source.backup(
                target,
                replace_snapshot=True,
                pages=1,
                progress=lambda status, remaining, total: seen.append(
                    (status, remaining, total)
                ),
            )

            self.assertTrue(seen)
            self.assertEqual(
                await target.execute_fetchall(
                    "SELECT secret FROM records WHERE id = 1"
                ),
                [("redacted",)],
            )

    async def test_refresh_requires_main_name(self):
        source = await self.make_source()
        target = await self.make_target()

        # Explicit main is accepted.
        await source.backup(target, replace_snapshot=True, name="main")

        for bad_name in ("temp", "MAIN", "other"):
            with self.subTest(name=bad_name):
                fresh_target = await self.make_target()
                with self.assertRaises(ValueError):
                    await source.backup(
                        fresh_target, replace_snapshot=True, name=bad_name
                    )

    async def test_refresh_requires_refreshable_aiosqlite_target(self):
        source = await self.make_source()

        plain_target = await aiosqlite.connect(":memory:")
        self.addAsyncCleanup(plain_target.close)
        with self.assertRaises(ValueError):
            await source.backup(plain_target, replace_snapshot=True)

        raw_target = sqlite3.connect(":memory:")
        try:
            with self.assertRaises(ValueError):
                await source.backup(raw_target, replace_snapshot=True)
        finally:
            raw_target.close()

        same = source
        with self.assertRaises(ValueError):
            await source.backup(same, replace_snapshot=True)

        closed_target = await aiosqlite.connect(":memory:", refreshable=True)
        await closed_target.close()
        with self.assertRaises(ValueError):
            await source.backup(closed_target, replace_snapshot=True)

    async def test_default_backup_and_plain_targets_unchanged(self):
        source = await aiosqlite.connect(":memory:")
        self.addAsyncCleanup(source.close)
        await source.execute("CREATE TABLE foo (i INTEGER, k TEXT)")
        await source.executemany(
            "INSERT INTO foo VALUES (?, ?)", [(1, "hello"), (2, "world")]
        )
        await source.commit()

        # Default aiosqlite -> aiosqlite backup, as in the repository smoke test.
        db2 = await aiosqlite.connect(":memory:")
        self.addAsyncCleanup(db2.close)
        await source.backup(db2)
        self.assertEqual(
            await (await db2.execute("SELECT * FROM foo ORDER BY i")).fetchall(),
            [(1, "hello"), (2, "world")],
        )

        # Explicit replace_snapshot=False keeps the legacy direct copy.
        db3 = await aiosqlite.connect(":memory:")
        self.addAsyncCleanup(db3.close)
        await source.backup(db3, replace_snapshot=False, pages=1)
        self.assertEqual(
            await (await db3.execute("SELECT k FROM foo ORDER BY i")).fetchall(),
            [("hello",), ("world",)],
        )

        # Standard sqlite3 target still works in default mode.
        with sqlite3.connect(":memory:") as raw:
            await source.backup(raw)
            self.assertEqual(
                raw.execute("SELECT * FROM foo ORDER BY i").fetchall(),
                [(1, "hello"), (2, "world")],
            )

    # ------------------------------------------------------------- concurrency

    async def test_target_still_serves_old_data_while_copy_blocked(self):
        source = await self.make_source(many=300)
        target = await self.make_target()

        # A cursor created before the refresh; fetch its first row before the
        # copy starts so the next fetch happens while progress is blocked.
        old_cursor = await target.execute(
            "SELECT secret FROM records ORDER BY id"
        )
        self.assertEqual(await old_cursor.fetchone(), ("SSN-111-22-3333",))

        started, release = self.gate()
        task = asyncio.ensure_future(
            source.backup(
                target,
                replace_snapshot=True,
                pages=1,
                progress=blocking_progress(started, release),
            )
        )
        try:
            await asyncio.to_thread(started.wait, 5.0)

            # A cursor created before the refresh, reading the whole old table.
            # Its first row was fetched before the copy started; the second
            # fetch happens while the progress callback is blocked.
            self.assertEqual(
                await old_cursor.fetchone(), ("SSN-444-55-6666",)
            )

            # The blocked progress callback occupies the source worker only;
            # the target's own worker and connection still serve the old
            # snapshot through a fresh query as well.
            self.assertEqual(
                await (
                    await target.execute(
                        "SELECT secret FROM records WHERE id = 2"
                    )
                ).fetchone(),
                ("SSN-444-55-6666",),
            )

            release.set()
            await asyncio.wait_for(task, timeout=10)
        finally:
            release.set()
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        # Published switch now exposes the sanitized database.
        self.assertEqual(
            await (
                await target.execute("SELECT secret FROM records WHERE id = 1")
            ).fetchone(),
            ("redacted",),
        )
        await old_cursor.close()

    async def test_source_uncommitted_transaction_rejected(self):
        source = await self.make_source()
        # Open a write transaction on the source without committing.
        await source.execute(
            "INSERT INTO records (id, label, secret) VALUES (99, 'tmp', 'x')"
        )
        self.assertTrue(source.in_transaction)

        target = await self.make_target()
        old_cursor = await target.execute("SELECT secret FROM records ORDER BY id")

        with self.assertRaises(RuntimeError):
            await source.backup(target, replace_snapshot=True)

        # Nothing was copied or published: target data and cursors are intact.
        self.assertEqual(
            await old_cursor.fetchall(),
            [("SSN-111-22-3333",), ("SSN-444-55-6666",), ("SSN-777-88-9999",)],
        )
        self.assertEqual(await self.target_rows(target), list(OLD_ROWS))

        # Once the source transaction is settled, refresh succeeds.
        await source.rollback()
        await source.backup(target, replace_snapshot=True)
        self.assertEqual(await self.target_rows(target), list(SANITIZED_ROWS))
        with self.assertRaises(RuntimeError):
            await old_cursor.fetchall()
        await old_cursor.close()

    async def test_target_uncommitted_transaction_at_publish_rejected(self):
        source = await self.make_source()
        target = await self.make_target()

        # An open target transaction at publish time must block the switch.
        await target.execute(
            "INSERT INTO records (id, label, secret) VALUES (99, 'target-tx', 'y')"
        )
        self.assertTrue(target.in_transaction)

        old_cursor = await target.execute(
            "SELECT secret FROM records ORDER BY id"
        )

        with self.assertRaises(RuntimeError):
            await source.backup(target, replace_snapshot=True, pages=1)

        # The failed publish changed nothing and did not invalidate cursors.
        self.assertEqual(
            await old_cursor.fetchall(),
            [
                ("SSN-111-22-3333",),
                ("SSN-444-55-6666",),
                ("SSN-777-88-9999",),
                ("y",),
            ],
        )
        self.assertTrue(target.in_transaction)

        # Roll the target back; the same refresh now publishes and invalidates
        # the pre-swap cursor.
        await target.rollback()
        await source.backup(target, replace_snapshot=True)
        self.assertEqual(await self.target_rows(target), list(SANITIZED_ROWS))
        with self.assertRaises(RuntimeError):
            await old_cursor.fetchone()
        await old_cursor.close()

    async def test_concurrent_refresh_on_same_target_rejected(self):
        source = await self.make_source(many=200)
        other_source = await self.make_source(
            rows=[(1, "other", "other-secret")]
        )
        target = await self.make_target()

        started, release = self.gate()
        task = asyncio.ensure_future(
            source.backup(
                target,
                replace_snapshot=True,
                pages=1,
                progress=blocking_progress(started, release),
            )
        )
        try:
            await asyncio.to_thread(started.wait, 5.0)

            # A second refresh from the same source is rejected immediately.
            with self.assertRaises(RuntimeError):
                await source.backup(target, replace_snapshot=True)

            # So is a refresh driven by a different source onto the same target.
            with self.assertRaises(RuntimeError):
                await other_source.backup(target, replace_snapshot=True)

            release.set()
            await asyncio.wait_for(task, timeout=10)
        finally:
            release.set()
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        # The first refresh published source's snapshot; the guard is cleared
        # afterwards and a later refresh is allowed again.
        self.assertEqual(
            await (
                await target.execute("SELECT label FROM records WHERE id = 1")
            ).fetchone(),
            ("alice",),
        )
        await other_source.backup(target, replace_snapshot=True)
        self.assertEqual(
            await (
                await target.execute("SELECT label FROM records WHERE id = 1")
            ).fetchone(),
            ("other",),
        )

    async def test_cancel_before_publish_propagates_cancelled_error(self):
        source = await self.make_source(many=300)
        target = await self.make_target()
        old_cursor = await target.execute("SELECT id FROM records ORDER BY id")
        self.assertEqual(await old_cursor.fetchone(), (1,))

        started, release = self.gate()
        task = asyncio.ensure_future(
            source.backup(
                target,
                replace_snapshot=True,
                pages=1,
                progress=blocking_progress(started, release),
            )
        )
        await asyncio.to_thread(started.wait, 5.0)

        # Cancel while the copy is blocked, before any publish.  The awaiter
        # receives CancelledError promptly even though the worker callback is
        # still blocked.
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5.0)
        self.assertTrue(task.cancelled())

        # Release the worker so the abandoned copy and its staging cleanup
        # can drain on the source thread.
        release.set()
        await asyncio.sleep(0.2)

        # No publish happened: target data and the pre-swap cursor are intact.
        self.assertEqual(await self.target_rows(target), list(OLD_ROWS))
        self.assertEqual(await old_cursor.fetchall(), [(2,), (3,)])
        await old_cursor.close()

        # The target is still refreshable by a subsequent attempt.
        await source.backup(target, replace_snapshot=True)
        refreshed_rows = await self.target_rows(target)
        # SANITIZED_ROWS (ids 1..4) plus the 300 padded pages of the source.
        self.assertEqual(len(refreshed_rows), len(SANITIZED_ROWS) + 300)
        self.assertEqual(refreshed_rows[: len(SANITIZED_ROWS)], list(SANITIZED_ROWS))

    async def test_target_closed_before_publish_raises_runtime_error(self):
        source = await self.make_source(many=300)
        target = await self.make_target()

        started, release = self.gate()
        task = asyncio.ensure_future(
            source.backup(
                target,
                replace_snapshot=True,
                pages=1,
                progress=blocking_progress(started, release),
            )
        )
        try:
            await asyncio.to_thread(started.wait, 5.0)

            # Closing the target completes before the copy is released; the
            # refresh can no longer publish and must report RuntimeError.
            await target.close()

            release.set()
            with self.assertRaises(RuntimeError):
                await asyncio.wait_for(task, timeout=10)
        finally:
            release.set()
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    async def test_progress_exception_propagates_unchanged(self):
        source = await self.make_source(many=100)
        target = await self.make_target()
        old_cursor = await target.execute("SELECT secret FROM records ORDER BY id")

        boom = RuntimeError("progress callback blew up")

        def progress(status, remaining, total):
            raise boom

        with self.assertRaises(RuntimeError) as ctx:
            await source.backup(
                target, replace_snapshot=True, pages=1, progress=progress
            )

        # The exact exception raised by the callback reaches the awaiter.
        self.assertIs(ctx.exception, boom)

        # No publish: target data and cursors remain usable.
        self.assertEqual(
            await old_cursor.fetchall(),
            [(row[2],) for row in OLD_ROWS],
        )
        self.assertEqual(await self.target_rows(target), list(OLD_ROWS))
        await old_cursor.close()

    # ------------------------------------------------------------- cursors

    async def test_pre_swap_cursor_fetch_methods_raise_runtime_error(self):
        source = await self.make_source()
        target = await self.make_target()

        cursor = await target.execute(
            "SELECT id, secret FROM records ORDER BY id"
        )
        self.assertEqual(await cursor.fetchone(), (1, "SSN-111-22-3333"))

        await source.backup(target, replace_snapshot=True)

        for method in (cursor.fetchone, cursor.fetchmany, cursor.fetchall):
            with self.subTest(method=method.__name__):
                with self.assertRaises(RuntimeError):
                    await method()

        # The stale cursor can still be closed, and closing is not an error.
        await cursor.close()
        await cursor.close()

    async def test_pre_swap_cursor_async_iteration_raises_after_prefetch(self):
        source = await self.make_source()
        target = await self.make_target(
            rows=[(i, f"old-{i}", f"secret-{i}") for i in range(5)]
        )

        cursor = await target.execute("SELECT label FROM records ORDER BY id")
        iterator = cursor.__aiter__()

        # First __anext__ pulls a whole chunk (iter_chunk_size=64) into the
        # async generator, so later rows are already prefetched.
        self.assertEqual(await iterator.__anext__(), ("old-0",))

        await source.backup(target, replace_snapshot=True)

        # The next buffered row must still be rejected by the generation gate.
        with self.assertRaises(RuntimeError):
            await iterator.__anext__()

        await cursor.close()

        # Same guarantee through a plain ``async for`` with the swap happening
        # from inside the loop body immediately after the first delivered row;
        # the following row was already inside the prefetched chunk.
        source2 = await self.make_source(
            rows=[(1, "new-0", "s"), (2, "new-1", "s")]
        )
        target2 = await self.make_target(
            rows=[(i, f"old-{i}", "s") for i in range(4)]
        )
        cursor2 = await target2.execute("SELECT label FROM records ORDER BY id")
        seen: list[str] = []
        with self.assertRaises(RuntimeError):
            async for row in cursor2:
                seen.append(row[0])
                if len(seen) == 1:
                    await source2.backup(target2, replace_snapshot=True)
        self.assertEqual(seen, ["old-0"])
        await cursor2.close()

    async def test_pre_swap_read_scope_cursor_invalidated_but_scope_lives(self):
        source = await self.make_source()
        target = await self.make_target()

        scope = target.read_scope(tables=("records",))
        reader = await scope.__aenter__()
        self.addAsyncCleanup(scope.close)

        scope_cursor = await reader.execute(
            "SELECT id, secret FROM records ORDER BY id"
        )
        self.assertEqual(
            await scope_cursor.fetchone(), (1, "SSN-111-22-3333")
        )

        await source.backup(target, replace_snapshot=True)

        # Every fetch mode on the pre-swap scope cursor fails with RuntimeError,
        # even though its snapshot rows were fully materialized.
        with self.assertRaises(RuntimeError):
            await scope_cursor.fetchone()
        with self.assertRaises(RuntimeError):
            await scope_cursor.fetchmany(2)
        with self.assertRaises(RuntimeError):
            await scope_cursor.fetchall()
        with self.assertRaises(RuntimeError):
            async for _row in scope_cursor:
                pass

        # Closing the stale scope cursor remains harmless.
        await scope_cursor.close()
        await scope_cursor.close()

        # The still-open scope can issue new queries against the new database.
        new_cursor = await reader.execute(
            "SELECT label, secret FROM records ORDER BY id"
        )
        self.assertEqual(
            await new_cursor.fetchall(),
            [("alice", "redacted"), ("bob", "redacted"),
             ("carol", "redacted"), ("dave", "redacted")],
        )
        await new_cursor.close()

    async def test_pre_swap_read_scope_async_iter_prefetch_invalidated(self):
        source = await self.make_source()
        target = await self.make_target(
            rows=[(i, f"old-{i}", "x") for i in range(5)]
        )

        async with target.read_scope(tables=("records",)) as reader:
            cursor = await reader.execute("SELECT label FROM records ORDER BY id")
            iterator = cursor.__aiter__()
            self.assertEqual(await iterator.__anext__(), ("old-0",))

            await source.backup(target, replace_snapshot=True)

            with self.assertRaises(RuntimeError):
                await iterator.__anext__()
            await cursor.close()

            # A fresh scope query reads the refreshed snapshot.
            fresh = await reader.execute("SELECT label FROM records ORDER BY id")
            self.assertEqual(
                await fresh.fetchall(),
                [("alice",), ("bob",), ("carol",), ("dave",)],
            )
            await fresh.close()

    async def test_successive_refreshes_invalidate_each_generation(self):
        source_v1 = await self.make_source(
            rows=[(1, "v1", "a"), (2, "v1", "b")]
        )
        source_v2 = await self.make_source(
            rows=[(1, "v2", "c"), (2, "v2", "d"), (3, "v2", "e")]
        )
        target = await self.make_target()

        first = await target.execute("SELECT label FROM records ORDER BY id")
        await source_v1.backup(target, replace_snapshot=True)
        with self.assertRaises(RuntimeError):
            await first.fetchall()
        await first.close()

        # Cursor created after the first publish belongs to generation 1.
        second = await target.execute("SELECT label FROM records ORDER BY id")
        self.assertEqual(await second.fetchall(), [("v1",), ("v1",)])

        await source_v2.backup(target, replace_snapshot=True)
        with self.assertRaises(RuntimeError):
            await second.fetchone()
        await second.close()

        self.assertEqual(
            await self.target_rows(target),
            [(1, "v2", "c"), (2, "v2", "d"), (3, "v2", "e")],
        )

    # ------------------------------------------------------------- settings

    async def test_row_factory_and_authorizer_survive_publish(self):
        source = await self.make_source()
        target = await self.make_target()

        target.row_factory = aiosqlite.Row

        def deny_drops(action_code, arg1, arg2, db_name, trigger_name):
            if action_code == sqlite3.SQLITE_DROP_TABLE:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        await target.set_authorizer(deny_drops)

        await source.backup(target, replace_snapshot=True)

        # Connection-level row factory still applies to new queries.
        row = await (
            await target.execute("SELECT id, label, secret FROM records WHERE id = 1")
        ).fetchone()
        self.assertIsInstance(row, aiosqlite.Row)
        self.assertEqual(row["label"], "alice")
        self.assertEqual(row["secret"], "redacted")
        self.assertEqual(row[0], 1)

        # The installed authorizer is still enforced on the new connection.
        with self.assertRaises(sqlite3.DatabaseError):
            await target.execute("DROP TABLE records")

        # And it composes with a read scope after the switch.
        async with target.read_scope(tables=("records",)) as reader:
            cursor = await reader.execute(
                "SELECT id, label FROM records ORDER BY id"
            )
            rows = await cursor.fetchall()
            self.assertEqual([r["label"] for r in rows], ["alice", "bob", "carol", "dave"])
            await cursor.close()

            # Scope policy still denies out-of-list tables.
            with self.assertRaises(PermissionError):
                bad = await reader.execute("SELECT * FROM sqlite_master")
                await bad.fetchall()

        await target.set_authorizer(None)

    async def test_caller_authorizer_mask_continues_through_scope_after_refresh(self):
        source = await self.make_source()
        target = await self.make_target()

        def mask_secret(action_code, arg1, arg2, db_name, trigger_name):
            if (
                action_code == sqlite3.SQLITE_READ
                and arg1 == "records"
                and arg2 == "secret"
            ):
                return sqlite3.SQLITE_IGNORE
            return sqlite3.SQLITE_OK

        await target.set_authorizer(mask_secret)
        try:
            await source.backup(target, replace_snapshot=True)

            async with target.read_scope(tables=("records",)) as reader:
                cursor = await reader.execute(
                    "SELECT id, label, secret FROM records ORDER BY id"
                )
                rows = await cursor.fetchall()
                self.assertEqual(
                    [tuple(r) for r in rows],
                    [(1, "alice", None), (2, "bob", None),
                     (3, "carol", None), (4, "dave", None)],
                )
                await cursor.close()
        finally:
            await target.set_authorizer(None)


if __name__ == "__main__":
    unittest.main(verbosity=2)
