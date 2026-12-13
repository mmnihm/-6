import asyncio
import os
import tempfile
import unittest
import faulthandler

faulthandler.dump_traceback_later(30, repeat=True)

import database
from database import Database, PostgresCompat


class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        # Count assertions here expect an immediate recount; the production
        # throttle is exercised in its own test below.
        self._saved_interval = database.CATEGORY_STATS_MIN_INTERVAL
        database.CATEGORY_STATS_MIN_INTERVAL = 0.0
        self.db = Database(os.path.join(self.temp_dir.name, "test.db"))
        await self.db.initialize()

    async def asyncTearDown(self):
        for task in list(self.db._category_stats_pending.values()):
            task.cancel()
        database.CATEGORY_STATS_MIN_INTERVAL = self._saved_interval
        self.temp_dir.cleanup()

    async def test_postgres_sql_adapter_translates_sqlite_syntax(self):
        sql = PostgresCompat.adapt_sql(
            "INSERT OR IGNORE INTO files(file_key) VALUES(?)"
        )
        self.assertEqual(
            sql,
            "INSERT INTO files(file_key) VALUES(%s) ON CONFLICT DO NOTHING",
        )
        search_sql = PostgresCompat.adapt_sql(
            "SELECT * FROM files WHERE file_name LIKE ? ORDER BY category COLLATE NOCASE"
        )
        self.assertIn("file_name ILIKE %s", search_sql)
        self.assertIn("ORDER BY lower(category)", search_sql)

    async def test_postgres_adapter_preserves_literal_percent_without_params(self):
        class FakeConnection:
            def __init__(self):
                self.calls = []

            async def execute(self, *args):
                self.calls.append(args)
                return "ok"

        connection = FakeConnection()
        adapter = PostgresCompat(connection)
        await adapter.execute(
            "SELECT * FROM files WHERE lower(file_name) LIKE '%.jpg'"
        )
        self.assertEqual(len(connection.calls), 1)
        self.assertEqual(len(connection.calls[0]), 1)
        self.assertIn("LIKE '%.jpg'", connection.calls[0][0])

        await adapter.execute("SELECT * FROM files WHERE file_key=?", ("abc",))
        self.assertEqual(connection.calls[1][1], ("abc",))

    async def test_only_one_first_admin_can_claim(self):
        self.assertTrue(await self.db.claim_first_admin(101))
        self.assertFalse(await self.db.claim_first_admin(202))
        self.assertEqual(await self.db.get_admin_id(), 101)

    async def test_manual_membership_and_revocation(self):
        await self.db.grant_member(303, None, 101)
        self.assertTrue(await self.db.has_manual_membership(303))
        await self.db.revoke_member(303)
        self.assertFalse(await self.db.has_manual_membership(303))

    async def test_file_insert_and_category_update(self):
        await self.db.add_file("abc123", 101, "sample.mp4", "video", 11, 22)
        row = await self.db.get_file("abc123")
        self.assertEqual(row["primary_message_id"], 11)
        self.assertEqual(row["backup_message_id"], 22)
        self.assertTrue(await self.db.set_file_category("abc123", "电影"))
        row = await self.db.get_file("abc123")
        self.assertEqual(row["category"], "电影")

    async def test_duplicate_source_fingerprint_is_ignored(self):
        first = await self.db.add_file(
            "firstkey", 101, "sample.mp4", "video", 11, 22,
            "电影", "telegram-file-unique-id"
        )
        second = await self.db.add_file(
            "secondkey", 101, "sample-copy.mp4", "video", 12, 23,
            "电影", "telegram-file-unique-id"
        )
        self.assertTrue(first)
        self.assertFalse(second)
        row = await self.db.get_file_by_fingerprint("telegram-file-unique-id")
        self.assertEqual(row["file_key"], "firstkey")

    async def test_history_scan_pairs_primary_and_backup_messages(self):
        created = "2026-10-30T10:00:00+00:00"
        matched, inserted = await self.db.save_scanned_message(
            100, 200, 100, 501, "same-file-unique-id",
            "movie.mp4", "video", "电影", created, 101, "scan-key-1"
        )
        self.assertFalse(matched)
        self.assertTrue(inserted)

        row = await self.db.get_file_by_fingerprint("same-file-unique-id")
        self.assertEqual(row["primary_message_id"], 501)
        self.assertEqual(row["backup_message_id"], 0)

        matched, inserted = await self.db.save_scanned_message(
            200, 100, 100, 801, "same-file-unique-id",
            "movie-copy.mp4", "video", "视频", created, 101, "scan-key-2"
        )
        self.assertTrue(matched)
        self.assertFalse(inserted)

        row = await self.db.get_file_by_fingerprint("same-file-unique-id")
        self.assertEqual(row["primary_message_id"], 501)
        self.assertEqual(row["backup_message_id"], 801)
        self.assertEqual(row["file_name"], "movie.mp4")
        self.assertEqual(row["category"], "电影")

        progress = await self.db.get_scan_progress(100)
        self.assertEqual(progress["last_message_id"], 501)
        await self.db.mark_scan_completed(100)
        self.assertEqual((await self.db.get_scan_progress(100))["completed"], 1)
        scanned_folder = next(
            row for row in await self.db.list_categories()
            if row["category"] == "电影"
        )
        self.assertEqual(scanned_folder["file_count"], 1)

    async def test_primary_only_scan_is_published_without_backup(self):
        created = "2026-10-30T10:00:00+00:00"
        matched, inserted = await self.db.save_scanned_message(
            100, 200, 100, 501, "primary-only-id",
            "primary.mp4", "video", "视频", created, 101, "scan-key-primary"
        )
        self.assertFalse(matched)
        self.assertTrue(inserted)
        row = await self.db.get_file_by_fingerprint("primary-only-id")
        self.assertEqual(row["primary_message_id"], 501)
        self.assertEqual(row["backup_message_id"], 0)
        rows, _, total = await self.db.public_catalog()
        self.assertEqual(total, 1)
        self.assertEqual(rows[0]["file_name"], "primary.mp4")

    async def test_primary_catalog_backfills_legacy_scan_records(self):
        created = "2026-10-30T10:00:00+00:00"
        async with self.db.connect() as connection:
            await connection.execute("""
                INSERT INTO scanner_messages(
                    channel_id, message_id, fingerprint, file_name,
                    media_type, category, created_at
                ) VALUES(100, 601, 'legacy-primary-id', 'legacy.mp4',
                         'video', '视频', ?)
            """, (created,))
            await connection.commit()
        self.assertEqual(await self.db.publish_primary_catalog(100, 101), 1)
        self.assertEqual(await self.db.publish_primary_catalog(100, 101), 0)
        row = await self.db.get_file_by_fingerprint("legacy-primary-id")
        self.assertEqual(row["primary_message_id"], 601)
        self.assertEqual(row["backup_message_id"], 0)
    async def test_folder_delivery_progress_is_persistent_and_monotonic(self):
        self.assertEqual(
            await self.db.get_category_delivery_progress(303, "folder-key"),
            0,
        )
        await self.db.set_category_delivery_progress(303, "folder-key", 20)
        self.assertEqual(
            await self.db.get_category_delivery_progress(303, "folder-key"),
            20,
        )
        # A stale callback must not move the saved cursor backwards.
        await self.db.set_category_delivery_progress(303, "folder-key", 10)
        self.assertEqual(
            await self.db.get_category_delivery_progress(303, "folder-key"),
            20,
        )
        # Progress is isolated per user and folder.
        self.assertEqual(
            await self.db.get_category_delivery_progress(404, "folder-key"),
            0,
        )
        self.assertEqual(
            await self.db.get_category_delivery_progress(303, "other-folder"),
            0,
        )

    async def test_empty_categories_are_visible_to_members(self):
        await self.db.save_category("空目录")
        await self.db.save_category("有资源的目录")
        categories = await self.db.list_categories()
        self.assertEqual(
            [row["category"] for row in categories],
            ["有资源的目录", "空目录"],
        )
        empty = next(row for row in categories if row["category"] == "空目录")
        self.assertEqual(empty["file_count"], 0)
        self.assertTrue(empty["share_key"])

        await self.db.add_file(
            "visible-folder-file", 101, "sample.mp4", "video", 11, 22,
            "有资源的目录"
        )
        categories = await self.db.list_categories()
        self.assertEqual(
            [row["category"] for row in categories],
            ["有资源的目录", "空目录"],
        )

    async def test_cleanup_empty_categories_removes_related_user_state(self):
        await self.db.save_category("待清理空目录")
        folder = next(
            row for row in await self.db.list_categories()
            if row["category"] == "待清理空目录"
        )
        share_key = folder["share_key"]
        async with self.db.connect() as connection:
            await connection.execute(
                "INSERT INTO category_favorites(user_id, share_key, created_at) "
                "VALUES(303, ?, ?)",
                (share_key, "2026-10-31T00:00:00+00:00"),
            )
            await connection.execute(
                "INSERT INTO category_delivery_progress(user_id, share_key, next_offset, updated_at) "
                "VALUES(303, ?, 20, ?)",
                (share_key, "2026-10-31T00:00:00+00:00"),
            )
            await connection.commit()

        self.assertEqual(await self.db.cleanup_empty_categories(), 1)
        self.assertEqual(await self.db.cleanup_empty_categories(), 0)
        async with self.db.connect() as connection:
            favorites = await (await connection.execute(
                "SELECT COUNT(*) AS count FROM category_favorites WHERE share_key=?",
                (share_key,),
            )).fetchone()
            progress = await (await connection.execute(
                "SELECT COUNT(*) AS count FROM category_delivery_progress WHERE share_key=?",
                (share_key,),
            )).fetchone()
        self.assertEqual(favorites["count"], 0)
        self.assertEqual(progress["count"], 0)
        self.assertNotIn(
            "待清理空目录",
            [row["category"] for row in await self.db.list_categories()],
        )

    async def test_folder_media_stats_include_document_backed_media(self):
        samples = [
            ("stat-photo", "photo.jpg", "document"),
            ("stat-video", "video.mp4", "document"),
            ("stat-animation", "loop.gif", "animation"),
            ("stat-audio", "track.mp3", "document"),
            ("stat-pdf", "guide.pdf", "document"),
            ("stat-native-video", "native-video", "video"),
            ("stat-native-photo", "native-photo", "photo"),
        ]
        for index, (key, name, media_type) in enumerate(samples, start=1):
            await self.db.add_file(
                key, 101, name, media_type, index, index + 100, "统计测试"
            )

        folder = next(
            row for row in await self.db.list_categories()
            if row["category"] == "统计测试"
        )
        self.assertEqual(folder["file_count"], 7)
        self.assertEqual(folder["image_count"], 2)
        self.assertEqual(folder["video_count"], 2)
        self.assertEqual(folder["animation_count"], 1)
        self.assertEqual(folder["audio_count"], 1)
        self.assertEqual(folder["document_count"], 1)

        stats = await self.db.catalog_stats()
        self.assertEqual(stats["images"], 2)
        self.assertEqual(stats["videos"], 2)
        self.assertEqual(stats["animations"], 1)
        self.assertEqual(stats["audios"], 1)

    async def test_bulk_folder_stats_refresh_after_import(self):
        await self.db.add_file(
            "batch-import-1", 101, "one.mp4", "video", 11, 22,
            "批量导入", source_fingerprint="batch-fingerprint-1",
            file_size=100, refresh_stats=False
        )
        await self.db.add_file(
            "batch-import-2", 101, "two.mp4", "video", 12, 23,
            "批量导入", source_fingerprint="batch-fingerprint-2",
            file_size=200, refresh_stats=False
        )
        before = next(
            row for row in await self.db.list_categories()
            if row["category"] == "批量导入"
        )
        self.assertEqual(before["file_count"], 0)

        await self.db.refresh_category_stats({"批量导入"})
        after = next(
            row for row in await self.db.list_categories()
            if row["category"] == "批量导入"
        )
        self.assertEqual(after["file_count"], 2)
        self.assertEqual(after["video_count"], 2)
        stats = await self.db.get_category_storage_stats("批量导入")
        self.assertEqual(stats["video_size"], 300)

    async def test_folder_size_stats_are_cached_and_refreshed_on_insert(self):
        await self.db.add_file(
            "cached-video", 101, "movie.mp4", "video", 11, 22,
            "缓存统计", file_size=1024
        )
        await self.db.add_file(
            "cached-photo", 101, "cover.jpg", "photo", 12, 23,
            "缓存统计", file_size=512
        )

        stats = await self.db.get_category_storage_stats("缓存统计")
        self.assertEqual(stats["video_size"], 1024)
        self.assertEqual(stats["image_size"], 512)
        self.assertEqual(stats["other_size"], 0)
        self.assertEqual(stats["sized_count"], 2)
        self.assertEqual(stats["file_count"], 2)

        folder = next(
            row for row in await self.db.list_categories()
            if row["category"] == "缓存统计"
        )
        shared = await self.db.get_category_by_share_key(folder["share_key"])
        self.assertEqual(shared["file_count"], 2)

        await self.db.add_file(
            "cached-document", 101, "guide.pdf", "document", 13, 24,
            "缓存统计", file_size=256
        )
        updated = await self.db.get_category_storage_stats("缓存统计")
        self.assertEqual(updated["other_size"], 256)
        self.assertEqual(updated["file_count"], 3)

    async def test_rename_category_keeps_files_and_empty_delete_is_safe(self):
        await self.db.save_category("待改名")
        await self.db.add_file(
            "rename-folder-file", 101, "sample.mp4", "video", 11, 22,
            "待改名"
        )
        self.assertTrue(await self.db.rename_category("待改名", "新目录"))
        record = await self.db.get_file("rename-folder-file")
        self.assertEqual(record["category"], "新目录")
        self.assertFalse(await self.db.delete_empty_category("新目录"))

        await self.db.save_category("待删除空目录")
        self.assertTrue(await self.db.delete_empty_category("待删除空目录"))
        self.assertFalse(await self.db.delete_empty_category("待删除空目录"))

    async def test_category_description_can_be_set_updated_and_cleared(self):
        await self.db.save_category("简介目录")
        self.assertTrue(await self.db.set_category_description("简介目录", "首批合集简介"))
        row = (await self.db.list_categories("简介目录"))[0]
        self.assertEqual(row["description"], "首批合集简介")
        self.assertTrue(await self.db.set_category_description("简介目录", "更新后的简介"))
        row = (await self.db.list_categories("简介目录"))[0]
        self.assertEqual(row["description"], "更新后的简介")
        self.assertTrue(await self.db.set_category_description("简介目录", ""))
        row = (await self.db.list_categories("简介目录"))[0]
        self.assertEqual(row["description"], "")
        self.assertFalse(await self.db.set_category_description("不存在的目录", "x"))

    async def test_bulk_file_lookup_and_history(self):
        await self.db.add_file("bulk001", 101, "one.mp4", "video", 11, 22, "电影")
        await self.db.add_file("bulk002", 101, "two.mp4", "video", 12, 23, "电影")
        rows = await self.db.get_files_by_keys(["bulk001", "bulk002", "bulk001", "missing"])
        self.assertEqual({row["file_key"] for row in rows}, {"bulk001", "bulk002"})
        await self.db.record_history_batch(303, ["bulk001", "bulk002", "bulk001"])
        history = await self.db.list_user_history(303, 10)
        self.assertEqual({row["file_key"] for row in history}, {"bulk001", "bulk002"})

    async def test_catalog_stats_and_member_history(self):
        await self.db.add_file('history001', 101, 'movie.mp4', 'video', 11, 22, '电影')
        stats = await self.db.catalog_stats()
        self.assertEqual(stats['messages'], 1)
        self.assertEqual(stats['videos'], 1)
        await self.db.record_history(303, 'history001')
        rows = await self.db.list_user_history(303)
        self.assertEqual(rows[0]['file_key'], 'history001')
        self.assertTrue(await self.db.toggle_favorite(303, 'history001'))
        self.assertTrue(await self.db.is_favorite(303, 'history001'))

    async def test_public_catalog_search_and_category_filter(self):
        await self.db.add_file("key001", 101, "movie-one.mp4", "video", 11, 22, "电影")
        await self.db.add_file("key002", 101, "lesson.pdf", "document", 12, 23, "教程")

        rows, categories, total = await self.db.public_catalog(query="movie")
        self.assertEqual(total, 1)
        self.assertEqual(rows[0]["file_name"], "movie-one.mp4")
        self.assertEqual(set(rows[0].keys()), {
            "file_key", "file_name", "media_type", "category", "created_at",
            "album_group_id", "album_position", "album_size",
        })
        self.assertEqual(int(rows[0]["album_size"]), 1)
        self.assertEqual(set(categories), {"电影", "教程"})

        rows, _, total = await self.db.public_catalog(category="教程")
        self.assertEqual(total, 1)
        self.assertEqual(rows[0]["file_name"], "lesson.pdf")

    async def test_ban_and_user_tracking(self):
        await self.db.touch_user(404)
        self.assertFalse(await self.db.is_banned(404))
        await self.db.ban_user(404, "test", 101)
        self.assertTrue(await self.db.is_banned(404))
        await self.db.unban_user(404)
        self.assertFalse(await self.db.is_banned(404))
        self.assertEqual(await self.db.list_user_ids(), [404])

    async def test_album_aggregate_and_non_album_size(self):
        for pos in range(3):
            await self.db.add_file(
                f"alb{pos}", 101, f"p{pos}.jpg", "photo", 10 + pos, 20 + pos,
                "相册", album_group_id="group-1", album_position=pos,
            )
        await self.db.add_file("solo1", 101, "solo.jpg", "photo", 30, 31, "相册")

        rows, _, _ = await self.db.public_catalog(category="相册", limit=10)
        sizes = {row["file_key"]: int(row["album_size"]) for row in rows}
        self.assertEqual(sizes["alb0"], 3)
        self.assertEqual(sizes["alb2"], 3)
        # A file outside an album is its own unit, not the whole table's NULL count.
        self.assertEqual(sizes["solo1"], 1)

        files = await self.db.list_category_files("相册", limit=10)
        album_sizes = {int(row["album_size"]) for row in files if row["album_group_id"]}
        self.assertEqual(album_sizes, {3})

        expanded = await self.db.complete_album_groups(rows)
        self.assertEqual(
            {row["file_key"] for row in expanded}, {"alb0", "alb1", "alb2", "solo1"}
        )

    async def test_catalog_stats_cache_invalidated_on_write(self):
        await self.db.add_file("cache1", 101, "a.mp4", "video", 1, 2, "电影")
        self.assertEqual((await self.db.catalog_stats())["messages"], 1)
        self.assertEqual((await self.db.catalog_stats())["messages"], 1)
        await self.db.add_file("cache2", 101, "b.mp4", "video", 3, 4, "电影")
        self.assertEqual((await self.db.catalog_stats())["messages"], 2)


    async def _category_file_count(self, name="电影"):
        async with self.db.connect() as db:
            row = await (await db.execute(
                "SELECT file_count FROM categories WHERE name=?", (name,)
            )).fetchone()
            return int(row["file_count"] or 0) if row else 0

    async def test_folder_recount_is_throttled_then_catches_up(self):
        database.CATEGORY_STATS_MIN_INTERVAL = 0.4
        await self.db.add_file("t1", 101, "a.mp4", "video", 11, 22, "电影")
        self.assertEqual(await self._category_file_count(), 1)

        # Second write inside the window coalesces instead of rescanning the folder.
        await self.db.add_file("t2", 101, "b.mp4", "video", 12, 23, "电影")
        self.assertEqual(await self._category_file_count(), 1)

        # The deferred catch-up recount settles the count once the window closes.
        await asyncio.sleep(1.0)
        self.assertEqual(await self._category_file_count(), 2)

    async def test_forced_refresh_ignores_throttle_window(self):
        database.CATEGORY_STATS_MIN_INTERVAL = 60.0
        await self.db.add_file("t1", 101, "a.mp4", "video", 11, 22, "电影")
        await self.db.add_file("t2", 101, "b.mp4", "video", 12, 23, "电影")
        self.assertEqual(await self._category_file_count(), 1)

        # Recategorising a file is a structural edit: counts update immediately.
        await self.db.set_file_category("t2", "教程")
        self.assertEqual(await self._category_file_count(), 1)
        self.assertEqual(await self._category_file_count("教程"), 1)
        await self.db.refresh_category_stats(["电影"])
        self.assertEqual(await self._category_file_count(), 1)

    async def test_catalog_total_matches_filtered_pages(self):
        await self.db.add_file("t1", 101, "movie.mp4", "video", 11, 22, "电影")
        await self.db.add_file("t2", 101, "lesson.pdf", "document", 12, 23, "教程")
        self.assertEqual(await self.db.catalog_total(), 2)
        self.assertEqual(await self.db.catalog_total(category="教程"), 1)
        self.assertEqual(await self.db.catalog_total(query="movie"), 1)
        _, _, page_total = await self.db.public_catalog(category="教程")
        self.assertEqual(page_total, 1)

    async def test_scan_does_not_reindex_uploaded_copy(self):
        """A history scan must not add a second row for the bot's own upload copy."""
        now = "2026-11-11T00:00:00+00:00"
        primary_channel_id = 555
        for fingerprint in ("AQADfileunique", "upload:42:77"):
            self.db = Database(os.path.join(self.temp_dir.name, f"scan_{fingerprint[:4]}.db"))
            await self.db.initialize()
            await self.db.add_file(
                "uploadkey", 101, "a.mp4", "video", 1000, 2000, "电影",
                source_fingerprint=fingerprint, file_size=100, created_at=now,
            )
            await self.db.save_scanned_message(
                primary_channel_id, None, primary_channel_id, 1000,
                f"cangku:{primary_channel_id}:1000", "a.mp4", "video", "",
                now, 1, "scanrow",
                album_group_id=f"cangku-single:{primary_channel_id}:1000",
                album_position=0,
            )
            rows = await self.db.list_files(50)
            self.assertEqual([row["file_key"] for row in rows], ["uploadkey"])
            _, _, total = await self.db.public_catalog(limit=50)
            self.assertEqual(total, 1)

    async def test_scan_still_indexes_unseen_channel_message(self):
        """Guarding against re-indexing must not drop genuine history files."""
        now = "2026-11-11T00:00:00+00:00"
        await self.db.save_scanned_message(
            555, None, 555, 4321, "cangku:555:4321", "old.mp4", "video", "电影",
            now, 1, "legacyrow", album_group_id="cangku-single:555:4321",
            album_position=0,
        )
        rows = await self.db.list_files(50)
        self.assertEqual([row["file_key"] for row in rows], ["legacyrow"])

    async def test_rescan_refreshes_existing_album_category(self):
        """A second scan reconciles an already-indexed file's album tag."""
        now = "2026-11-11T00:00:00+00:00"
        fp = "cangku:555:9001"
        await self.db.save_scanned_message(
            555, None, 555, 9001, fp, "a.mp4", "video", "",
            now, 1, "row-a", album_group_id="cangku-single:555:9001", album_position=0,
        )
        await self.db.save_scanned_message(
            555, None, 555, 9001, fp, "a.mp4", "video", "教程",
            now, 1, "row-a", album_group_id="cangku-single:555:9001", album_position=0,
        )
        rows = await self.db.list_files(50)
        self.assertEqual([row["file_key"] for row in rows], ["row-a"])
        self.assertEqual(rows[0]["category"], "教程")

    async def test_delivery_failure_attempts_accumulate_per_user_and_unit(self):
        """A unit that keeps failing must be countable, and clearable on success."""
        self.assertEqual(
            await self.db.record_delivery_failure(7, ["broken"], "member:movies", "boom"),
            1,
        )
        self.assertEqual(
            await self.db.record_delivery_failure(7, ["broken"], "member:movies", "boom"),
            2,
        )
        self.assertEqual(
            await self.db.record_delivery_failure(7, ["broken"], "member:movies", "boom"),
            3,
        )
        # Counting is per user: another member still gets a fresh budget.
        self.assertEqual(
            await self.db.record_delivery_failure(8, ["broken"], "member:movies", "boom"),
            1,
        )
        await self.db.clear_delivery_failures(7, ["broken"], "member:movies")
        self.assertEqual(
            await self.db.record_delivery_failure(7, ["broken"], "member:movies", "boom"),
            1,
        )

    async def test_album_failure_tracks_peak_across_members(self):
        """An album is one unit: the member with the most failures drives the skip."""
        await self.db.record_delivery_failure(9, ["a1"], "member:photos", "x")
        await self.db.record_delivery_failure(9, ["a1"], "member:photos", "x")
        peak = await self.db.record_delivery_failure(9, ["a1", "a2"], "member:photos", "x")
        self.assertEqual(peak, 3)
        rows = await self.db.list_delivery_failures(10)
        self.assertEqual({row["file_key"] for row in rows}, {"a1", "a2"})

    async def test_pending_deletions_roundtrip(self):
        """Scheduled deletions survive a restart because they live in the database."""
        now = "2026-11-13T00:00:00+00:00"
        await self.db.add_pending_deletions(12345, [11, 12], now)
        await self.db.add_pending_deletions(12345, [12, 13], now)  # duplicate ids are ignored
        rows = await self.db.list_pending_deletions(10)
        self.assertEqual(len(rows), 3)
        self.assertEqual({int(row["message_id"]) for row in rows}, {11, 12, 13})
        await self.db.remove_pending_deletions(12345, [11, 12])
        rows = await self.db.list_pending_deletions(10)
        self.assertEqual([int(row["message_id"]) for row in rows], [13])

    async def test_startup_name_cleanup_pages_through_every_row(self):
        """The chunked migration must not skip rows when the library is large."""
        now = "2026-11-13T00:00:00+00:00"
        total = 12
        for index in range(total):
            await self.db.add_file(
                f"k{index}", 1, f"电影{index} @ad_channel 加群领取.mkv", "video",
                100 + index, 0, "电影", f"cangku:1:{index}", created_at=now
            )
        # Re-run the startup migration with the one-time marker removed.
        async with self.db.connect() as conn:
            await conn.execute("DELETE FROM settings WHERE key='filename_ad_cleanup_v1'")
            await conn.commit()
        await self.db.initialize()
        rows = await self.db.list_files(50)
        self.assertEqual(len(rows), total)
        for row in rows:
            self.assertNotIn("@", row["file_name"])
            self.assertNotIn("加群", row["file_name"])


    async def test_media_kind_matches_the_old_extension_rules(self):
        """The stored classifier must agree with the LIKE rules it replaced."""
        cases = [
            ("photo", "IMG_0001.jpg", "image"),
            ("document", "电影.mp4", "video"),
            ("video", "clip.mkv", "video"),
            ("document", "动图.gif", "animation"),
            ("animation", "anim", "animation"),
            ("document", "音频.mp3", "audio"),
            ("audio", "track.flac", "audio"),
            ("voice", "voice.ogg", "audio"),
            ("document", "报告.pdf", "document"),
            ("document", "包.zip", "document"),
            ("document", "无扩展名", "document"),
            ("video_note", "round", "video"),
        ]
        for media_type, file_name, expected in cases:
            self.assertEqual(
                database.media_kind_of(media_type, file_name), expected,
                f"{media_type}/{file_name}",
            )

    async def test_folder_stats_count_by_stored_kind(self):
        """Image/video/audio/document counts come from media_kind, not name scans."""
        now = "2026-11-13T00:00:00+00:00"
        for index, (media_type, name) in enumerate([
            ("photo", "a.jpg"),
            ("document", "b.mp4"),
            ("document", "c.gif"),
            ("document", "d.mp3"),
            ("document", "e.pdf"),
        ]):
            await self.db.add_file(
                f"k{index}", 1, name, media_type, 100 + index, 0, "统计",
                f"cangou:1:{index}", created_at=now,
            )
        async with self.db.connect() as db:
            row = await (await db.execute(
                "SELECT image_count, video_count, animation_count, audio_count, "
                "document_count, file_count FROM categories WHERE name='统计'"
            )).fetchone()
        self.assertEqual(
            (int(row["image_count"]), int(row["video_count"]),
             int(row["animation_count"]), int(row["audio_count"]),
             int(row["document_count"]), int(row["file_count"])),
            (1, 1, 1, 1, 1, 5),
        )

    async def test_backfill_classifies_legacy_rows_once(self):
        """Rows created before the column existed get classified at startup."""
        now = "2026-11-13T00:00:00+00:00"
        async with self.db.connect() as db:
            await db.execute("""
                INSERT INTO files(file_key, owner_id, file_name, media_type, category,
                    primary_message_id, backup_message_id, created_at, media_kind)
                VALUES('legacy1', 1, '旧视频.mp4', 'document', '旧目录', 7001, 0, ?, '')
            """, (now,))
            await db.execute("DELETE FROM settings WHERE key='media_kind_backfill_v1'")
            await db.commit()
        await self.db.initialize()
        async with self.db.connect() as db:
            row = await (await db.execute(
                "SELECT media_kind FROM files WHERE file_key='legacy1'"
            )).fetchone()
        self.assertEqual(row["media_kind"], "video")

    async def test_settings_cache_reflects_immediate_writes(self):
        """Cached settings must never hide a value the same process just saved."""
        await self.db.set_setting("member_auto_delete_seconds", "600")
        self.assertEqual(await self.db.get_setting("member_auto_delete_seconds"), "600")
        # Second read is served from cache and must return the same value.
        self.assertEqual(await self.db.get_setting("member_auto_delete_seconds"), "600")
        await self.db.set_setting("member_auto_delete_seconds", "120")
        self.assertEqual(await self.db.get_setting("member_auto_delete_seconds"), "120")
        self.assertIsNone(await self.db.get_setting("never_configured_key"))

    async def test_watermark_roundtrip_and_lookup(self):
        """A delivery code must be traceable back to the member who received it."""
        await self.db.record_delivery_audit_batch(
            "audit-wm", 4242, "share-key", [{
                "file_key": "cangku:1:9",
                "category": "影视",
                "media_type": "video",
                "watermark": "AB23CD",
            }],
        )
        rows = await self.db.find_delivery_by_watermark("ab23cd")
        self.assertEqual(len(rows), 1)
        self.assertEqual(int(rows[0]["user_id"]), 4242)
        self.assertEqual(rows[0]["watermark"], "AB23CD")
        self.assertEqual(rows[0]["status"], "attempted")
        # Unknown codes and empty codes return nothing instead of raising.
        self.assertEqual(await self.db.find_delivery_by_watermark("ZZZZZZ"), [])
        self.assertEqual(await self.db.find_delivery_by_watermark(""), [])

    async def test_recent_watermarks_dedupes_units(self):
        """An album records several rows per code; the list must show one entry."""
        await self.db.record_delivery_audit_batch(
            "audit-a", 11, "share1", [
                {"file_key": "k1", "category": "影视", "watermark": "AAA111"},
                {"file_key": "k2", "category": "影视", "watermark": "AAA111"},
            ],
        )
        await self.db.record_delivery_audit_batch(
            "audit-b", 22, "share2", [
                {"file_key": "k3", "category": "课程", "watermark": "BBB222"},
            ],
        )
        rows = await self.db.list_recent_watermarks(limit=10)
        codes = [row["watermark"] for row in rows]
        self.assertEqual(len(codes), 2)
        self.assertEqual(set(codes), {"AAA111", "BBB222"})
        by_code = {row["watermark"]: row for row in rows}
        self.assertEqual(int(by_code["AAA111"]["user_id"]), 11)

    async def test_split_search_query_multi_keyword(self):
        self.assertEqual(
            Database.split_search_query(" 影视  教程 "), ["影视", "教程"]
        )
        self.assertEqual(
            Database.split_search_query("影视,教程、课程;教材/视频"),
            ["影视", "教程", "课程", "教材", "视频"],
        )
        self.assertEqual(Database.split_search_query("   "), [])
        self.assertEqual(Database.split_search_query("single"), ["single"])

    async def test_purge_stale_settings_only_touches_temp_prefixes(self):
        from datetime import timedelta
        from database import utc_now

        await self.db.set_setting("folder_view:7:abc", "20")
        await self.db.set_setting("captcha_session:7", "{}")
        await self.db.set_setting("member_group_id", "-100")
        # Backdate the throwaway rows beyond the retention window.
        old = (utc_now() - timedelta(seconds=4 * 24 * 3600)).isoformat()
        async with self.db.connect() as conn:
            await conn.execute(
                "UPDATE settings SET updated_at=? WHERE key LIKE 'folder_view:%' "
                "OR key LIKE 'captcha_session:%'",
                (old,),
            )
            await conn.commit()

        removed = await self.db.purge_stale_settings(
            ("folder_view:", "captcha_session:"), 3 * 24 * 3600
        )
        self.assertEqual(removed, 2)
        self.assertIsNone(await self.db.get_setting("folder_view:7:abc"))
        self.assertIsNone(await self.db.get_setting("captcha_session:7"))
        self.assertEqual(await self.db.get_setting("member_group_id"), "-100")

    async def test_purge_stale_settings_keeps_fresh_rows(self):
        await self.db.set_setting("folder_view:8:def", "0")
        removed = await self.db.purge_stale_settings(("folder_view:",), 3 * 24 * 3600)
        self.assertEqual(removed, 0)
        self.assertEqual(await self.db.get_setting("folder_view:8:def"), "0")

    async def test_activity_stats_counts_recent_users_not_the_total(self):
        from datetime import timedelta
        from database import utc_now
        now = utc_now()
        # (first_seen, last_seen). 1002 is active within 24h but registered
        # earlier, so "new today" must not count it regardless of run hour.
        rows = {
            1001: (now - timedelta(minutes=5), now - timedelta(minutes=5)),
            1002: (now - timedelta(days=2), now - timedelta(hours=20)),
            1003: (now - timedelta(days=3), now - timedelta(days=3)),
            1004: (now - timedelta(days=20), now - timedelta(days=20)),
            1005: (now - timedelta(days=90), now - timedelta(days=90)),
        }
        async with self.db.connect() as conn:
            for user_id, (first_seen, last_seen) in rows.items():
                await conn.execute(
                    "INSERT INTO users(user_id, first_seen, last_seen) VALUES(?, ?, ?)",
                    (user_id, first_seen.isoformat(), last_seen.isoformat()),
                )
            # One user registered today but has not been seen since yesterday.
            await conn.execute(
                "INSERT INTO users(user_id, first_seen, last_seen) VALUES(?, ?, ?)",
                (1006, now.isoformat(), (now - timedelta(days=2)).isoformat()),
            )
            await conn.commit()

        stats = await self.db.activity_stats()
        self.assertEqual(stats["day"], 2)
        self.assertEqual(stats["week"], 4)
        self.assertEqual(stats["month"], 5)
        # 1001 also registered today, so both count as new signups.
        self.assertEqual(stats["new_today"], 2)

    async def test_activity_stats_on_empty_database_is_zero(self):
        stats = await self.db.activity_stats()
        self.assertEqual(stats, {"day": 0, "week": 0, "month": 0, "new_today": 0})

    async def test_reach_stats_and_bulk_update(self):
        from datetime import timedelta
        from database import utc_now
        now = utc_now() - timedelta(minutes=1)
        rows = ((2001, "ok"), (2002, "blocked"), (2003, ""), (2004, "deactivated"))
        async with self.db.connect() as conn:
            for user_id, status in rows:
                await conn.execute(
                    "INSERT INTO users(user_id, first_seen, last_seen, reach_status) "
                    "VALUES(?, ?, ?, ?)",
                    (user_id, now.isoformat(), now.isoformat(), status),
                )
            await conn.commit()

        stats = await self.db.reach_stats()
        self.assertEqual(stats["total"], 4)
        self.assertEqual(stats["ok"], 1)
        self.assertEqual(stats["blocked"], 1)
        self.assertEqual(stats["deactivated"], 1)
        self.assertEqual(stats["unchecked"], 1)

        # One batch of probe results flips the unknown one to reachable.
        await self.db.set_user_reach_bulk([(2003, "ok"), (2002, "gone")])
        after = await self.db.reach_stats()
        self.assertEqual(after["ok"], 2)
        self.assertEqual(after["unchecked"], 0)
        self.assertEqual(after["blocked"], 0)
        self.assertEqual(after["gone"], 1)

    async def test_member_cursor_skips_new_uploads_and_delivered_files(self):
        # Files are ordered newest first, so a fresh upload shifts everything
        # down; the cursor must still point at the first unclaimed file.
        stamps = [
            ("k_old1", "2026-11-01T00:00:00+00:00"),
            ("k_old2", "2026-11-02T00:00:00+00:00"),
            ("k_old3", "2026-11-03T00:00:00+00:00"),
        ]
        async with self.db.connect() as conn:
            await conn.execute(
                "INSERT INTO categories(name, created_at) VALUES('测试目录', ?)",
                (stamps[0][1],),
            )
            for key, stamp in stamps:
                await conn.execute(
                    "INSERT INTO files(file_key, owner_id, file_name, media_type, created_at, "
                    "primary_message_id, backup_message_id, category) "
                    "VALUES(?, 1, ?, 'document', ?, 1, 0, '测试目录')",
                    (key, key, stamp),
                )
            # The member already received the newest file (k_old3).
            await conn.execute(
                "INSERT INTO user_history(user_id, file_key, accessed_at) VALUES(?, 'k_old3', ?)",
                (555, stamps[2][1]),
            )
            await conn.commit()

        cursor = await self.db.compute_member_cursor_from_history(
            555, "member:share", "测试目录"
        )
        self.assertEqual(cursor, 1)

        # A new upload lands at position 0 and pushes the rest down by one.
        async with self.db.connect() as conn:
            await conn.execute(
                "INSERT INTO files(file_key, owner_id, file_name, media_type, created_at, "
                "primary_message_id, backup_message_id, category) "
                "VALUES('k_new', 1, 'k_new', 'document', '2026-11-20T00:00:00+00:00', 2, 0, '测试目录')"
            )
            await conn.commit()
        shifted = await self.db.compute_member_cursor_from_history(
            555, "member:share", "测试目录"
        )
        # New file is unclaimed and sits first, so delivery resumes exactly there
        # instead of replaying already-received files.
        self.assertEqual(shifted, 0)

    async def test_member_cursor_treats_exhausted_failures_as_consumed(self):
        async with self.db.connect() as conn:
            await conn.execute(
                "INSERT INTO categories(name, created_at) VALUES('坏文件目录', '2026-11-01T00:00:00+00:00')"
            )
            await conn.execute(
                "INSERT INTO files(file_key, owner_id, file_name, media_type, created_at, "
                "primary_message_id, backup_message_id, category) "
                "VALUES('k_broken', 1, 'k_broken', 'document', '2026-11-01T00:00:00+00:00', 3, 0, '坏文件目录')"
            )
            await conn.execute(
                "INSERT INTO delivery_failures(user_id, file_key, share_key, attempts, updated_at) "
                "VALUES(666, 'k_broken', 'member:share', 3, '2026-11-02T00:00:00+00:00')"
            )
            await conn.commit()

        cursor = await self.db.compute_member_cursor_from_history(
            666, "member:share", "坏文件目录", max_attempts=3
        )
        # Nothing deliverable left in this folder: the cursor sits at the end.
        self.assertEqual(cursor, 1)

if __name__ == "__main__":
    unittest.main()


class SearchIndexTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db = Database(os.path.join(self.temp_dir.name, "idx.db"))
        await self.db.initialize()

    async def asyncTearDown(self):
        self.temp_dir.cleanup()

    async def test_sqlite_skips_the_postgres_only_index(self):
        # The trigram index is a PostgreSQL optimisation; on SQLite it must be a
        # quiet no-op instead of an error that could break startup.
        self.assertEqual(await self.db.ensure_search_index(), "skipped")

    def test_postgres_adapter_exposes_rollback(self):
        # Startup used to call db.rollback() on a failed CREATE EXTENSION; the
        # adapter lacked it, so the AttributeError killed the whole process.
        self.assertTrue(hasattr(PostgresCompat, "rollback"))


class FailedAlbumTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db = Database(os.path.join(self.temp_dir.name, "album.db"))
        await self.db.initialize()

    async def asyncTearDown(self):
        self.temp_dir.cleanup()

    async def test_record_list_get_and_mark(self):
        album_id = await self.db.record_failed_album(
            1001, 2002, "mg-1", [11, 12, 13], "写真", "ClientConnectorError"
        )
        self.assertTrue(album_id)

        rows = await self.db.list_failed_albums(1001)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["message_ids"], [11, 12, 13])
        self.assertEqual(rows[0]["category"], "写真")
        self.assertEqual(rows[0]["status"], "pending")

        # Other users must not see this user's failed albums.
        self.assertEqual(await self.db.list_failed_albums(9999), [])

        got = await self.db.get_failed_album(album_id)
        self.assertEqual(got["chat_id"], 2002)
        self.assertEqual(got["media_group_id"], "mg-1")
        self.assertEqual(got["error"], "ClientConnectorError")

        await self.db.mark_failed_album_status(album_id, "retried")
        self.assertEqual(await self.db.list_failed_albums(1001), [])
        self.assertEqual(
            (await self.db.get_failed_album(album_id))["status"], "retried"
        )
        self.assertIsNone(await self.db.get_failed_album("does-not-exist"))

    async def test_empty_message_ids_are_safe(self):
        album_id = await self.db.record_failed_album(
            1001, 2002, "", [], "", "boom"
        )
        got = await self.db.get_failed_album(album_id)
        self.assertEqual(got["message_ids"], [])


class SourcePointerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db = Database(os.path.join(self.temp_dir.name, "src.db"))
        await self.db.initialize()

    async def asyncTearDown(self):
        self.temp_dir.cleanup()

    async def test_add_file_stores_original_upload_pointer(self):
        await self.db.add_file(
            "k1", 1001, "a.pdf", "document", 111, 222,
            category="目录", source_fingerprint="upload:abc",
            source_chat_id=1001, source_message_id=99,
            source_file_id="BQAA-file-id",
        )
        row = await self.db.get_file("k1")
        self.assertEqual(row["source_chat_id"], 1001)
        self.assertEqual(row["source_message_id"], 99)
        self.assertEqual(row["source_file_id"], "BQAA-file-id")

    async def test_admin_batch_publish_carries_source_pointer(self):
        await self.db.start_upload_batch(1001, "旅行")
        await self.db.stage_upload_batch_item(
            "k2", 1001, "b.jpg", "photo", "旅行",
            -100, 11, -101, 22, "upload:xyz", 10,
            source_chat_id=1001, source_message_id=77,
            source_file_id="BQAA-photo-id",
        )
        result = await self.db.publish_upload_batch(1001)
        self.assertEqual(result["published"], 1)
        row = await self.db.get_file("k2")
        self.assertEqual(row["source_chat_id"], 1001)
        self.assertEqual(row["source_message_id"], 77)
        self.assertEqual(row["source_file_id"], "BQAA-photo-id")

    async def test_clear_source_pointer_after_original_deleted(self):
        await self.db.add_file(
            "k3", 1001, "c.mp4", "video", 111, 222,
            source_chat_id=1001, source_message_id=99,
            source_file_id="fid",
        )
        await self.db.clear_file_source_pointer("k3")
        row = await self.db.get_file("k3")
        self.assertIsNone(row["source_chat_id"])
        self.assertIsNone(row["source_message_id"])
        self.assertIsNone(row["source_file_id"])

    async def test_clear_batch_pointers_ignores_empty(self):
        # Must not raise on an empty list.
        await self.db.clear_file_source_pointers([])
