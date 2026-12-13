"""Pure helpers from main.py that do not need a live bot or database.

main.py reads its required environment variables at import time, so stub them
before importing; nothing here touches the network or Telegram.
"""

import os
import sys
import unittest

os.environ.setdefault("BOT_TOKEN", "123456:TEST-TOKEN-NOT-REAL")
os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "0123456789abcdef0123456789abcdef")
os.environ.setdefault("ADMIN_ID", "1")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main  # noqa: E402


class MemberCursorTests(unittest.TestCase):
    def test_reget_pass_follows_the_stored_cursor(self):
        # Every file is already in delivery history, so the history cursor sits
        # at the folder end; a repeat pass must not jump there after page one.
        self.assertEqual(
            main.choose_member_cursor(20, 52, reget_active=True), 20
        )

    def test_normal_claim_follows_delivery_history(self):
        self.assertEqual(
            main.choose_member_cursor(20, 52, reget_active=False), 52
        )

    def test_cursor_values_are_sanitised(self):
        self.assertEqual(main.choose_member_cursor(None, None, False), 0)
        self.assertEqual(main.choose_member_cursor("-5", 3, True), 0)

    def test_reget_marker_key_is_scoped_to_user_and_folder(self):
        self.assertEqual(
            main.member_reget_key(42, "abc123"), "member_reget:42:abc123"
        )
        self.assertEqual(
            main.member_reget_key("42", 7), "member_reget:42:7"
        )


class ThumbnailSelectionTests(unittest.TestCase):
    def thumb(self, width, file_id="f"):
        return type("T", (), {"width": width, "file_id": file_id})()

    def test_prefers_the_largest_thumbnail_at_or_below_320px(self):
        picked = main._pick_thumbnail(
            [self.thumb(90), self.thumb(320), self.thumb(800)]
        )
        self.assertEqual(picked.width, 320)

    def test_falls_back_to_smallest_oversized_thumb(self):
        picked = main._pick_thumbnail([self.thumb(640), self.thumb(480)])
        self.assertEqual(picked.width, 480)

    def test_ignores_entries_without_a_file_id(self):
        picked = main._pick_thumbnail([self.thumb(320, ""), self.thumb(90)])
        self.assertEqual(picked.width, 90)

    def test_empty_thumbs_returns_none(self):
        self.assertIsNone(main._pick_thumbnail(None))
        self.assertIsNone(main._pick_thumbnail([]))


class RuntimeCachePruneTests(unittest.TestCase):
    """Expired cache entries must not accumulate for the process lifetime."""

    def setUp(self):
        main.membership_cache.clear()
        main.upload_status_messages.clear()
        main.captcha_callback_locks.clear()

    def tearDown(self):
        self.setUp()

    def test_expired_membership_entries_are_dropped(self):
        main.membership_cache[1] = (50.0, "会员")   # expired at now=100
        main.membership_cache[2] = (150.0, "会员")  # still valid
        removed = main._prune_runtime_caches(now=100.0)
        self.assertEqual(removed, 1)
        self.assertNotIn(1, main.membership_cache)
        self.assertIn(2, main.membership_cache)

    def test_upload_progress_keeps_newest_fifty(self):
        for user_id in range(60):
            main.upload_status_messages[user_id] = object()
        main._prune_runtime_caches(now=100.0)
        self.assertEqual(len(main.upload_status_messages), 50)
        self.assertNotIn(0, main.upload_status_messages)
        self.assertIn(59, main.upload_status_messages)

    def test_captcha_locks_are_capped_and_held_locks_survive(self):
        class FakeLock:
            def __init__(self, held):
                self._held = held

            def locked(self):
                return self._held

        main.captcha_callback_locks[0] = FakeLock(True)
        for user_id in range(1, 600):
            main.captcha_callback_locks[user_id] = FakeLock(False)
        main._prune_runtime_caches(now=100.0)
        self.assertEqual(len(main.captcha_callback_locks), 1)
        self.assertIn(0, main.captcha_callback_locks)


class NetworkRetryPolicyTests(unittest.TestCase):
    def test_readonly_get_calls_backoff_until_exhausted(self):
        # getChat/getMe/getChatMember are safe to retry on a connection reset.
        self.assertEqual(main.network_retry_delay("getChat", 0, 3), 0.5)
        self.assertEqual(main.network_retry_delay("getChat", 1, 3), 1.0)
        self.assertIsNone(main.network_retry_delay("getChat", 2, 3))

    def test_writes_are_not_retried_on_connection_errors(self):
        # A lost response to copyMessage could have succeeded server-side;
        # blind retries would duplicate media in the storage channel.
        self.assertIsNone(main.network_retry_delay("copyMessages", 0, 6))
        self.assertIsNone(main.network_retry_delay("sendMessage", 0, 6))
        self.assertIsNone(main.network_retry_delay("editMessageText", 0, 6))

    def test_backoff_is_capped(self):
        self.assertEqual(main.network_retry_delay("getMe", 5, 10), 2.0)


class _FakeAlbumMessage:
    def __init__(self, message_id, group_id):
        self.id = message_id
        self.media_group_id = group_id
        self.chat = type("C", (), {"id": 2002})()


class _FakeCallbackMessage:
    def __init__(self):
        self.markup_removed = False

    async def edit_reply_markup(self, markup):
        self.markup_removed = True


class _FakeAlbumQuery:
    def __init__(self, user_id, data, message=None):
        self.from_user = type("U", (), {"id": user_id})()
        self.data = data
        self.message = message
        self.answers = []

    async def answer(self, text=None, show_alert=False):
        self.answers.append((text, show_alert))


class _FakeAlbumClient:
    def __init__(self, messages):
        self.messages = messages
        self.calls = []

    async def get_messages(self, chat_id, message_ids):
        self.calls.append((chat_id, list(message_ids)))
        return self.messages


class _FakeFailedAlbumDB:
    def __init__(self, row):
        self.row = row
        self.marked = []

    async def get_failed_album(self, album_id):
        return self.row

    async def mark_failed_album_status(self, album_id, status, error=""):
        self.marked.append((album_id, status))


class AlbumRetryCallbackTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._db = main.db
        self._is_admin = main.is_admin
        self._spawn = main.spawn_background
        self._categories = dict(main.pending_upload_categories)
        main.pending_upload_categories.clear()
        self.captured = {}

        def fake_spawn(name, coro):
            self.captured["name"] = name
            self.captured["coro"] = coro
            coro.close()

        main.spawn_background = fake_spawn

    def tearDown(self):
        main.db = self._db
        main.is_admin = self._is_admin
        main.spawn_background = self._spawn
        main.pending_upload_categories.clear()
        main.pending_upload_categories.update(self._categories)

    async def _run(self, user_id, row, messages, is_admin=False):
        fake_db = _FakeFailedAlbumDB(row)
        main.db = fake_db

        async def fake_admin(uid):
            return is_admin

        main.is_admin = fake_admin
        query = _FakeAlbumQuery(
            user_id, "ar:abc123", _FakeCallbackMessage()
        )
        client = _FakeAlbumClient(messages)
        await main.album_retry_callback(client, query)
        return query, client, fake_db

    async def test_owner_can_retry_and_messages_are_refetched(self):
        row = {
            "user_id": 1001, "chat_id": 2002, "media_group_id": "mg-1",
            "message_ids": [11, 12], "category": "写真", "status": "pending",
        }
        messages = [
            _FakeAlbumMessage(12, "mg-1"),
            _FakeAlbumMessage(11, "mg-1"),
        ]
        query, client, fake_db = await self._run(1001, row, messages)

        self.assertEqual(client.calls, [(2002, [11, 12])])
        self.assertEqual(fake_db.marked, [("abc123", "retried")])
        self.assertTrue(query.message.markup_removed)
        self.assertIn("coro", self.captured)
        # Category preselection is only injected for admins.
        self.assertNotIn(1001, main.pending_upload_categories)

    async def test_other_user_is_rejected(self):
        row = {
            "user_id": 1001, "chat_id": 2002, "media_group_id": "mg-1",
            "message_ids": [11, 12], "category": "", "status": "pending",
        }
        query, client, fake_db = await self._run(
            9999, row, [_FakeAlbumMessage(11, "mg-1")]
        )
        self.assertEqual(client.calls, [])
        self.assertEqual(fake_db.marked, [])
        self.assertTrue(any("只能重试自己" in text for text, _ in query.answers))

    async def test_already_retried_is_rejected(self):
        row = {
            "user_id": 1001, "chat_id": 2002, "media_group_id": "mg-1",
            "message_ids": [11, 12], "category": "", "status": "retried",
        }
        query, client, fake_db = await self._run(1001, row, [])
        self.assertEqual(client.calls, [])
        self.assertEqual(fake_db.marked, [])
        self.assertTrue(any("已经在重试" in text for text, _ in query.answers))

    async def test_missing_album_is_rejected(self):
        fake_db = _FakeFailedAlbumDB(None)
        main.db = fake_db

        async def fake_admin(uid):
            return False

        main.is_admin = fake_admin
        query = _FakeAlbumQuery(1001, "ar:gone")
        await main.album_retry_callback(_FakeAlbumClient([]), query)
        self.assertTrue(any("已过期" in text for text, _ in query.answers))

    async def test_admin_retry_restores_folder_category(self):
        row = {
            "user_id": 1001, "chat_id": 2002, "media_group_id": "mg-1",
            "message_ids": [11, 12], "category": "旅行", "status": "pending",
        }
        messages = [_FakeAlbumMessage(11, "mg-1"), _FakeAlbumMessage(12, "mg-1")]
        await self._run(1001, row, messages, is_admin=True)
        self.assertEqual(main.pending_upload_categories.get(1001), "旅行")


class DeliveryCandidateOrderTests(unittest.TestCase):
    def _record(self, **overrides):
        record = {
            "source_fingerprint": "",
            "primary_message_id": 10,
            "backup_message_id": 20,
            "source_chat_id": 0,
            "source_message_id": 0,
        }
        record.update(overrides)
        return record

    def test_uploader_original_is_tried_first(self):
        record = self._record(source_chat_id=1001, source_message_id=55)
        candidates = main.build_file_delivery_candidates(record, -100, -101)
        self.assertEqual(
            [name for name, _, _ in candidates],
            ["uploader", "primary", "backup"],
        )
        self.assertEqual(candidates[0][1:], (1001, 55))

    def test_channels_are_used_when_no_original_pointer(self):
        candidates = main.build_file_delivery_candidates(
            self._record(), -100, -101
        )
        self.assertEqual(
            [name for name, _, _ in candidates], ["primary", "backup"]
        )

    def test_legacy_cangku_primary_is_skipped_but_original_kept(self):
        record = self._record(
            source_fingerprint="cangku:-100999:777",
            primary_message_id=777,
            backup_message_id=0,
        )
        candidates = main.build_file_delivery_candidates(record, -100, -101)
        self.assertEqual([name for name, _, _ in candidates], ["original"])
        self.assertEqual(candidates[0][1:], (-100999, 777))

    def test_missing_record_returns_empty(self):
        self.assertEqual(
            main.build_file_delivery_candidates(None, -100, -101), []
        )

    def test_garbage_values_do_not_raise(self):
        record = {"primary_message_id": "abc", "source_chat_id": None}
        self.assertEqual(
            main.build_file_delivery_candidates(record, None, None), []
        )


class PermanentSourceGoneTests(unittest.TestCase):
    def test_deleted_or_missing_source_is_permanent(self):
        for message in (
            "Telegram copyMessage failed (400): Bad Request: message to forward not found",
            "400 MESSAGE_ID_INVALID",
            "Bad Request: message was deleted",
        ):
            self.assertTrue(
                main.is_permanent_source_gone(RuntimeError(message)), message
            )

    def test_transient_or_recipient_errors_are_not_permanent(self):
        for message in (
            "ClientConnectorError: Cannot connect to host api.telegram.org",
            "Telegram copyMessage failed (429): Too Many Requests",
            "Forbidden: bot was blocked by the user",
            "Bad Request: chat not found",
        ):
            self.assertFalse(
                main.is_permanent_source_gone(RuntimeError(message)), message
            )


class RecentDeliveryDedupeTests(unittest.TestCase):
    def setUp(self):
        main.recent_delivered_units.clear()

    def tearDown(self):
        main.recent_delivered_units.clear()

    def test_duplicate_unit_is_detected_within_ttl_regardless_of_order(self):
        keys = ["b", "a"]
        self.assertFalse(main._recent_unit_already_sent(1, keys, now=100.0))
        main._mark_unit_sent(1, keys, now=100.0)
        self.assertTrue(
            main._recent_unit_already_sent(1, ["a", "b"], now=110.0)
        )

    def test_entry_expires_after_ttl(self):
        main._mark_unit_sent(1, ["k"], now=100.0)
        self.assertFalse(
            main._recent_unit_already_sent(1, ["k"], now=131.0)
        )

    def test_different_user_or_keys_are_not_deduped(self):
        main._mark_unit_sent(1, ["k"], now=100.0)
        self.assertFalse(
            main._recent_unit_already_sent(2, ["k"], now=105.0)
        )
        self.assertFalse(
            main._recent_unit_already_sent(1, ["other"], now=105.0)
        )

    def test_empty_keys_are_ignored(self):
        self.assertFalse(main._recent_unit_already_sent(1, [], now=1.0))
        main._mark_unit_sent(1, [], now=1.0)
