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
