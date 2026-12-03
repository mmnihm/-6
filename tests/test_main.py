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
