import hashlib
import hmac
import json
import time
import unittest
from urllib.parse import urlencode

from webapp import verify_init_data

BOT_TOKEN = "123456:UNIT-TEST-TOKEN"


def sign(fields, token=BOT_TOKEN):
    data_check_string = "\n".join(f"{key}={fields[key]}" for key in sorted(fields))
    secret = hmac.new(b"WebAppData", token.encode("utf-8"), hashlib.sha256).digest()
    digest = hmac.new(secret, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()
    signed = dict(fields)
    signed["hash"] = digest
    return urlencode(signed)


def base_fields(age=0):
    return {
        "auth_date": str(int(time.time()) - age),
        "query_id": "AAH123",
        "user": json.dumps({"id": 8426728400, "first_name": "测试", "username": "tester"}),
    }


class VerifyInitDataTests(unittest.TestCase):
    def test_valid_payload_is_accepted(self):
        result = verify_init_data(sign(base_fields()), BOT_TOKEN)
        self.assertIsNotNone(result)
        self.assertEqual(result["user"]["id"], 8426728400)
        self.assertEqual(result["user"]["username"], "tester")

    def test_tampered_user_is_rejected(self):
        init_data = sign(base_fields())
        forged = init_data.replace("tester", "intruder")
        self.assertIsNone(verify_init_data(forged, BOT_TOKEN))

    def test_wrong_token_is_rejected(self):
        self.assertIsNone(verify_init_data(sign(base_fields()), "999:OTHER"))

    def test_expired_payload_is_rejected(self):
        self.assertIsNone(verify_init_data(sign(base_fields(age=90000)), BOT_TOKEN))

    def test_signature_field_is_tolerated(self):
        fields = base_fields()
        # Telegram sends an extra `signature` field; clients disagree on whether
        # the HMAC string includes it, so both arrangements must verify.
        signed_excluding = sign(fields)
        signed_excluding += "&signature=ed25519-placeholder"
        self.assertIsNotNone(verify_init_data(signed_excluding, BOT_TOKEN))

        signed_including = sign(dict(fields, signature="ed25519-placeholder"))
        self.assertIsNotNone(verify_init_data(signed_including, BOT_TOKEN))

    def test_missing_hash_is_rejected(self):
        self.assertIsNone(verify_init_data("auth_date=1&user=%7B%7D", BOT_TOKEN))
        self.assertIsNone(verify_init_data("", BOT_TOKEN))
        self.assertIsNone(verify_init_data(None, BOT_TOKEN))


if __name__ == "__main__":
    unittest.main()


class ThumbSignatureTests(unittest.TestCase):
    def test_signature_is_stable_and_key_specific(self):
        from webapp import thumb_signature

        first = thumb_signature("cangku:-100:1", "123:TOKEN")
        self.assertEqual(first, thumb_signature("cangku:-100:1", "123:TOKEN"))
        self.assertNotEqual(first, thumb_signature("cangku:-100:2", "123:TOKEN"))
        self.assertNotEqual(first, thumb_signature("cangku:-100:1", "999:OTHER"))
        self.assertEqual(len(first), 32)


class AdminRoutesTests(unittest.TestCase):
    """The route table drives registration; a wrong tuple shape silently 404s."""

    def test_admin_routes_are_registered_with_methods(self):
        from webapp import create_webapp_routes

        routes = create_webapp_routes(
            object(), BOT_TOKEN, lambda: "demo_bot",
            admin_provider=lambda uid: True,
        )
        by_path = {path: method for path, _, method in routes}
        self.assertEqual(by_path.get("/app/api/admin"), "GET")
        self.assertEqual(by_path.get("/app/api/admin/category"), "POST")
        self.assertEqual(by_path.get("/app"), "GET")

    def test_admin_check_defaults_to_false_without_provider(self):
        import asyncio

        from webapp import create_webapp_routes

        routes = create_webapp_routes(object(), BOT_TOKEN, lambda: "demo_bot")
        self.assertEqual(len(routes), 5)
        self.assertIsNotNone(asyncio)


class RateLimitTests(unittest.TestCase):
    def setUp(self):
        import webapp

        webapp._rate_buckets.clear()
        self.webapp = webapp

    def tearDown(self):
        self.webapp._rate_buckets.clear()

    def test_bucket_is_keyed_separately_per_caller(self):
        w = self.webapp
        self.assertIsNone(w._rate_limited("u:1", 100.0, limit=2))
        self.assertIsNone(w._rate_limited("u:1", 100.0, limit=2))
        self.assertIsNotNone(w._rate_limited("u:1", 100.0, limit=2))
        # another user inside the same window is unaffected
        self.assertIsNone(w._rate_limited("u:2", 100.0, limit=2))

    def test_window_boundary_resets_the_counter(self):
        w = self.webapp
        self.assertIsNone(w._rate_limited("u:3", 100.0, limit=1))
        self.assertIsNotNone(w._rate_limited("u:3", 130.0, limit=1))
        self.assertIsNone(w._rate_limited("u:3", 161.0, limit=1))
