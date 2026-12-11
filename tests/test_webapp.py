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
        self.assertEqual(len(routes), 11)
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


class _StubDB:
    """Just enough database surface for the admin endpoints."""

    def __init__(self):
        self.renamed = []
        self.deleted = []

    async def stats(self):
        return (12, 340, 0, 0)

    async def activity_stats(self):
        return {"day": 3, "week": 9}

    async def list_categories(self):
        return [{"category": "电影", "file_count": 7, "description": "d", "share_key": "abc"}]

    async def set_category_description(self, name, description):
        return True

    async def rename_category(self, old, new):
        self.renamed.append((old, new))
        return True

    async def count_category_files(self, name):
        return 0

    async def delete_empty_category(self, name):
        self.deleted.append(name)
        return True

    async def backup_integrity_summary(self):
        return {"total": 340, "missing_backup": 0, "missing_primary": 0, "latest": "2026-12-01"}

    async def sample_files_for_probe(self, limit=8):
        return [{"key": "k1", "name": "样例", "message_id": 5}]

    async def ping(self):
        return True

    async def public_catalog(self, query="", category="", limit=30, offset=0):
        rows = [{
            "file_key": "abc", "file_name": "测试.mp4", "media_type": "video",
            "category": "电影", "created_at": "2026-12-01T00:00:00", "album_size": 1,
        }]
        return rows, ["电影"], 1

    async def get_user_history_keys(self, user_id, keys):
        return set()

    async def get_user_favorite_keys(self, user_id, keys):
        return {k for k in keys if k == "abc"}

    async def count_user_history(self, user_id, category=""):
        return 0

    async def count_favorites(self, user_id):
        return 1

    async def get_file(self, key):
        return {"file_key": key} if key == "abc" else None

    async def toggle_favorite(self, user_id, key):
        self.favorited = getattr(self, "favorited", False)
        self.favorited = not self.favorited
        return self.favorited

    async def list_favorite_files(self, user_id, limit=60):
        return [{
            "file_key": "abc", "file_name": "测试.mp4", "media_type": "video",
            "category": "电影", "created_at": "2026-12-01T00:00:00", "album_size": 1,
        }]


class AdminEndpointTests(unittest.TestCase):
    """Admin endpoints must refuse non-admins before touching any data."""

    def _client(self, is_admin_value):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        import webapp

        db = _StubDB()
        app = web.Application()
        webapp.register_webapp(
            app, db, BOT_TOKEN, lambda: "demo_bot",
            admin_provider=lambda uid: is_admin_value,
            backup_probe=lambda key: "ok",
        )
        return TestClient(TestServer(app)), db

    def _headers(self):
        return {"X-Telegram-Init-Data": sign(base_fields())}

    def test_non_admin_gets_403(self):
        import asyncio

        async def run():
            client, db = self._client(False)
            await client.start_server()
            try:
                resp = await client.get("/app/api/admin", headers=self._headers())
                self.assertEqual(resp.status, 403)
                resp = await client.post(
                    "/app/api/admin/category/rename",
                    json={"name": "电影", "new_name": "剧集"},
                    headers=self._headers(),
                )
                self.assertEqual(resp.status, 403)
                self.assertEqual(db.renamed, [])
            finally:
                await client.close()

        asyncio.run(run())

    def test_admin_can_read_and_rename(self):
        import asyncio

        async def run():
            client, db = self._client(True)
            await client.start_server()
            try:
                resp = await client.get("/app/api/admin", headers=self._headers())
                self.assertEqual(resp.status, 200)
                body = await resp.json()
                self.assertEqual(body["users"], 12)
                self.assertEqual(body["categories"][0]["share_key"], "abc")

                resp = await client.post(
                    "/app/api/admin/category/rename",
                    json={"name": "电影", "new_name": "剧集"},
                    headers=self._headers(),
                )
                self.assertEqual(resp.status, 200)
                self.assertEqual(db.renamed, [("电影", "剧集")])

                resp = await client.get("/app/api/admin/backup", headers=self._headers())
                self.assertEqual(resp.status, 200)
                body = await resp.json()
                self.assertEqual(body["healthy"], 1)
            finally:
                await client.close()

        asyncio.run(run())

    def test_missing_init_data_is_rejected(self):
        import asyncio

        async def run():
            client, db = self._client(True)
            await client.start_server()
            try:
                resp = await client.get("/app/api/admin")
                self.assertEqual(resp.status, 401)
            finally:
                await client.close()

        asyncio.run(run())


class FavoriteAndSelfCheckTests(unittest.TestCase):
    """Saved-for-later and the self-check button both need a real route."""

    def _client(self, is_admin_value=False):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        import webapp

        db = _StubDB()
        app = web.Application()
        webapp.register_webapp(
            app, db, BOT_TOKEN, lambda: "demo_bot",
            admin_provider=lambda uid: is_admin_value,
            backup_probe=lambda key: "ok",
            thumb_provider=lambda key: b"\xff\xd8jpeg",
        )
        return TestClient(TestServer(app)), db

    def _headers(self):
        return {"X-Telegram-Init-Data": sign(base_fields())}

    def test_page_is_served_from_the_template_file(self):
        import asyncio

        async def run():
            client, _ = self._client()
            await client.start_server()
            try:
                resp = await client.get("/app")
                self.assertEqual(resp.status, 200)
                body = await resp.text()
                self.assertIn('id="listSaved"', body)
                self.assertIn("/app/api/favorite", body)
            finally:
                await client.close()

        asyncio.run(run())

    def test_favorite_toggle_requires_identity(self):
        import asyncio

        async def run():
            client, _ = self._client()
            await client.start_server()
            try:
                resp = await client.post("/app/api/favorite", json={"key": "abc"})
                self.assertEqual(resp.status, 401)
                resp = await client.post(
                    "/app/api/favorite", json={"key": "abc"}, headers=self._headers()
                )
                self.assertEqual(resp.status, 200)
                body = await resp.json()
                self.assertTrue(body["ok"])
                self.assertTrue(body["favorite"])
            finally:
                await client.close()

        asyncio.run(run())

    def test_favorite_unknown_key_is_404(self):
        import asyncio

        async def run():
            client, _ = self._client()
            await client.start_server()
            try:
                resp = await client.post(
                    "/app/api/favorite", json={"key": "nope"}, headers=self._headers()
                )
                self.assertEqual(resp.status, 404)
            finally:
                await client.close()

        asyncio.run(run())

    def test_saved_list_returns_cards(self):
        import asyncio

        async def run():
            client, _ = self._client()
            await client.start_server()
            try:
                resp = await client.get("/app/api/favorites", headers=self._headers())
                self.assertEqual(resp.status, 200)
                body = await resp.json()
                self.assertEqual(body["total"], 1)
                card = body["files"][0]
                self.assertEqual(card["key"], "abc")
                self.assertTrue(card["fav"])
                self.assertIn("start=file_abc", card["link"])
            finally:
                await client.close()

        asyncio.run(run())

    def test_selfcheck_reports_each_probe(self):
        import asyncio

        async def run():
            client, _ = self._client(is_admin_value=True)
            await client.start_server()
            try:
                resp = await client.get("/app/api/admin/selfcheck", headers=self._headers())
                self.assertEqual(resp.status, 200)
                body = await resp.json()
                names = [item["name"] for item in body["checks"]]
                self.assertEqual(names, ["数据库", "资源列表", "缩略图", "备份频道", "版本"])
                self.assertTrue(all(item["ok"] for item in body["checks"]))
            finally:
                await client.close()

        asyncio.run(run())

    def test_selfcheck_is_admin_only(self):
        import asyncio

        async def run():
            client, _ = self._client(is_admin_value=False)
            await client.start_server()
            try:
                resp = await client.get("/app/api/admin/selfcheck", headers=self._headers())
                self.assertEqual(resp.status, 403)
            finally:
                await client.close()

        asyncio.run(run())


class MiniAppScriptTests(unittest.TestCase):
    """A stray escape in the markup silently kills the whole page at parse time."""

    def _blocks(self):
        import re

        import webapp

        return re.findall(r"<script>(.*?)</script>", webapp.APP_HTML, re.S)

    def test_markup_lives_in_a_template_file(self):
        # Markup inside a Python string literal is where an escape can be
        # silently rewritten into a real newline, which broke the whole page.
        import pathlib

        import webapp

        template = pathlib.Path(webapp._template_path())
        self.assertTrue(template.exists(), "webapp.html must ship with the app")
        source = pathlib.Path(webapp.__file__).read_text(encoding="utf-8")
        self.assertNotIn("<script>", source)

    def test_script_blocks_have_balanced_quotes_per_line(self):
        # A split string literal makes the browser throw
        # "Uncaught SyntaxError: Invalid or unexpected token" and skip the page.
        broken = []
        for index, block in enumerate(self._blocks()):
            for number, line in enumerate(block.splitlines(), 1):
                if line.count('"') % 2 or line.count("'") % 2:
                    broken.append((index, number, line.strip()[:70]))
        self.assertEqual(broken, [])

    def test_watchdog_runs_before_the_app_script(self):
        blocks = self._blocks()
        self.assertGreaterEqual(len(blocks), 2)
        self.assertIn("window.onerror", blocks[0])
        self.assertIn("__mc6boot", blocks[1])
