"""Telegram Mini App (WebApp) front-end for the resource catalog.

The page is served from the same aiohttp application as the public catalog,
so a single Cloudflare Tunnel / reverse proxy exposes both. Telegram signs
`initData` with the bot token, which lets the API tell a real Telegram user
from an anonymous web visitor without any extra login.
"""

import asyncio
import hashlib
import hmac
import json
import logging
import time
from pathlib import Path
from urllib.parse import parse_qsl, quote

from aiohttp import web

import build_info

PAGE_SIZE = 30
# Telegram re-signs init data on every launch; anything older than a day is
# treated as a replayed payload.
INIT_DATA_MAX_AGE = 86400
_log = logging.getLogger("member-cloud.webapp")

RATE_LIMIT_WINDOW = 60
RATE_LIMIT_MAX = 120
# The Mini App reaches us through Funnel/Docker NAT, so request.remote is the
# same gateway for everybody. A per-IP cap therefore throttles the whole user
# base at once, hence the generous IP ceiling plus a per-user bucket below.
RATE_LIMIT_IP_MAX = 600
RATE_LIMIT_THUMB_MAX = 1200
RATE_LIMIT_BUCKETS_MAX = 5000
SLOW_REQUEST_SECONDS = 1.0
MEMBERSHIP_TIMEOUT = 4.0
# Self-check probes talk to Telegram, so they need room but must not hang.
SELFCHECK_THUMB_TIMEOUT = 12.0
# One screenful is plenty: the list is a shortlist, not a second catalog.
FAVORITES_PAGE = 60
SELFCHECK_BACKUP_TIMEOUT = 20.0
_rate_buckets = {}


def _hmac_hex(key: bytes, message: str) -> str:
    return hmac.new(key, message.encode("utf-8"), hashlib.sha256).hexdigest()


def _check_string(fields) -> str:
    return "\n".join(f"{key}={fields[key]}" for key in sorted(fields))


def verify_init_data(init_data, bot_token, now=None):
    """Validate Telegram WebApp initData and return the signed user payload.

    Implements the documented HMAC-SHA256 scheme: the secret is
    HMAC("WebAppData", bot_token), and the hash covers every field except
    `hash`. Telegram also sends a `signature` field for third-party Ed25519
    checks; some clients include it in the HMAC input and some do not, so
    both arrangements are accepted before giving up.
    """
    if not init_data or not bot_token:
        return None
    try:
        fields = dict(parse_qsl(str(init_data), keep_blank_values=True, strict_parsing=False))
    except (TypeError, ValueError):
        return None
    received_hash = str(fields.pop("hash", "") or "").lower()
    if not received_hash:
        return None
    secret = hmac.new(b"WebAppData", str(bot_token).encode("utf-8"), hashlib.sha256).digest()

    candidates = [dict(fields)]
    if "signature" in fields:
        without_signature = dict(fields)
        without_signature.pop("signature", None)
        candidates.append(without_signature)

    matched = None
    for candidate in candidates:
        if hmac.compare_digest(_hmac_hex(secret, _check_string(candidate)), received_hash):
            matched = candidate
            break
    if matched is None:
        return None

    try:
        auth_date = int(matched.get("auth_date", "0") or 0)
    except (TypeError, ValueError):
        return None
    current = time.time() if now is None else float(now)
    if not auth_date or abs(current - auth_date) > INIT_DATA_MAX_AGE:
        return None

    user = None
    raw_user = matched.get("user")
    if raw_user:
        try:
            parsed = json.loads(raw_user)
        except (TypeError, ValueError):
            parsed = None
        if isinstance(parsed, dict) and parsed.get("id"):
            user = parsed
    if user is None:
        return None
    return {"user": user, "auth_date": auth_date, "raw": matched}


def thumb_signature(file_key, bot_token):
    """Short HMAC so <img> tags can load thumbs without leaking initData."""
    return hmac.new(
        str(bot_token).encode("utf-8"), str(file_key).encode("utf-8"), hashlib.sha256
    ).hexdigest()[:32]


def _rate_limited(client_ip, now, limit=RATE_LIMIT_MAX):
    bucket = _rate_buckets.get(client_ip)
    if not bucket or now - bucket[0] >= RATE_LIMIT_WINDOW:
        if len(_rate_buckets) >= RATE_LIMIT_BUCKETS_MAX:
            for address, entry in list(_rate_buckets.items()):
                if now - entry[0] >= RATE_LIMIT_WINDOW:
                    _rate_buckets.pop(address, None)
        _rate_buckets[client_ip] = (now, 1)
        return None
    if bucket[1] >= limit:
        return max(1, int(RATE_LIMIT_WINDOW - (now - bucket[0])))
    _rate_buckets[client_ip] = (bucket[0], bucket[1] + 1)
    return None


_TEMPLATE_NAME = "webapp.html"
_template_cache = {"text": None, "mtime": 0.0}


def _template_path():
    return Path(__file__).with_name(_TEMPLATE_NAME)


def render_page():
    """Serve the markup straight from webapp.html.

    It used to live in a Python string literal, where a stray escape inside the
    JavaScript was silently turned into a real newline and killed the whole
    page at parse time. Reading the file keeps the script byte for byte, and
    the mtime check means an edited template takes effect without a restart.
    """
    path = _template_path()
    try:
        stamp = path.stat().st_mtime
    except OSError:
        raise RuntimeError("Mini App template is missing: %s" % path)
    if _template_cache["text"] is None or stamp != _template_cache["mtime"]:
        _template_cache["text"] = path.read_text(encoding="utf-8")
        _template_cache["mtime"] = stamp
    return _template_cache["text"]


APP_HTML = render_page()


def create_webapp_routes(database, bot_token, username_provider, membership_provider=None, thumb_provider=None, admin_provider=None, backup_probe=None):
    """Return (path, handler) pairs to attach to the catalog aiohttp app."""

    async def page_handler(request):
        try:
            markup = render_page()
        except RuntimeError as exc:
            _log.error("Mini App template unavailable: %s", exc)
            return web.Response(
                text="<!doctype html><meta charset='utf-8'>"
                     "<p style='font:16px system-ui;padding:24px'>页面模板缺失，请联系管理员。</p>",
                content_type="text/html",
                charset="utf-8",
                status=500,
            )
        return web.Response(
            text=markup,
            content_type="text/html",
            charset="utf-8",
            headers={"Cache-Control": "no-store"},
        )

    async def _is_admin(verified):
        if admin_provider is None:
            return False
        try:
            result = admin_provider(int(verified["user"].get("id") or 0))
            if hasattr(result, "__await__"):
                result = await result
            return bool(result)
        except Exception:
            return False

    async def admin_api(request):
        retry_after = _rate_limited(request.remote or "unknown", time.monotonic(), RATE_LIMIT_IP_MAX)
        if retry_after:
            return _too_many(retry_after)
        verified = verify_init_data(
            request.headers.get("X-Telegram-Init-Data") or request.query.get("init_data"),
            bot_token,
        )
        if verified is None:
            return web.json_response({"ok": False, "error": "请在 Telegram 内打开"}, status=401)
        retry_after = _rate_limited("u:%s" % verified["user"].get("id"), time.monotonic())
        if retry_after:
            return _too_many(retry_after)
        if not await _is_admin(verified):
            return web.json_response({"ok": False, "error": "仅管理员可用"}, status=403)

        stats = await database.stats()
        try:
            activity = await database.activity_stats()
        except Exception:
            activity = {"day": 0, "week": 0}
        rows = await database.list_categories()
        admin_categories = []
        for item in rows or []:
            admin_categories.append({
                "name": item["category"],
                "count": int(item["file_count"] or 0),
                "description": str(item["description"] or ""),
                "share_key": str(item["share_key"] or ""),
            })
        return web.json_response(
            {
                "ok": True,
                "users": int(stats[0] or 0),
                "files": int(stats[1] or 0),
                "active_day": int(activity.get("day") or 0),
                "active_week": int(activity.get("week") or 0),
                "version": build_info.version(),
                "categories": admin_categories,
            },
            headers={"Cache-Control": "no-store"},
        )

    async def admin_category_api(request):
        verified = verify_init_data(
            request.headers.get("X-Telegram-Init-Data") or request.query.get("init_data"),
            bot_token,
        )
        if verified is None:
            return web.json_response({"ok": False, "error": "请在 Telegram 内打开"}, status=401)
        if not await _is_admin(verified):
            return web.json_response({"ok": False, "error": "仅管理员可用"}, status=403)
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        name = str(payload.get("name") or "").strip()[:120]
        description = str(payload.get("description") or "").strip()[:1000]
        if not name:
            return web.json_response({"ok": False, "error": "缺少目录名"}, status=400)
        try:
            updated = await database.set_category_description(name, description)
        except Exception:
            return web.json_response({"ok": False, "error": "保存失败，稍后再试"}, status=500)
        if not updated:
            return web.json_response({"ok": False, "error": "目录不存在或已被删除"}, status=404)
        return web.json_response({"ok": True, "name": name, "description": description})

    def _too_many(retry_after):
        return web.json_response(
            {"ok": False, "error": "请求过于频繁，请稍后再试"},
            status=429,
            headers={"Retry-After": str(retry_after), "Cache-Control": "no-store"},
        )

    async def admin_category_rename_api(request):
        verified = verify_init_data(
            request.headers.get("X-Telegram-Init-Data") or request.query.get("init_data"),
            bot_token,
        )
        if verified is None:
            return web.json_response({"ok": False, "error": "请在 Telegram 内打开"}, status=401)
        if not await _is_admin(verified):
            return web.json_response({"ok": False, "error": "仅管理员可用"}, status=403)
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        old_name = str(payload.get("name") or "").strip()[:120]
        new_name = str(payload.get("new_name") or "").strip()[:120]
        if not old_name or not new_name:
            return web.json_response({"ok": False, "error": "目录名不能为空"}, status=400)
        if old_name == new_name:
            return web.json_response({"ok": True, "name": new_name})
        try:
            renamed = await database.rename_category(old_name, new_name)
        except Exception:
            return web.json_response({"ok": False, "error": "改名失败，可能重名"}, status=500)
        if not renamed:
            return web.json_response({"ok": False, "error": "改名失败，可能已存在同名目录"}, status=409)
        return web.json_response({"ok": True, "name": new_name})

    async def admin_category_delete_api(request):
        verified = verify_init_data(
            request.headers.get("X-Telegram-Init-Data") or request.query.get("init_data"),
            bot_token,
        )
        if verified is None:
            return web.json_response({"ok": False, "error": "请在 Telegram 内打开"}, status=401)
        if not await _is_admin(verified):
            return web.json_response({"ok": False, "error": "仅管理员可用"}, status=403)
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        name = str(payload.get("name") or "").strip()[:120]
        if not name:
            return web.json_response({"ok": False, "error": "缺少目录名"}, status=400)
        # Only empty folders may be removed here: deleting a folder that still
        # holds resources would orphan files with no way back from the phone.
        try:
            remaining = await database.count_category_files(name)
        except Exception:
            return web.json_response({"ok": False, "error": "读取目录失败"}, status=500)
        if remaining:
            return web.json_response(
                {"ok": False, "error": "目录里还有 %s 项资源，请先清空" % remaining},
                status=409,
            )
        try:
            removed = await database.delete_empty_category(name)
        except Exception:
            return web.json_response({"ok": False, "error": "删除失败"}, status=500)
        if not removed:
            return web.json_response({"ok": False, "error": "删除失败，目录可能已不存在"}, status=404)
        return web.json_response({"ok": True})

    async def admin_backup_check_api(request):
        verified = verify_init_data(
            request.headers.get("X-Telegram-Init-Data") or request.query.get("init_data"),
            bot_token,
        )
        if verified is None:
            return web.json_response({"ok": False, "error": "请在 Telegram 内打开"}, status=401)
        if not await _is_admin(verified):
            return web.json_response({"ok": False, "error": "仅管理员可用"}, status=403)
        try:
            summary = await database.backup_integrity_summary()
        except Exception:
            return web.json_response({"ok": False, "error": "读取统计失败"}, status=500)
        samples = []
        if backup_probe is not None:
            try:
                rows = await database.sample_files_for_probe(8)
            except Exception:
                rows = []
            for row in rows:
                try:
                    state = backup_probe(row["key"])
                    if hasattr(state, "__await__"):
                        state = await state
                except Exception:
                    state = "error"
                samples.append({"name": row["name"], "state": str(state)})
        checked = len(samples)
        healthy = sum(1 for item in samples if item["state"] == "ok")
        return web.json_response(
            {
                "ok": True,
                "total": summary["total"],
                "missing_backup": summary["missing_backup"],
                "missing_primary": summary["missing_primary"],
                "latest": summary["latest"],
                "checked": checked,
                "healthy": healthy,
                "samples": samples,
            },
            headers={"Cache-Control": "no-store"},
        )

    async def catalog_api(request):
        started = time.monotonic()
        retry_after = _rate_limited(request.remote or "unknown", time.monotonic(), RATE_LIMIT_IP_MAX)
        if retry_after:
            return _too_many(retry_after)

        verified = verify_init_data(
            request.headers.get("X-Telegram-Init-Data") or request.query.get("init_data"),
            bot_token,
        )
        if verified is None:
            return web.json_response(
                {"ok": False, "error": "请在 Telegram 内打开"},
                status=401,
                headers={"Cache-Control": "no-store"},
            )
        retry_after = _rate_limited(
            "u:%s" % verified["user"].get("id"), time.monotonic()
        )
        if retry_after:
            return _too_many(retry_after)

        query = (request.query.get("q") or "").strip()[:100]
        category = (request.query.get("category") or "").strip()[:40]
        try:
            page = max(1, int(request.query.get("page", "1")))
        except (TypeError, ValueError):
            page = 1

        username = username_provider()
        if not username:
            return web.json_response({"ok": False, "error": "机器人尚未完成启动"}, status=503)

        try:
            rows, categories, total = await database.public_catalog(
                query=query, category=category,
                limit=PAGE_SIZE, offset=(page - 1) * PAGE_SIZE,
            )
        except Exception as exc:
            _log.exception("Catalog query failed: q=%r category=%r", query, category)
            return web.json_response(
                {"ok": False, "error": "读取资源库失败（%s）" % type(exc).__name__},
                status=500,
                headers={"Cache-Control": "no-store"},
            )
        pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
        if page > pages:
            page = pages
            rows, categories, total = await database.public_catalog(
                query=query, category=category,
                limit=PAGE_SIZE, offset=(page - 1) * PAGE_SIZE,
            )

        descriptions = {}
        share_keys = {}
        try:
            summaries = await database.list_categories()
        except Exception:
            summaries = []
        for item in summaries or []:
            try:
                name = str(item["category"])
                descriptions[name] = str(item["description"] or "")
                share_keys[name] = str(item["share_key"] or "")
            except (KeyError, TypeError):
                continue

        user = verified["user"]
        tier = None
        if membership_provider is not None:
            try:
                tier = membership_provider(int(user.get("id") or 0))
                if hasattr(tier, "__await__"):
                    # A Telegram round trip must never hold the whole page
                    # hostage: if it stalls, render the catalog unverified and
                    # let the per-file claim route do the authoritative check.
                    tier = await asyncio.wait_for(tier, timeout=MEMBERSHIP_TIMEOUT)
            except asyncio.TimeoutError:
                _log.warning("Membership lookup timed out; rendering unverified catalog")
                tier = None
            except Exception:
                tier = None

        user_id = int(user.get("id") or 0)
        claimed_keys = set()
        try:
            page_keys = [str(row["file_key"]) for row in rows]
            if page_keys:
                claimed_keys = await database.get_user_history_keys(user_id, page_keys)
        except Exception:
            claimed_keys = set()
        favorite_keys = set()
        try:
            page_keys = [str(row["file_key"]) for row in rows]
            if page_keys:
                favorite_keys = await database.get_user_favorite_keys(user_id, page_keys)
        except Exception:
            favorite_keys = set()

        files = []
        for row in rows:
            try:
                key = row["file_key"]
            except (KeyError, TypeError):
                continue
            thumb_url = ""
            if thumb_provider is not None:
                thumb_url = (
                    "/app/thumb?key=" + quote(str(key), safe="")
                    + "&s=" + thumb_signature(key, bot_token)
                )
            files.append({
                "key": str(key),
                "name": row["file_name"],
                "category": row["category"] or "未分类",
                "media_type": row["media_type"],
                "date": str(row["created_at"] or "")[:10],
                "album_size": int(row["album_size"] or 1),
                "link": f"https://t.me/{username}?start=file_{key}",
                "thumb": thumb_url,
                "claimed": str(key) in claimed_keys,
                "fav": str(key) in favorite_keys,
            })

        categories_payload = []
        for name in categories or []:
            count = 0
            for item in summaries or []:
                try:
                    if str(item["category"]) == str(name):
                        count = int(item["file_count"] or 0)
                        break
                except (KeyError, TypeError):
                    continue
            categories_payload.append({
                "name": name,
                "count": count,
                "description": descriptions.get(str(name), ""),
                "share_key": share_keys.get(str(name), ""),
            })

        elapsed = time.monotonic() - started
        if elapsed > SLOW_REQUEST_SECONDS:
            _log.warning(
                "Slow catalog query: %.2fs q=%r category=%r rows=%s total=%s",
                elapsed, query, category, len(files), total,
            )
        try:
            favorites_total = await database.count_favorites(user_id)
        except Exception:
            favorites_total = 0
        return web.json_response(
            {
                "ok": True,
                "user": {
                    "id": user.get("id"),
                    "name": user.get("first_name") or user.get("username") or "",
                    "username": user.get("username") or "",
                },
                "tier": tier or "",
                "member": bool(tier),
                "bot": f"https://t.me/{username}",
                "admin": await _is_admin(verified),
                "total": total,
                "claimed_total": await database.count_user_history(user_id, category),
                "favorites_total": favorites_total,
                "page": page,
                "pages": pages,
                "categories": categories_payload,
                "files": files,
            },
            headers={"Cache-Control": "no-store"},
        )

    async def _verified_or_error(request):
        """Return (verified, error_response) so handlers share one gate."""
        retry_after = _rate_limited(request.remote or "unknown", time.monotonic(), RATE_LIMIT_IP_MAX)
        if retry_after:
            return None, _too_many(retry_after)
        verified = verify_init_data(
            request.headers.get("X-Telegram-Init-Data") or request.query.get("init_data"),
            bot_token,
        )
        if verified is None:
            return None, web.json_response(
                {"ok": False, "error": "请在 Telegram 内打开"}, status=401
            )
        retry_after = _rate_limited("u:%s" % verified["user"].get("id"), time.monotonic())
        if retry_after:
            return None, _too_many(retry_after)
        return verified, None

    async def _file_payload(rows, user_id, username):
        """Build the card payload shared by the catalog and the saved list."""
        if not rows:
            return []
        keys = []
        for row in rows:
            try:
                keys.append(str(row["file_key"]))
            except (KeyError, TypeError):
                continue
        claimed = set()
        favorites = set()
        try:
            claimed = await database.get_user_history_keys(user_id, keys)
        except Exception:
            claimed = set()
        try:
            favorites = await database.get_user_favorite_keys(user_id, keys)
        except Exception:
            favorites = set()
        payload = []
        for row in rows:
            try:
                key = str(row["file_key"])
            except (KeyError, TypeError):
                continue
            thumb_url = ""
            if thumb_provider is not None:
                thumb_url = (
                    "/app/thumb?key=" + quote(key, safe="")
                    + "&s=" + thumb_signature(key, bot_token)
                )
            try:
                album_size = int(row["album_size"] or 1)
            except (KeyError, IndexError, TypeError):
                album_size = 1
            payload.append({
                "key": key,
                "name": row["file_name"],
                "category": row["category"] or "未分类",
                "media_type": row["media_type"],
                "date": str(row["created_at"] or "")[:10],
                "album_size": album_size,
                "link": f"https://t.me/{username}?start=file_{key}",
                "thumb": thumb_url,
                "claimed": key in claimed,
                "fav": key in favorites,
            })
        return payload

    async def favorite_api(request):
        verified, error = await _verified_or_error(request)
        if error is not None:
            return error
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        key = str(payload.get("key") or "").strip()[:200]
        if not key:
            return web.json_response({"ok": False, "error": "缺少资源标识"}, status=400)
        user_id = int(verified["user"].get("id") or 0)
        try:
            exists = await database.get_file(key)
        except Exception:
            return web.json_response({"ok": False, "error": "读取资源失败"}, status=500)
        if not exists:
            return web.json_response({"ok": False, "error": "资源不存在或已下架"}, status=404)
        try:
            favorite = await database.toggle_favorite(user_id, key)
        except Exception:
            _log.exception("Favorite toggle failed: user=%s key=%r", user_id, key)
            return web.json_response({"ok": False, "error": "保存失败，稍后再试"}, status=500)
        try:
            total = await database.count_favorites(user_id)
        except Exception:
            total = 0
        return web.json_response({"ok": True, "favorite": bool(favorite), "total": total})

    async def favorites_api(request):
        verified, error = await _verified_or_error(request)
        if error is not None:
            return error
        username = username_provider()
        if not username:
            return web.json_response({"ok": False, "error": "机器人尚未完成启动"}, status=503)
        user_id = int(verified["user"].get("id") or 0)
        try:
            rows = await database.list_favorite_files(user_id, limit=FAVORITES_PAGE)
        except Exception:
            _log.exception("Favorite list failed: user=%s", user_id)
            return web.json_response({"ok": False, "error": "读取收藏失败"}, status=500)
        files = await _file_payload(rows, user_id, username)
        try:
            total = await database.count_favorites(user_id)
        except Exception:
            total = len(files)
        return web.json_response(
            {
                "ok": True,
                "total": total,
                "shown": len(files),
                "limit": FAVORITES_PAGE,
                "files": files,
            },
            headers={"Cache-Control": "no-store"},
        )

    async def admin_selfcheck_api(request):
        """One button that answers "is this the backend or the phone?"."""
        verified, error = await _verified_or_error(request)
        if error is not None:
            return error
        if not await _is_admin(verified):
            return web.json_response({"ok": False, "error": "仅管理员可用"}, status=403)

        checks = []

        detail = ""
        ok = False
        try:
            ok = bool(await database.ping())
            stats = await database.stats()
            detail = "%s 位用户 · %s 个文件" % (int(stats[0] or 0), int(stats[1] or 0))
        except Exception as exc:
            detail = "异常 %s" % type(exc).__name__
        checks.append({"name": "数据库", "ok": ok, "detail": detail})

        detail = ""
        ok = False
        try:
            rows, categories, total = await database.public_catalog(limit=1, offset=0)
            ok = True
            detail = "%s 个目录 · %s 个文件" % (len(categories or []), int(total or 0))
        except Exception as exc:
            detail = "异常 %s" % type(exc).__name__
        checks.append({"name": "资源列表", "ok": ok, "detail": detail})

        sample_key = ""
        try:
            sample = await database.sample_files_for_probe(1)
            if sample:
                sample_key = str(sample[0]["key"])
        except Exception:
            sample_key = ""

        detail = "没有可抽样的文件"
        ok = False
        if sample_key and thumb_provider is not None:
            try:
                result = thumb_provider(sample_key)
                if hasattr(result, "__await__"):
                    result = await asyncio.wait_for(result, timeout=SELFCHECK_THUMB_TIMEOUT)
                if isinstance(result, (bytes, bytearray)):
                    ok = bool(result)
                    detail = "首张预览 %d KB" % (len(result) // 1024 or 1)
                elif result:
                    ok = True
                    detail = "首张预览已生成"
                else:
                    detail = "首张预览为空（该文件可能没有图片）"
            except asyncio.TimeoutError:
                detail = "生成超过 %d 秒" % SELFCHECK_THUMB_TIMEOUT
            except Exception as exc:
                detail = "异常 %s" % type(exc).__name__
        elif thumb_provider is None:
            detail = "未启用缩略图"
        checks.append({"name": "缩略图", "ok": ok, "detail": detail})

        detail = "未启用备份探测"
        ok = False
        if backup_probe is not None and sample_key:
            try:
                state = backup_probe(sample_key)
                if hasattr(state, "__await__"):
                    state = await asyncio.wait_for(state, timeout=SELFCHECK_BACKUP_TIMEOUT)
                ok = str(state) == "ok"
                detail = "备份可取回" if ok else ("备份状态 %s" % state)
            except asyncio.TimeoutError:
                detail = "取回超过 %d 秒" % SELFCHECK_BACKUP_TIMEOUT
            except Exception as exc:
                detail = "异常 %s" % type(exc).__name__
        checks.append({"name": "备份频道", "ok": ok, "detail": detail})

        checks.append({
            "name": "版本",
            "ok": True,
            "detail": "%s · 已运行 %s" % (build_info.version(), build_info.uptime_text()),
        })
        return web.json_response(
            {
                "ok": True,
                "version": build_info.version(),
                "uptime": build_info.uptime_seconds(),
                "checks": checks,
            },
            headers={"Cache-Control": "no-store"},
        )

    async def thumb_handler(request):
        if thumb_provider is None:
            raise web.HTTPNotFound()
        key = (request.query.get("key") or "").strip()
        signature = request.query.get("s") or ""
        if not key or not hmac.compare_digest(signature, thumb_signature(key, bot_token)):
            raise web.HTTPForbidden()
        retry_after = _rate_limited(
            request.remote or "unknown", time.monotonic(), RATE_LIMIT_THUMB_MAX
        )
        if retry_after:
            raise web.HTTPTooManyRequests(headers={"Retry-After": str(retry_after)})
        result = thumb_provider(key)
        if hasattr(result, "__await__"):
            result = await result
        if not result:
            raise web.HTTPNotFound()
        headers = {"Cache-Control": "public, max-age=604800, immutable"}
        if isinstance(result, (bytes, bytearray)):
            return web.Response(body=bytes(result), content_type="image/jpeg", headers=headers)
        try:
            return web.FileResponse(str(result), headers=headers)
        except (FileNotFoundError, ValueError):
            raise web.HTTPNotFound()

    return [
        ("/app", page_handler, "GET"),
        ("/app/api/catalog", catalog_api, "GET"),
        ("/app/thumb", thumb_handler, "GET"),
        ("/app/api/admin", admin_api, "GET"),
        ("/app/api/admin/category", admin_category_api, "POST"),
        ("/app/api/admin/category/rename", admin_category_rename_api, "POST"),
        ("/app/api/admin/category/delete", admin_category_delete_api, "POST"),
        ("/app/api/admin/backup", admin_backup_check_api, "GET"),
        ("/app/api/admin/selfcheck", admin_selfcheck_api, "GET"),
        ("/app/api/favorite", favorite_api, "POST"),
        ("/app/api/favorites", favorites_api, "GET"),
    ]


def register_webapp(app, database, bot_token, username_provider, membership_provider=None, thumb_provider=None, admin_provider=None, backup_probe=None):
    for path, handler, method in create_webapp_routes(
        database, bot_token, username_provider, membership_provider, thumb_provider, admin_provider, backup_probe
    ):
        if method == "POST":
            app.router.add_post(path, handler)
        else:
            app.router.add_get(path, handler)
    return app
