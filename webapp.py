"""Telegram Mini App (WebApp) front-end for the resource catalog.

The page is served from the same aiohttp application as the public catalog,
so a single Cloudflare Tunnel / reverse proxy exposes both. Telegram signs
`initData` with the bot token, which lets the API tell a real Telegram user
from an anonymous web visitor without any extra login.
"""

import hashlib
import hmac
import json
import time
from urllib.parse import parse_qsl

from aiohttp import web

PAGE_SIZE = 30
# Telegram re-signs init data on every launch; anything older than a day is
# treated as a replayed payload.
INIT_DATA_MAX_AGE = 86400
RATE_LIMIT_WINDOW = 60
RATE_LIMIT_MAX = 120
RATE_LIMIT_BUCKETS_MAX = 2000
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


def _rate_limited(client_ip, now):
    bucket = _rate_buckets.get(client_ip)
    if not bucket or now - bucket[0] >= RATE_LIMIT_WINDOW:
        if len(_rate_buckets) >= RATE_LIMIT_BUCKETS_MAX:
            for address, entry in list(_rate_buckets.items()):
                if now - entry[0] >= RATE_LIMIT_WINDOW:
                    _rate_buckets.pop(address, None)
        _rate_buckets[client_ip] = (now, 1)
        return None
    if bucket[1] >= RATE_LIMIT_MAX:
        return max(1, int(RATE_LIMIT_WINDOW - (now - bucket[0])))
    _rate_buckets[client_ip] = (bucket[0], bucket[1] + 1)
    return None


APP_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover,user-scalable=no">
<meta name="robots" content="noindex,nofollow">
<title>会员资源库</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<style>
:root{--bg:#10151d;--panel:#192230;--panel2:#141c27;--muted:#93a3b6;--line:#27364a;--accent:#78aaff;--text:#edf3fa}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
body{margin:0;background:var(--bg);color:var(--text);font:15px/1.55 -apple-system,system-ui,"PingFang SC","Segoe UI",sans-serif}
header{position:sticky;top:0;z-index:9;padding:calc(env(safe-area-inset-top,0px) + 14px) 14px 10px;background:linear-gradient(180deg,rgba(16,21,29,.98),rgba(16,21,29,.86));backdrop-filter:blur(12px);border-bottom:1px solid var(--line)}
h1{font-size:18px;margin:0 0 2px}
.sub{color:var(--muted);font-size:12px}
.searchbar{display:flex;gap:8px;margin-top:12px}
input{flex:1;min-width:0;padding:11px 13px;border-radius:12px;border:1px solid var(--line);background:var(--panel2);color:var(--text);font:inherit;outline:none}
input:focus{border-color:#3a5a83}
.chips{display:flex;gap:8px;overflow-x:auto;padding:10px 14px;scrollbar-width:none}
.chips::-webkit-scrollbar{display:none}
.chip{flex:0 0 auto;padding:7px 13px;border-radius:999px;border:1px solid var(--line);background:var(--panel2);color:var(--muted);font-size:13px;white-space:nowrap}
.chip.on{background:#234a7a;border-color:#3d6ba3;color:#e8f1ff}
main{padding:0 14px calc(24px + env(safe-area-inset-bottom,0px))}
.count{color:var(--muted);font-size:12px;margin:2px 2px 10px}
.card{display:block;width:100%;text-align:left;padding:13px 14px;margin-bottom:10px;border-radius:14px;border:1px solid var(--line);background:var(--panel);color:inherit;font:inherit}
.card:active{background:#1d2837}
.card .meta{display:flex;justify-content:space-between;gap:8px;color:var(--muted);font-size:11px}
.card .name{margin:7px 0 9px;font-size:14px;overflow-wrap:anywhere}
.card .go{color:var(--accent);font-size:12px;font-weight:600}
.more{width:100%;padding:12px;margin:6px 0 20px;border-radius:12px;border:1px solid var(--line);background:var(--panel2);color:var(--text)}
.empty{padding:40px 14px;text-align:center;color:var(--muted);border:1px dashed var(--line);border-radius:14px}
.deny{padding:26px 18px;text-align:center;color:#ffb4b4;background:#33202a;border:1px solid #5c2f3f;border-radius:14px;line-height:1.7}
footer{margin-top:6px;text-align:center;color:var(--muted);font-size:11px}
.hint{margin:8px 2px 14px;padding:10px 12px;border-radius:11px;border:1px solid #344b69;background:#17263a;color:#cfe1ff;font-size:12px}
</style>
</head>
<body>
<header>
<h1>会员资源库</h1>
<div class="sub" id="who">正在验证 Telegram 身份…</div>
<div class="searchbar"><input id="q" type="search" placeholder="搜索文件名 / 分类" autocomplete="off"></div>
</header>
<div class="chips" id="chips"></div>
<main>
<div class="hint">点开卡片会在机器人里直接发送资源，权限与会员群一致。</div>
<div class="count" id="count"></div>
<div id="list"></div>
<footer>资源存放于 Telegram 私有频道</footer>
</main>
<script>
const tg = window.Telegram && window.Telegram.WebApp;
const initData = tg ? tg.initData : "";
let state = {q:"", category:"", page:1, pages:1, loading:false};
const listEl = document.getElementById("list");
const countEl = document.getElementById("count");
const chipsEl = document.getElementById("chips");
if (tg) { tg.expand(); tg.setHeaderColor("#10151d"); tg.setBackgroundColor("#10151d"); try{ tg.enableClosingConfirmation(); }catch(e){} }

function paintTheme(){
  if(!tg || !tg.themeParams) return;
  const bg = tg.themeParams.bg_color;
  if(bg){ document.documentElement.style.setProperty("--bg", bg); }
}
paintTheme();

function deny(text){
  listEl.innerHTML = '<div class="deny">'+text+'</div>';
  document.getElementById("who").textContent = "未通过验证";
}

async function api(params){
  const url = "/app/api/catalog?" + new URLSearchParams(params).toString();
  const r = await fetch(url, {headers:{"X-Telegram-Init-Data": initData}});
  const data = await r.json().catch(()=>({ok:false,error:"bad-json"}));
  if(!r.ok || !data.ok){ throw new Error(data.error || ("http-"+r.status)); }
  return data;
}

function renderChips(cats, active){
  let html = '<button class="chip '+(active?"":"on")+'" data-cat="">全部</button>';
  for(const c of cats){
    html += '<button class="chip '+(active===c.name?"on":"")+'" data-cat="'+esc(c.name)+'">'+esc(c.name)+' <small>'+c.count+'</small></button>';
  }
  chipsEl.innerHTML = html;
  chipsEl.querySelectorAll(".chip").forEach(el=>{
    el.addEventListener("click", ()=>{ state.category = el.dataset.cat; state.page = 1; load(true); });
  });
}

function esc(s){ return String(s==null?"":s).replace(/[&<>"']/g, c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }

function renderFiles(files, append){
  if(!files.length){ listEl.innerHTML = '<div class="empty">没有匹配的资源</div>'; return; }
  const html = files.map(f=>{
    const album = f.album_size>1 ? ' · 相册 '+f.album_size+' 项' : '';
    return '<button class="card" data-link="'+esc(f.link)+'">'
      + '<div class="meta"><span>'+esc(f.category||"未分类")+'</span><span>'+esc(f.media_type)+album+'</span></div>'
      + '<div class="name">'+esc(f.name)+'</div>'
      + '<div class="go">在机器人里领取 ↗</div></button>';
  }).join("");
  if(append){ listEl.insertAdjacentHTML("beforeend", html); } else { listEl.innerHTML = html; }
  listEl.querySelectorAll(".card").forEach(el=>{
    el.addEventListener("click", ()=>{ tg ? tg.openTelegramLink(el.dataset.link) : location.href = el.dataset.link; });
  });
}

async function load(reset){
  if(state.loading) return;
  state.loading = true;
  if(reset){ state.page = 1; listEl.innerHTML = ""; }
  try{
    const data = await api({q:state.q, category:state.category, page:state.page});
    document.getElementById("who").textContent = (data.user && (data.user.name||data.user.username) ? (data.user.name||data.user.username) : "会员") + (data.tier ? " · " + data.tier : " · 未开通会员");
    renderChips(data.categories||data.all_categories||[], state.category);
    renderFiles(data.files, state.page>1);
    countEl.textContent = "共 " + data.total + " 项资源 · 第 " + data.page + "/" + data.pages + " 页";
    state.pages = data.pages;
    const old = document.querySelector(".more");
    if(old) old.remove();
    if(data.page < data.pages){
      const btn = document.createElement("button");
      btn.className = "more"; btn.textContent = "加载更多";
      btn.addEventListener("click", ()=>{ state.page += 1; load(false); });
      listEl.appendChild(btn);
    }
    state.loading = false;
  }catch(err){
    state.loading = false;
    if(String(err.message||err).includes("401")) deny("请在 Telegram 里从机器人按钮打开这个页面（网页链接访问被拒绝）。");
    else listEl.innerHTML = '<div class="empty">加载失败：'+esc(err.message||err)+'</div>';
  }
}

document.getElementById("q").addEventListener("keydown", e=>{
  if(e.key==="Enter"){ state.q = e.target.value.trim(); load(true); }
});
document.getElementById("q").addEventListener("search", e=>{ state.q = e.target.value.trim(); load(true); });

if(!initData){ deny("请在机器人里点开「资源库」进入，直接访问网页无法验证身份。"); }
else load(true);
</script>
</body>
</html>"""


def create_webapp_routes(database, bot_token, username_provider, membership_provider=None):
    """Return (path, handler) pairs to attach to the catalog aiohttp app."""

    async def page_handler(request):
        return web.Response(
            text=APP_HTML,
            content_type="text/html",
            charset="utf-8",
            headers={"Cache-Control": "no-store"},
        )

    async def catalog_api(request):
        client = request.remote or "unknown"
        retry_after = _rate_limited(client, time.monotonic())
        if retry_after:
            return web.json_response(
                {"ok": False, "error": "请求过于频繁，请稍后再试"},
                status=429,
                headers={"Retry-After": str(retry_after), "Cache-Control": "no-store"},
            )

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

        query = (request.query.get("q") or "").strip()[:100]
        category = (request.query.get("category") or "").strip()[:40]
        try:
            page = max(1, int(request.query.get("page", "1")))
        except (TypeError, ValueError):
            page = 1

        username = username_provider()
        if not username:
            return web.json_response({"ok": False, "error": "机器人尚未完成启动"}, status=503)

        rows, categories, total = await database.public_catalog(
            query=query, category=category,
            limit=PAGE_SIZE, offset=(page - 1) * PAGE_SIZE,
        )
        pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
        if page > pages:
            page = pages
            rows, categories, total = await database.public_catalog(
                query=query, category=category,
                limit=PAGE_SIZE, offset=(page - 1) * PAGE_SIZE,
            )

        descriptions = {}
        try:
            summaries = await database.list_categories()
        except Exception:
            summaries = []
        for item in summaries or []:
            try:
                descriptions[str(item["category"])] = str(item["description"] or "")
            except (KeyError, TypeError):
                continue

        user = verified["user"]
        tier = None
        if membership_provider is not None:
            try:
                tier = membership_provider(int(user.get("id") or 0))
                if hasattr(tier, "__await__"):
                    tier = await tier
            except Exception:
                tier = None

        files = []
        for row in rows:
            try:
                key = row["file_key"]
            except (KeyError, TypeError):
                continue
            files.append({
                "name": row["file_name"],
                "category": row["category"] or "未分类",
                "media_type": row["media_type"],
                "date": str(row["created_at"] or "")[:10],
                "album_size": int(row["album_size"] or 1),
                "link": f"https://t.me/{username}?start=file_{key}",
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
            })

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
                "total": total,
                "page": page,
                "pages": pages,
                "categories": categories_payload,
                "files": files,
            },
            headers={"Cache-Control": "no-store"},
        )

    return [("/app", page_handler), ("/app/api/catalog", catalog_api)]


def register_webapp(app, database, bot_token, username_provider, membership_provider=None):
    for path, handler in create_webapp_routes(
        database, bot_token, username_provider, membership_provider
    ):
        app.router.add_get(path, handler)
    return app
