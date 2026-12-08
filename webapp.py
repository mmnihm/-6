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
from urllib.parse import parse_qsl, quote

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


def thumb_signature(file_key, bot_token):
    """Short HMAC so <img> tags can load thumbs without leaking initData."""
    return hmac.new(
        str(bot_token).encode("utf-8"), str(file_key).encode("utf-8"), hashlib.sha256
    ).hexdigest()[:32]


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
<meta name="color-scheme" content="dark light">
<title>会员资源库</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<style>
:root{--bg:#10151d;--panel:#18212e;--panel2:#141b25;--muted:#8fa0b4;--line:rgba(255,255,255,.10);--text:#edf3fa;--accent:#78aaff;--accent2:#4f7fd0;--soft:rgba(120,170,255,.12);--shadow:0 8px 24px rgba(0,0,0,.28)}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{margin:0;background:var(--bg);color:var(--text);font:15px/1.5 -apple-system,system-ui,"PingFang SC","Segoe UI",Roboto,sans-serif;overscroll-behavior-y:contain}
.wrap{max-width:720px;margin:0 auto}
header{position:sticky;top:0;z-index:20;padding:calc(env(safe-area-inset-top,0px) + 14px) 16px 12px;background:var(--bg);background:linear-gradient(180deg,var(--bg) 62%,color-mix(in srgb,var(--bg) 82%,transparent));backdrop-filter:blur(14px);border-bottom:1px solid var(--line)}
.brandrow{display:flex;align-items:center;justify-content:space-between;gap:10px}
.brand{display:flex;align-items:center;gap:9px;font-size:19px;font-weight:700;letter-spacing:.3px}
.mark{width:30px;height:30px;border-radius:9px;display:grid;place-items:center;background:linear-gradient(135deg,var(--accent),var(--accent2));color:#fff;font-size:15px;font-weight:800;box-shadow:0 6px 16px -6px var(--accent)}
.pill{flex:0 0 auto;padding:4px 11px;border-radius:999px;border:1px solid var(--line);background:var(--panel2);color:var(--muted);font-size:12px}
.pill.on{color:var(--text);border-color:color-mix(in srgb,var(--accent) 45%,transparent);background:var(--soft)}
.stats{display:flex;align-items:center;gap:8px;margin-top:8px;color:var(--muted);font-size:12px}
.stats b{color:var(--text);font-size:14px;font-weight:700;margin-right:2px}
.dot{width:3px;height:3px;border-radius:50%;background:var(--line)}
.search{margin-top:12px;display:flex;align-items:center;gap:8px;padding:0 12px;height:44px;border-radius:13px;border:1px solid var(--line);background:var(--panel2)}
.search svg{flex:0 0 auto;opacity:.6}
.search input{flex:1;min-width:0;border:0;background:transparent;color:var(--text);font:inherit;outline:none;height:100%}
.search input::placeholder{color:var(--muted)}
.clear{flex:0 0 auto;width:22px;height:22px;border-radius:50%;border:0;background:var(--panel);color:var(--muted);font-size:13px;line-height:1;display:none}
.clear.show{display:block}
.railwrap{padding:14px 0 4px}
.railtitle{display:flex;align-items:baseline;justify-content:space-between;padding:0 16px;margin-bottom:9px}
.railtitle h2{margin:0;font-size:14px;font-weight:600;letter-spacing:.2px}
.railtitle span{color:var(--muted);font-size:12px}
.rail{display:flex;gap:10px;overflow-x:auto;padding:2px 16px 10px;scroll-snap-type:x proximity;scrollbar-width:none}
.rail::-webkit-scrollbar{display:none}
.catcard{flex:0 0 156px;scroll-snap-align:start;text-align:left;padding:12px;border-radius:15px;border:1px solid var(--line);background:linear-gradient(160deg,var(--panel),var(--panel2));color:inherit;font:inherit;position:relative;overflow:hidden;min-height:96px}
.catcard:active{transform:scale(.975)}
.catcard .glow{position:absolute;inset:auto -30% -55% auto;width:130px;height:130px;border-radius:50%;background:radial-gradient(circle,var(--soft),transparent 68%)}
.catcard .nm{position:relative;font-size:14px;font-weight:650;line-height:1.35;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;min-height:38px}
.catcard .ct{position:relative;margin-top:8px;font-size:11px;color:var(--muted)}
.catcard .ds{position:relative;margin-top:4px;font-size:11px;color:var(--muted);line-height:1.4;display:-webkit-box;-webkit-line-clamp:1;-webkit-box-orient:vertical;overflow:hidden}
.catcard.all{background:linear-gradient(150deg,var(--accent),var(--accent2));color:#fff;border-color:transparent}
.catcard.all .ct,.catcard.all .ds{color:rgba(255,255,255,.86)}
.catcard.sel{border-color:color-mix(in srgb,var(--accent) 60%,transparent);box-shadow:0 0 0 1px color-mix(in srgb,var(--accent) 35%,transparent) inset,var(--shadow)}
main{padding:6px 16px calc(90px + env(safe-area-inset-bottom,0px))}
.sechead{display:flex;align-items:baseline;justify-content:space-between;margin:8px 2px 10px}
.sechead h2{margin:0;font-size:14px;font-weight:600}
.sechead .meta{color:var(--muted);font-size:12px}
#list{display:flex;flex-direction:column;gap:10px}
.file{display:flex;align-items:center;gap:13px;width:100%;padding:13px;border-radius:15px;border:1px solid var(--line);background:var(--panel);color:inherit;font:inherit;text-align:left;box-shadow:0 1px 0 rgba(255,255,255,.03) inset}
.file:active{transform:scale(.985);background:color-mix(in srgb,var(--panel) 82%,var(--accent) 6%)}
.ficon{position:relative;overflow:hidden;flex:0 0 46px;width:46px;height:46px;border-radius:13px;display:grid;place-items:center;font-size:21px;background:var(--panel2);border:1px solid var(--line)}
.thumb{position:absolute;inset:0;width:100%;height:100%;object-fit:cover;background:var(--panel2)}
.thumb+.emoji{opacity:0}
.fbody{flex:1;min-width:0}
.fname{font-size:14px;font-weight:600;line-height:1.4;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;overflow-wrap:anywhere}
.fmeta{display:flex;flex-wrap:wrap;gap:6px;margin-top:6px}
.tag{padding:2px 8px;border-radius:6px;background:var(--panel2);color:var(--muted);font-size:11px;max-width:100%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.tag.hl{color:var(--accent);background:var(--soft)}
.go{flex:0 0 auto;color:var(--muted);font-size:16px}
.more{width:100%;margin:14px 0 6px;padding:13px;border-radius:14px;border:1px dashed var(--line);background:var(--panel2);color:var(--text);font:inherit}
.more:disabled{opacity:.6}
.sk .ficon,.sk i{background:linear-gradient(90deg,var(--panel2) 25%,color-mix(in srgb,var(--panel2) 60%,var(--panel)) 37%,var(--panel2) 63%);background-size:400% 100%;animation:sh 1.3s ease-in-out infinite}
.sk i{display:block;height:11px;border-radius:6px;margin:6px 0}
.sk i.w70{width:70%}.sk i.w45{width:45%}
@keyframes sh{0%{background-position:100% 0}100%{background-position:0 0}}
.empty{margin-top:6px;padding:46px 18px;text-align:center;color:var(--muted);border:1px dashed var(--line);border-radius:16px;font-size:13px;line-height:1.9}
.empty b{display:block;color:var(--text);font-size:15px;margin-bottom:4px}
.deny{margin-top:6px;padding:26px 18px;border-radius:16px;border:1px solid #5c2f3f;background:#33202a;color:#ffc2c2;text-align:center;line-height:1.8;font-size:13px}
.deny b{display:block;font-size:15px;margin-bottom:6px;color:#ffd7d7}
#totop{position:fixed;right:16px;bottom:calc(20px + env(safe-area-inset-bottom,0px));width:44px;height:44px;border-radius:50%;border:1px solid var(--line);background:var(--panel);color:var(--text);font-size:17px;box-shadow:var(--shadow);opacity:0;pointer-events:none;transition:opacity .2s,transform .2s;transform:translateY(8px)}
#totop.show{opacity:1;pointer-events:auto;transform:none}
footer{text-align:center;color:var(--muted);font-size:11px;padding:6px 0 24px}
</style>
</head>
<body>
<div class="wrap">
<header>
  <div class="brandrow">
    <div class="brand"><span class="mark">库</span>会员资源库</div>
    <span class="pill" id="tier">验证中…</span>
  </div>
  <div class="stats">
    <span><b id="statcat">—</b>个目录</span><span class="dot"></span>
    <span><b id="statfile">—</b>项资源</span>
  </div>
  <div class="search">
    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="7"/><path d="M20 20l-3.5-3.5"/></svg>
    <input id="q" type="search" inputmode="search" placeholder="搜索文件名或分类" autocomplete="off" enterkeyhint="search">
    <button class="clear" id="clr" aria-label="清空">✕</button>
  </div>
</header>

<div class="railwrap" id="railwrap">
  <div class="railtitle"><h2>目录</h2><span id="catcount"></span></div>
  <div class="rail" id="rail"></div>
</div>

<main>
  <div class="sechead"><h2 id="sectitle">全部资源</h2><span class="meta" id="count"></span></div>
  <div id="list"></div>
  <footer>资源存放于 Telegram 私有频道</footer>
</main>
</div>
<button id="totop" aria-label="回到顶部">↑</button>
<script>
const tg = window.Telegram && window.Telegram.WebApp;
const initData = tg ? tg.initData : "";
const state = {q:"", cat:"", page:1, pages:1, loading:false, cats:[], total:0};
const $ = (id)=>document.getElementById(id);
const esc = (s)=>String(s==null?"":s).replace(/[&<>"']/g, c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const ICONS = {photo:"🖼",image:"🖼",video:"🎬",animation:"🎞",gif:"🎞",audio:"🎵",voice:"🎤",document:"📄",text:"📝"};

function isLight(hex){
  const m = /^#?([0-9a-f]{6})$/i.exec(String(hex||""));
  if(!m) return false;
  const n = parseInt(m[1],16);
  const r=n>>16,g=(n>>8)&255,b=n&255;
  return (0.299*r+0.587*g+0.114*b)/255 > 0.62;
}
function applyTheme(){
  const p = tg && tg.themeParams;
  if(!p) return;
  const root = document.documentElement.style;
  if(p.bg_color) root.setProperty("--bg", p.bg_color);
  if(p.secondary_bg_color) root.setProperty("--panel", p.secondary_bg_color);
  if(p.section_bg_color) root.setProperty("--panel2", p.section_bg_color);
  if(p.text_color) root.setProperty("--text", p.text_color);
  if(p.subtitle_text_color) root.setProperty("--muted", p.subtitle_text_color);
  else if(p.hint_color) root.setProperty("--muted", p.hint_color);
  const light = isLight(p.bg_color);
  root.setProperty("--line", light ? "rgba(0,0,0,.09)" : "rgba(255,255,255,.10)");
  root.setProperty("--soft", light ? "rgba(0,90,190,.10)" : "rgba(120,170,255,.13)");
  root.setProperty("--shadow", light ? "0 8px 22px rgba(16,24,40,.10)" : "0 8px 24px rgba(0,0,0,.30)");
  if(p.button_color) root.setProperty("--accent", p.button_color);
  if(p.link_color) root.setProperty("--accent2", p.link_color);
  syncHeaderColor();
}
function syncHeaderColor(){
  if(!tg || !tg.setHeaderColor) return;
  try{ const bg = getComputedStyle(document.body).backgroundColor; tg.setHeaderColor(bg); tg.setBackgroundColor(bg); }catch(e){}
}
function haptic(){
  try{ tg && tg.HapticFeedback && tg.HapticFeedback.impactOccurred("light"); }catch(e){}
}
if(tg){ tg.expand(); try{tg.disableVerticalSwipes && tg.disableVerticalSwipes();}catch(e){} try{tg.onEvent("themeChanged", applyTheme);}catch(e){} }
applyTheme();

function showSkeleton(){
  let h = "";
  for(let i=0;i<5;i++){
    h += '<div class="file sk"><div class="ficon"></div><div class="fbody"><i class="w70"></i><i class="w45"></i></div></div>';
  }
  $("list").innerHTML = h;
}
function showDeny(title, text){
  $("tier").textContent = "未验证";
  $("tier").className = "pill";
  $("list").innerHTML = '<div class="deny"><b>'+esc(title)+'</b>'+esc(text)+'</div>';
}
function renderRail(cats){
  state.cats = cats || [];
  $("catcount").textContent = state.cats.length ? state.cats.length + " 个" : "";
  const parts = ['<button class="catcard all '+(state.cat?"":"sel")+'" data-cat=""><span class="glow"></span><div class="nm">全部目录</div><div class="ct">'+esc(state.total||0)+' 项资源</div><div class="ds">点击浏览全部入库资源</div></button>'];
  for(const c of state.cats){
    const sel = state.cat && state.cat === c.name ? " sel" : "";
    parts.push('<button class="catcard'+sel+'" data-cat="'+esc(c.name)+'"><span class="glow"></span><div class="nm">'+esc(c.name)+'</div><div class="ct">'+esc(c.count||0)+' 项</div><div class="ds">'+esc(c.description||"暂无简介")+'</div></button>');
  }
  $("rail").innerHTML = parts.join("");
  $("rail").querySelectorAll(".catcard").forEach(el=>{
    el.addEventListener("click", ()=>{
      if((el.dataset.cat||"") === state.cat) return;
      haptic();
      state.cat = el.dataset.cat || "";
      state.page = 1;
      load(true);
      el.scrollIntoView({behavior:"smooth", inline:"center", block:"nearest"});
    });
  });
}
function renderFiles(files, append){
  const list = $("list");
  if(!files.length){
    if(append) return;
    list.innerHTML = '<div class="empty"><b>没有找到资源</b>换个关键词，或点上面的目录卡片浏览</div>';
    return;
  }
  const html = files.map(f=>{
    const icon = ICONS[String(f.media_type||"").toLowerCase()] || "📦";
    const tags = [];
    tags.push('<span class="tag hl">'+esc(f.category||"未分类")+'</span>');
    if(f.album_size > 1) tags.push('<span class="tag">相册 '+f.album_size+' 项</span>');
    if(f.date) tags.push('<span class="tag">'+esc(f.date)+'</span>');
    const thumb = f.thumb ? '<img class="thumb" loading="lazy" decoding="async" src="'+esc(f.thumb)+'" alt="" onerror="this.remove()">' : "";
    return '<button class="file" data-link="'+esc(f.link)+'">'
      + '<div class="ficon"><span class="emoji">'+icon+'</span>'+thumb+'</div>'
      + '<div class="fbody"><div class="fname">'+esc(f.name)+'</div><div class="fmeta">'+tags.join("")+'</div></div>'
      + '<div class="go">›</div></button>';
  }).join("");
  if(append){
    const old = list.querySelector(".more");
    if(old) old.remove();
    list.insertAdjacentHTML("beforeend", html);
  } else {
    list.innerHTML = html;
  }
  list.querySelectorAll(".file").forEach(el=>{
    el.addEventListener("click", ()=>{
      haptic();
      const link = el.dataset.link;
      if(tg && tg.openTelegramLink) tg.openTelegramLink(link); else location.href = link;
    });
  });
}

async function api(params){
  const url = "/app/api/catalog?" + new URLSearchParams(params).toString();
  const r = await fetch(url, {headers:{"X-Telegram-Init-Data": initData}});
  const data = await r.json().catch(()=>({ok:false,error:"bad-json"}));
  if(!r.ok || !data.ok) throw new Error(data.error || ("http-"+r.status));
  return data;
}

async function load(reset){
  if(state.loading) return;
  state.loading = true;
  if(reset){ state.page = 1; showSkeleton(); }
  const btn = document.querySelector(".more");
  if(btn){ btn.disabled = true; btn.textContent = "加载中…"; }
  try{
    const data = await api({q:state.q, category:state.cat, page:state.page});
    state.total = data.total;
    state.pages = data.pages;
    state.page = data.page;
    const tier = $("tier");
    const name = (data.user && (data.user.name || data.user.username)) || "会员";
    tier.textContent = data.tier ? name + " · " + data.tier : name + " · 未开通";
    tier.className = "pill" + (data.member ? " on" : "");
    $("statcat").textContent = (data.categories || []).length;
    $("statfile").textContent = data.total;
    $("sectitle").textContent = state.cat ? state.cat : "全部资源";
    $("count").textContent = data.total ? ("第 " + data.page + " / " + data.pages + " 页") : "";
    renderRail(data.categories || []);
    renderFiles(data.files || [], data.page > 1);
    if(data.page < data.pages){
      const more = document.createElement("button");
      more.className = "more";
      more.textContent = "加载更多";
      more.addEventListener("click", ()=>{ haptic(); state.page += 1; load(false); });
      $("list").appendChild(more);
    } else if(data.page > 1){
      const done = document.createElement("button");
      done.className = "more"; done.disabled = true; done.textContent = "已经到底了";
      $("list").appendChild(done);
    }
  }catch(err){
    if(String(err.message||"").includes("401")){
      showDeny("请在 Telegram 里打开", "这个页面需要 Telegram 的身份签名，直接访问网页无法验证。请回到机器人，点输入框旁边的「资源库」按钮。");
    } else {
      $("list").innerHTML = '<div class="empty"><b>加载失败</b>'+esc(err.message||err)+'</div>';
    }
  } finally {
    state.loading = false;
  }
}

let timer = null;
function onSearch(){
  const v = $("q").value.trim();
  $("clr").classList.toggle("show", !!v);
  clearTimeout(timer);
  timer = setTimeout(()=>{
    if(v === state.q) return;
    state.q = v; state.page = 1; load(true);
  }, 420);
}
$("q").addEventListener("input", onSearch);
$("q").addEventListener("keydown", e=>{ if(e.key==="Enter"){ $("q").blur(); } });
$("clr").addEventListener("click", ()=>{ $("q").value=""; $("clr").classList.remove("show"); state.q=""; state.page=1; load(true); });

window.addEventListener("scroll", ()=>{
  $("totop").classList.toggle("show", window.scrollY > 420);
}, {passive:true});
$("totop").addEventListener("click", ()=>window.scrollTo({top:0, behavior:"smooth"}));

if(!initData){
  showDeny("请在 Telegram 里打开", "这个页面需要 Telegram 的身份签名。回到机器人，点输入框旁边的「资源库」按钮即可。");
} else {
  load(true);
}
</script>
</body>
</html>"""


def create_webapp_routes(database, bot_token, username_provider, membership_provider=None, thumb_provider=None):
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
            thumb_url = ""
            if thumb_provider is not None:
                thumb_url = (
                    "/app/thumb?key=" + quote(str(key), safe="")
                    + "&s=" + thumb_signature(key, bot_token)
                )
            files.append({
                "name": row["file_name"],
                "category": row["category"] or "未分类",
                "media_type": row["media_type"],
                "date": str(row["created_at"] or "")[:10],
                "album_size": int(row["album_size"] or 1),
                "link": f"https://t.me/{username}?start=file_{key}",
                "thumb": thumb_url,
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

    async def thumb_handler(request):
        if thumb_provider is None:
            raise web.HTTPNotFound()
        key = (request.query.get("key") or "").strip()
        signature = request.query.get("s") or ""
        if not key or not hmac.compare_digest(signature, thumb_signature(key, bot_token)):
            raise web.HTTPForbidden()
        retry_after = _rate_limited(request.remote or "unknown", time.monotonic())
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
        ("/app", page_handler),
        ("/app/api/catalog", catalog_api),
        ("/app/thumb", thumb_handler),
    ]


def register_webapp(app, database, bot_token, username_provider, membership_provider=None, thumb_provider=None):
    for path, handler in create_webapp_routes(
        database, bot_token, username_provider, membership_provider, thumb_provider
    ):
        app.router.add_get(path, handler)
    return app
