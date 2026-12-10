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
<meta name="color-scheme" content="light dark">
<title>会员资源库</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<style>
:root{--bg:#F5F7FA;--panel:#FFFFFF;--panel2:#EEF1F6;--text:#141A22;--muted:#6B7785;--line:rgba(16,24,40,.08);--accent:#3B6FE0;--accent2:#2C55B8;--soft:rgba(59,111,224,.10);--shadow:0 6px 18px rgba(16,24,40,.07);--radius:18px}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{margin:0;background:var(--bg);color:var(--text);font:15px/1.5 -apple-system,BlinkMacSystemFont,system-ui,"PingFang SC","Segoe UI",Roboto,sans-serif;overscroll-behavior-y:contain}
.wrap{max-width:720px;margin:0 auto}
header{position:sticky;top:0;z-index:20;padding:calc(env(safe-area-inset-top,0px) + 14px) 16px 10px;background:var(--bg);border-bottom:1px solid transparent;transition:border-color .2s,box-shadow .2s}
header.stuck{border-bottom-color:var(--line);box-shadow:0 4px 16px -12px rgba(16,24,40,.35)}
.brandrow{display:flex;align-items:center;justify-content:space-between;gap:10px}
.brand{display:flex;align-items:center;gap:10px;min-width:0}
.mark{flex:0 0 32px;width:32px;height:32px;border-radius:10px;display:grid;place-items:center;background:linear-gradient(140deg,#6E9BFF,#3B6FE0);color:#fff;font-size:15px;font-weight:800;box-shadow:0 6px 14px -8px rgba(59,111,224,.9)}
.titles{min-width:0}
h1{margin:0;font-size:18px;font-weight:700;letter-spacing:.2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.sub{margin-top:2px;color:var(--muted);font-size:12px}
.pill{flex:0 0 auto;padding:4px 10px;border-radius:999px;font-size:11.5px;color:var(--muted);border:1px solid var(--line);background:var(--panel);white-space:nowrap}
.pill.on{color:var(--accent);background:var(--soft);border-color:transparent;font-weight:600}
.search{margin-top:12px;display:flex;align-items:center;gap:9px;height:44px;padding:0 12px;border-radius:14px;background:var(--panel);border:1px solid var(--line);box-shadow:var(--shadow)}
.search svg{flex:0 0 auto;color:var(--muted)}
.search input{flex:1;min-width:0;height:100%;border:0;background:transparent;color:var(--text);font:inherit;outline:none}
.search input::placeholder{color:var(--muted)}
.clear{flex:0 0 auto;width:22px;height:22px;border-radius:50%;border:0;background:var(--panel2);color:var(--muted);font-size:12px;line-height:22px;padding:0;display:none}
.clear.show{display:block}
main{padding:14px 16px calc(96px + env(safe-area-inset-bottom,0px))}
.sechead{display:flex;align-items:center;justify-content:space-between;margin:0 2px 10px}
.sechead h2{margin:0;font-size:13.5px;font-weight:650;letter-spacing:.2px}
.sechead .link{border:0;background:transparent;padding:0;color:var(--accent);font-size:12px;font-weight:600}
.filterbar{display:flex;align-items:center;gap:8px;margin:0 2px 12px;padding:8px 12px;border-radius:12px;background:var(--soft);color:var(--accent);font-size:12.5px;font-weight:600}
.filterbar button{margin-left:auto;border:0;background:transparent;color:var(--accent);font-size:15px;padding:0 2px;line-height:1}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px;margin-bottom:20px}
.cat{position:relative;display:flex;flex-direction:column;text-align:left;padding:0;border-radius:16px;overflow:hidden;border:1px solid var(--line);background:var(--panel);color:inherit;font:inherit;box-shadow:var(--shadow)}
.cat:active{transform:scale(.985)}
.cat .cover{position:relative;height:64px;display:flex;align-items:flex-end;padding:10px 11px;color:#fff}
.cat .cover .glyph{font-size:24px;font-weight:800;opacity:.95;letter-spacing:1px;text-shadow:0 2px 8px rgba(0,0,0,.18)}
.cat .cover .badge{position:absolute;top:9px;right:9px;padding:2px 7px;border-radius:999px;background:rgba(255,255,255,.26);backdrop-filter:blur(6px);font-size:10.5px;font-weight:600;color:#fff}
.cat .body{padding:9px 11px 11px}
.cat .nm{font-size:13.5px;font-weight:650;line-height:1.35;display:-webkit-box;-webkit-line-clamp:1;-webkit-box-orient:vertical;overflow:hidden}
.cat .ds{margin-top:3px;color:var(--muted);font-size:11px;line-height:1.4;display:-webkit-box;-webkit-line-clamp:1;-webkit-box-orient:vertical;overflow:hidden;min-height:15px}
.cat.sel{border-color:transparent;box-shadow:0 0 0 2px var(--accent),var(--shadow)}
.cat.sel::after{content:"✓";position:absolute;left:9px;top:9px;width:18px;height:18px;border-radius:50%;background:#fff;color:var(--accent);font-size:11px;font-weight:800;line-height:18px;text-align:center;box-shadow:0 2px 6px rgba(0,0,0,.16)}
#list{display:flex;flex-direction:column;gap:10px}
.file{display:flex;align-items:center;gap:12px;width:100%;padding:10px;border-radius:16px;border:1px solid var(--line);background:var(--panel);color:inherit;font:inherit;text-align:left;box-shadow:var(--shadow)}
.file:active{transform:scale(.988)}
.ficon{position:relative;overflow:hidden;flex:0 0 52px;width:52px;height:52px;border-radius:13px;display:grid;place-items:center;font-size:22px;background:var(--panel2)}
.thumb{position:absolute;inset:0;width:100%;height:100%;object-fit:cover;background:var(--panel2)}
.thumb+.emoji{opacity:0}
.fbody{flex:1;min-width:0;padding-right:2px}
.fname{font-size:13.5px;font-weight:650;line-height:1.4;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;overflow-wrap:anywhere}
.fmeta{display:flex;flex-wrap:wrap;gap:5px;margin-top:5px}
.tag{padding:2px 7px;border-radius:6px;background:var(--panel2);color:var(--muted);font-size:10.5px;max-width:100%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.tag.hl{color:var(--accent);background:var(--soft);font-weight:600}
.go{flex:0 0 auto;color:var(--muted);opacity:.7;font-size:16px}
.more{width:100%;margin:14px 0 4px;padding:13px;border-radius:14px;border:1px dashed var(--line);background:var(--panel);color:var(--text);font:inherit;font-size:13.5px}
.more:disabled{opacity:.55}
.sk{box-shadow:none}
.sk .ficon,.sk i{background:linear-gradient(90deg,var(--panel2) 25%,rgba(140,160,190,.18) 37%,var(--panel2) 63%);background-size:400% 100%;animation:sh 1.3s ease-in-out infinite}
.sk i{display:block;height:11px;border-radius:6px;margin:6px 0}
.sk i.w75{width:75%}.sk i.w40{width:40%}
.skcat{border-radius:16px;height:118px;border:1px solid var(--line);background:linear-gradient(90deg,var(--panel2) 25%,rgba(140,160,190,.18) 37%,var(--panel2) 63%);background-size:400% 100%;animation:sh 1.3s ease-in-out infinite}
@keyframes sh{0%{background-position:100% 0}100%{background-position:0 0}}
.empty{padding:44px 18px;text-align:center;border-radius:16px;border:1px dashed var(--line);background:var(--panel);color:var(--muted);font-size:13px;line-height:1.9}
.empty b{display:block;color:var(--text);font-size:15px;margin-bottom:4px}
.deny{padding:26px 18px;border-radius:16px;border:1px solid #F3C6C6;background:#FFF2F2;color:#A32B2B;text-align:center;line-height:1.8;font-size:13px}
.deny b{display:block;font-size:15px;margin-bottom:6px}
#totop{position:fixed;right:16px;bottom:calc(20px + env(safe-area-inset-bottom,0px));width:46px;height:46px;border-radius:50%;border:0;background:linear-gradient(140deg,#6E9BFF,#3B6FE0);color:#fff;font-size:18px;box-shadow:0 10px 22px -10px rgba(59,111,224,.95);opacity:0;pointer-events:none;transform:translateY(10px);transition:opacity .2s,transform .2s}
#totop.show{opacity:1;pointer-events:auto;transform:none}
footer{text-align:center;color:var(--muted);font-size:11px;padding:22px 0 6px}
</style>
</head>
<body>
<div class="wrap">
<header id="hdr">
  <div class="brandrow">
    <div class="brand">
      <span class="mark">库</span>
      <div class="titles">
        <h1>会员资源库</h1>
        <div class="sub" id="sub">加载中…</div>
      </div>
    </div>
    <span class="pill" id="tier">验证中</span>
  </div>
  <div class="search">
    <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="11" cy="11" r="7"/><path d="M20 20l-3.6-3.6"/></svg>
    <input id="q" type="search" inputmode="search" placeholder="搜索文件名或分类" autocomplete="off" enterkeyhint="search">
    <button class="clear" id="clr" aria-label="清空">✕</button>
  </div>
</header>

<main>
  <div id="filterbar"></div>

  <section id="catsec">
    <div class="sechead"><h2>目录</h2><span class="link" id="catcount"></span></div>
    <div class="grid" id="grid"></div>
  </section>

  <section>
    <div class="sechead">
      <h2 id="sectitle">最新入库</h2>
      <span class="link" id="pagemeta"></span>
    </div>
    <div id="list"></div>
  </section>
  <footer>资源存放于 Telegram 私有频道</footer>
</main>
</div>
<button id="totop" aria-label="回到顶部">↑</button>
<script>
var tg = window.Telegram && window.Telegram.WebApp;
var initData = tg ? tg.initData : "";
var state = {q:"", cat:"", page:1, pages:1, loading:false, total:0, cats:[], loaded:false};
var GRADIENTS = [
  "linear-gradient(135deg,#6E9BFF,#3B6FE0)",
  "linear-gradient(135deg,#3ED7B0,#12A594)",
  "linear-gradient(135deg,#FFA85C,#F2683C)",
  "linear-gradient(135deg,#FF8FB1,#E2557F)",
  "linear-gradient(135deg,#9B8CFF,#6A5AE0)",
  "linear-gradient(135deg,#5FC7F5,#2E8BC0)"
];
var ICONS = {photo:"🖼",image:"🖼",video:"🎬",animation:"🎞",gif:"🎞",audio:"🎵",voice:"🎤",document:"📄",text:"📝"};
function $(id){return document.getElementById(id);}
function esc(s){return String(s==null?"":s).replace(/[&<>"']/g,function(c){return {"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c];});}
function isLight(hex){
  var m = /^#?([0-9a-f]{6})$/i.exec(String(hex||""));
  if(!m) return true;
  var n = parseInt(m[1],16), r=(n>>16)&255, g=(n>>8)&255, b=n&255;
  return (0.299*r+0.587*g+0.114*b)/255 > 0.6;
}
function applyTheme(){
  var p = tg && tg.themeParams;
  var root = document.documentElement.style;
  var bg = (p && p.bg_color) || "#F5F7FA";
  var light = isLight(bg);
  root.setProperty("--bg", bg);
  root.setProperty("--panel", (p && p.bg_color) ? bg : "#FFFFFF");
  root.setProperty("--panel2", (p && p.secondary_bg_color) || (light ? "#EEF1F6" : "#212934"));
  root.setProperty("--text", (p && p.text_color) || (light ? "#141A22" : "#EDF3FA"));
  root.setProperty("--muted", (p && (p.subtitle_text_color || p.hint_color)) || (light ? "#6B7785" : "#93A3B6"));
  root.setProperty("--line", light ? "rgba(16,24,40,.08)" : "rgba(255,255,255,.10)");
  root.setProperty("--accent", (p && p.link_color) || "#3B6FE0");
  root.setProperty("--soft", light ? "rgba(59,111,224,.10)" : "rgba(120,170,255,.15)");
  root.setProperty("--shadow", light ? "0 6px 18px rgba(16,24,40,.07)" : "0 6px 18px rgba(0,0,0,.28)");
  if(document.body) document.body.style.background = bg;
  try{
    var cs = getComputedStyle(document.body).backgroundColor;
    if(tg && tg.setHeaderColor) tg.setHeaderColor(cs);
    if(tg && tg.setBackgroundColor) tg.setBackgroundColor(cs);
  }catch(e){}
}
if(tg){
  tg.expand();
  try{ tg.disableVerticalSwipes && tg.disableVerticalSwipes(); }catch(e){}
  try{ tg.onEvent("themeChanged", applyTheme); }catch(e){}
}
applyTheme();
function haptic(){
  try{ if(tg && tg.HapticFeedback) tg.HapticFeedback.impactOccurred("light"); }catch(e){}
}
function skeleton(){
  var g = "";
  for(var i=0;i<4;i++) g += '<div class="skcat"></div>';
  $("grid").innerHTML = g;
  var l = "";
  for(var j=0;j<4;j++){
    l += '<div class="file sk"><div class="ficon"></div><div class="fbody"><i class="w75"></i><i class="w40"></i></div></div>';
  }
  $("list").innerHTML = l;
}
function showDeny(title, text){
  $("tier").textContent = "未验证";
  $("tier").className = "pill";
  $("catsec").style.display = "none";
  $("sectitle").textContent = "需要授权";
  $("list").innerHTML = '<div class="deny"><b>'+esc(title)+'</b>'+esc(text)+'</div>';
}
function renderFilters(){
  var bar = $("filterbar");
  var parts = [];
  if(state.cat){
    parts.push('<div class="filterbar"><span>目录：'+esc(state.cat)+'</span><button data-clr="cat" aria-label="取消">✕</button></div>');
  }
  if(state.q){
    parts.push('<div class="filterbar"><span>搜索：'+esc(state.q)+'</span><button data-clr="q" aria-label="取消">✕</button></div>');
  }
  bar.innerHTML = parts.join("");
  bar.querySelectorAll("[data-clr]").forEach(function(btn){
    btn.addEventListener("click", function(){
      if(btn.dataset.clr === "cat"){ state.cat = ""; }
      else { state.q = ""; $("q").value = ""; $("clr").classList.remove("show"); }
      state.page = 1; load(true);
    });
  });
}
function renderCats(cats){
  state.cats = cats || [];
  $("catcount").textContent = state.cats.length ? (state.cats.length + " 个目录") : "";
  var html = "";
  for(var i=0;i<state.cats.length;i++){
    var c = state.cats[i];
    var g = GRADIENTS[i % GRADIENTS.length];
    var sel = state.cat === c.name ? " sel" : "";
    var glyph = String(c.name || "?").trim().slice(0,1);
    html += '<button class="cat'+sel+'" data-cat="'+esc(c.name)+'">'
      + '<div class="cover" style="background:'+g+'">'
      + '<span class="badge">'+esc(c.count||0)+'</span>'
      + '<span class="glyph">'+esc(glyph)+'</span></div>'
      + '<div class="body"><div class="nm">'+esc(c.name)+'</div>'
      + '<div class="ds">'+esc(c.description||"暂无简介")+'</div></div></button>';
  }
  $("grid").innerHTML = html || '<div class="empty" style="grid-column:1/-1">还没有目录，先在机器人里创建</div>';
  $("grid").querySelectorAll(".cat").forEach(function(el){
    el.addEventListener("click", function(){
      haptic();
      var name = el.dataset.cat || "";
      state.cat = (state.cat === name) ? "" : name;
      state.page = 1;
      load(true);
      window.scrollTo({top:0, behavior:"smooth"});
    });
  });
}
function renderFiles(files, append){
  var list = $("list");
  if(!files.length){
    if(append) return;
    list.innerHTML = '<div class="empty"><b>没有找到资源</b>换个关键词或目录试试</div>';
    return;
  }
  var html = files.map(function(f){
    var icon = ICONS[String(f.media_type||"").toLowerCase()] || "📦";
    var tags = '<span class="tag hl">'+esc(f.category||"未分类")+'</span>';
    if(f.album_size > 1) tags += '<span class="tag">相册 '+f.album_size+' 项</span>';
    if(f.date) tags += '<span class="tag">'+esc(f.date)+'</span>';
    var thumb = f.thumb ? '<img class="thumb" loading="lazy" decoding="async" src="'+esc(f.thumb)+'" alt="" onerror="this.remove()">' : "";
    return '<button class="file" data-link="'+esc(f.link)+'">'
      + '<div class="ficon"><span class="emoji">'+icon+'</span>'+thumb+'</div>'
      + '<div class="fbody"><div class="fname">'+esc(f.name)+'</div><div class="fmeta">'+tags+'</div></div>'
      + '<div class="go">›</div></button>';
  }).join("");
  if(append){
    var old = list.querySelector(".more");
    if(old) old.remove();
    list.insertAdjacentHTML("beforeend", html);
  } else {
    list.innerHTML = html;
  }
  list.querySelectorAll(".file").forEach(function(el){
    el.addEventListener("click", function(){
      haptic();
      var link = el.dataset.link;
      if(tg && tg.openTelegramLink){ tg.openTelegramLink(link); } else { location.href = link; }
    });
  });
}
function api(params){
  var url = "/app/api/catalog?" + new URLSearchParams(params).toString();
  return fetch(url, {headers:{"X-Telegram-Init-Data": initData}}).then(function(r){
    return r.json().catch(function(){return {ok:false,error:"bad-json"};}).then(function(data){
      if(!r.ok || !data.ok) throw new Error(data.error || ("http-"+r.status));
      return data;
    });
  });
}
function load(reset){
  if(state.loading) return;
  state.loading = true;
  if(reset && !state.loaded){ skeleton(); }
  var btn = document.querySelector(".more");
  if(btn){ btn.disabled = true; btn.textContent = "加载中…"; }
  if(reset && state.loaded){ $("list").style.opacity = ".45"; }
  api({q:state.q, category:state.cat, page:state.page}).then(function(data){
    state.loaded = true;
    state.total = data.total;
    state.pages = data.pages;
    state.page = data.page;
    var name = (data.user && (data.user.name || data.user.username)) || "会员";
    var tier = $("tier");
    tier.textContent = data.tier ? data.tier : "未开通";
    tier.className = "pill" + (data.member ? " on" : "");
    $("sub").textContent = name + " · " + (data.total||0).toLocaleString() + " 个文件";
    $("sectitle").textContent = state.q ? ("搜索结果") : (state.cat ? state.cat : "最新入库");
    $("pagemeta").textContent = data.total ? (data.page + " / " + data.pages + " 页") : "";
    renderFilters();
    renderCats(data.categories || []);
    $("list").style.opacity = "1";
    renderFiles(data.files || [], data.page > 1);
    if(data.page < data.pages){
      var more = document.createElement("button");
      more.className = "more";
      var rest = data.total - data.page * 30;
      more.textContent = rest > 0 ? ("加载更多（还有 " + rest.toLocaleString() + " 项）") : "加载更多";
      more.addEventListener("click", function(){ haptic(); state.page += 1; load(false); });
      $("list").appendChild(more);
    } else if(data.page > 1){
      var done = document.createElement("button");
      done.className = "more"; done.disabled = true; done.textContent = "已经到底了";
      $("list").appendChild(done);
    }
  }).catch(function(err){
    var msg = String(err && err.message || err);
    $("list").style.opacity = "1";
    if(msg.indexOf("401") >= 0){
      showDeny("请在 Telegram 里打开", "这个页面需要 Telegram 的身份签名，直接访问网页无法验证。回到机器人，点输入框旁边的「资源库」按钮。");
    } else {
      $("list").innerHTML = '<div class="empty"><b>加载失败</b>'+esc(msg)+'</div>';
    }
  }).then(function(){ state.loading = false; });
}
var timer = null;
function onSearch(){
  var v = $("q").value.trim();
  $("clr").classList.toggle("show", !!v);
  clearTimeout(timer);
  timer = setTimeout(function(){
    if(v === state.q) return;
    state.q = v; state.page = 1; load(true);
  }, 420);
}
$("q").addEventListener("input", onSearch);
$("q").addEventListener("keydown", function(e){ if(e.key === "Enter"){ $("q").blur(); } });
$("clr").addEventListener("click", function(){
  $("q").value = ""; $("clr").classList.remove("show");
  state.q = ""; state.page = 1; load(true);
});
window.addEventListener("scroll", function(){
  var y = window.scrollY;
  $("totop").classList.toggle("show", y > 460);
  $("hdr").classList.toggle("stuck", y > 6);
}, {passive:true});
$("totop").addEventListener("click", function(){ window.scrollTo({top:0, behavior:"smooth"}); });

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
