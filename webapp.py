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
from urllib.parse import parse_qsl, quote

from aiohttp import web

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
:root{--bg:#F5F7FA;--panel:#FFFFFF;--panel2:#EEF1F6;--text:#141A22;--muted:#6B7785;--line:rgba(16,24,40,.08);--accent:#3B6FE0;--soft:rgba(59,111,224,.10);--shadow:0 6px 18px rgba(16,24,40,.07);--navh:62px}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html,body{margin:0;background:var(--bg);color:var(--text);font:15px/1.5 -apple-system,BlinkMacSystemFont,system-ui,"PingFang SC","Segoe UI",Roboto,sans-serif;overscroll-behavior-y:contain}
.wrap{max-width:720px;margin:0 auto}
header{position:sticky;top:0;z-index:20;padding:calc(env(safe-area-inset-top,0px) + 14px) 16px 10px;background:var(--bg);border-bottom:1px solid transparent;transition:border-color .2s}
header.stuck{border-bottom-color:var(--line)}
.brandrow{display:flex;align-items:center;justify-content:space-between;gap:10px}
.brand{display:flex;align-items:center;gap:10px;min-width:0}
.mark{flex:0 0 32px;width:32px;height:32px;border-radius:10px;display:grid;place-items:center;background:linear-gradient(140deg,#6E9BFF,#3B6FE0);color:#fff;font-size:15px;font-weight:800;box-shadow:0 6px 14px -8px rgba(59,111,224,.9)}
.titles{min-width:0}
h1{margin:0;font-size:18px;font-weight:700;letter-spacing:.2px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.sub{margin-top:2px;color:var(--muted);font-size:12px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.pill{flex:0 0 auto;padding:4px 10px;border-radius:999px;font-size:11.5px;color:var(--muted);border:1px solid var(--line);background:var(--panel);white-space:nowrap}
.pill.on{color:var(--accent);background:var(--soft);border-color:transparent;font-weight:600}
.search{margin-top:12px;display:flex;align-items:center;gap:9px;height:44px;padding:0 12px;border-radius:14px;background:var(--panel);border:1px solid var(--line);box-shadow:var(--shadow)}
.search svg{flex:0 0 auto;color:var(--muted)}
.search input{flex:1;min-width:0;height:100%;border:0;background:transparent;color:var(--text);font:inherit;outline:none}
.search input::placeholder{color:var(--muted)}
.clear{flex:0 0 auto;width:22px;height:22px;border-radius:50%;border:0;background:var(--panel2);color:var(--muted);font-size:12px;line-height:22px;padding:0;display:none}
.clear.show{display:block}
main{padding:14px 16px calc(var(--navh) + 26px + env(safe-area-inset-bottom,0px))}
.view{display:none}
.view.on{display:block}
.sechead{display:flex;align-items:center;justify-content:space-between;margin:0 2px 10px}
.sechead h2{margin:0;font-size:13.5px;font-weight:650;letter-spacing:.2px}
.sechead .link{border:0;background:transparent;padding:0;color:var(--accent);font-size:12px;font-weight:600}
.filterbar{display:flex;align-items:center;gap:8px;margin:0 2px 12px;padding:8px 12px;border-radius:12px;background:var(--soft);color:var(--accent);font-size:12.5px;font-weight:600}
.filterbar button{margin-left:auto;border:0;background:transparent;color:var(--accent);font-size:15px;padding:0 2px;line-height:1}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.cat{position:relative;display:flex;flex-direction:column;text-align:left;padding:0;border-radius:16px;overflow:hidden;border:1px solid var(--line);background:var(--panel);color:inherit;font:inherit;box-shadow:var(--shadow)}
.cat:active{transform:scale(.985)}
.cat .cover{position:relative;height:64px;display:flex;align-items:flex-end;padding:10px 11px;color:#fff}
.cat .cover .glyph{font-size:24px;font-weight:800;opacity:.95;text-shadow:0 2px 8px rgba(0,0,0,.18)}
.cat .cover .badge{position:absolute;top:9px;right:9px;padding:2px 7px;border-radius:999px;background:rgba(255,255,255,.26);backdrop-filter:blur(6px);font-size:10.5px;font-weight:600;color:#fff}
.cat .body{padding:9px 11px 11px}
.cat .nm{font-size:13.5px;font-weight:650;line-height:1.35;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.cat .ds{margin-top:3px;color:var(--muted);font-size:11px;line-height:1.4;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-height:15px}
.cat.sel{box-shadow:0 0 0 2px var(--accent),var(--shadow)}
.cat.sel::after{content:"✓";position:absolute;left:9px;top:9px;width:18px;height:18px;border-radius:50%;background:#fff;color:var(--accent);font-size:11px;font-weight:800;line-height:18px;text-align:center;box-shadow:0 2px 6px rgba(0,0,0,.16)}
.expand{width:100%;margin:10px 0 22px;padding:12px;border-radius:14px;border:1px dashed var(--line);background:transparent;color:var(--accent);font:inherit;font-size:13px;font-weight:600}
#list,#listMain{display:flex;flex-direction:column;gap:10px}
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
.tag.done{color:#12946A;background:rgba(18,148,106,.12);font-weight:600}
.go{flex:0 0 auto;color:var(--muted);opacity:.7;font-size:16px}
.more{width:100%;margin:14px 0 4px;padding:13px;border-radius:14px;border:1px dashed var(--line);background:var(--panel);color:var(--text);font:inherit;font-size:13.5px}
.more:disabled{opacity:.55}
.sk .ficon,.sk i{background:linear-gradient(90deg,var(--panel2) 25%,rgba(140,160,190,.18) 37%,var(--panel2) 63%);background-size:400% 100%;animation:sh 1.3s ease-in-out infinite}
.sk{box-shadow:none}
.sk i{display:block;height:11px;border-radius:6px;margin:6px 0}
.sk i.w75{width:75%}.sk i.w40{width:40%}
.skcat{border-radius:16px;height:118px;border:1px solid var(--line);background:linear-gradient(90deg,var(--panel2) 25%,rgba(140,160,190,.18) 37%,var(--panel2) 63%);background-size:400% 100%;animation:sh 1.3s ease-in-out infinite}
@keyframes sh{0%{background-position:100% 0}100%{background-position:0 0}}
.empty{padding:44px 18px;text-align:center;border-radius:16px;border:1px dashed var(--line);background:var(--panel);color:var(--muted);font-size:13px;line-height:1.9}
.empty b{display:block;color:var(--text);font-size:15px;margin-bottom:4px}
.deny{padding:26px 18px;border-radius:16px;border:1px solid #F3C6C6;background:#FFF2F2;color:#A32B2B;text-align:center;line-height:1.8;font-size:13px}
.deny b{display:block;font-size:15px;margin-bottom:6px}
.fhead{padding:18px;border-radius:20px;background:var(--panel);border:1px solid var(--line);box-shadow:var(--shadow)}
.fback{display:inline-flex;align-items:center;gap:5px;border:0;background:transparent;color:var(--muted);font:inherit;font-size:12.5px;padding:0;margin-bottom:12px}
.fname{margin:0;font-size:20px;font-weight:750;letter-spacing:.2px;line-height:1.35;overflow-wrap:anywhere}
.fcount{margin-top:6px;color:var(--accent);font-size:12.5px;font-weight:650}
.fdesc{margin-top:10px;color:var(--muted);font-size:13px;line-height:1.7;white-space:pre-wrap}
.fget{display:flex;align-items:center;justify-content:center;gap:8px;width:100%;margin-top:16px;padding:14px;border:0;border-radius:14px;background:linear-gradient(135deg,#6E9BFF,#3B6FE0);color:#fff;font:inherit;font-size:15px;font-weight:700;box-shadow:0 12px 24px -14px rgba(59,111,224,.95)}
.fget:disabled{opacity:.55;box-shadow:none}
.fnote{margin-top:9px;text-align:center;color:var(--muted);font-size:11.5px;line-height:1.6}
.arow{padding:14px;border-radius:16px;background:var(--panel);border:1px solid var(--line);box-shadow:var(--shadow);margin-bottom:10px}
.ahead{display:flex;align-items:baseline;justify-content:space-between;gap:10px;margin-bottom:8px}
.ahead b{font-size:14.5px;font-weight:700;overflow-wrap:anywhere}
.ahead span{color:var(--muted);font-size:11.5px;white-space:nowrap}
.ata{width:100%;box-sizing:border-box;padding:10px 12px;border-radius:11px;border:1px solid var(--line);background:var(--panel2);color:var(--text);font:inherit;font-size:12.5px;line-height:1.6;resize:vertical;min-height:48px}
.abtns{display:flex;gap:8px;margin-top:9px}
.abtn{flex:1;padding:9px;border-radius:10px;border:1px solid transparent;background:var(--accent);color:#fff;font:inherit;font-size:12.5px;font-weight:650}
.abtn.ghost{background:transparent;border-color:var(--line);color:var(--text);font-weight:600}
.profile{display:flex;align-items:center;gap:14px;padding:16px;border-radius:18px;background:var(--panel);border:1px solid var(--line);box-shadow:var(--shadow)}
.avatar{flex:0 0 56px;width:56px;height:56px;border-radius:18px;display:grid;place-items:center;background:linear-gradient(140deg,#6E9BFF,#3B6FE0);color:#fff;font-size:22px;font-weight:800}
.pname{font-size:16px;font-weight:700}
.ptier{margin-top:4px;font-size:12px;color:var(--accent);font-weight:600}
.cards{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin:14px 0}
.stat{padding:14px;border-radius:16px;background:var(--panel);border:1px solid var(--line);box-shadow:var(--shadow)}
.stat b{display:block;font-size:20px;font-weight:750;letter-spacing:.3px}
.stat span{display:block;margin-top:3px;font-size:11.5px;color:var(--muted)}
.rows{margin-top:14px;border-radius:16px;background:var(--panel);border:1px solid var(--line);overflow:hidden;box-shadow:var(--shadow)}
.row{display:flex;align-items:center;justify-content:space-between;width:100%;gap:10px;padding:15px 16px;border:0;border-bottom:1px solid var(--line);background:transparent;color:inherit;font:inherit;font-size:14px;text-align:left}
.row:last-child{border-bottom:0}
.row .rt{color:var(--muted);font-size:12.5px}
.row .go2{color:var(--muted);font-size:14px}
nav{position:fixed;left:0;right:0;bottom:0;z-index:30;display:flex;justify-content:space-around;padding:6px 4px calc(6px + env(safe-area-inset-bottom,0px));background:var(--panel);border-top:1px solid var(--line);box-shadow:0 -6px 20px -16px rgba(16,24,40,.5)}
nav button{flex:1;display:flex;flex-direction:column;align-items:center;gap:3px;padding:5px 0 3px;border:0;background:transparent;color:var(--muted);font:inherit;font-size:10.5px}
nav button svg{width:21px;height:21px;stroke:currentColor;fill:none;stroke-width:1.9;stroke-linecap:round;stroke-linejoin:round}
nav button.on{color:var(--accent);font-weight:600}
#totop{position:fixed;right:16px;bottom:calc(var(--navh) + 16px + env(safe-area-inset-bottom,0px));width:44px;height:44px;border-radius:50%;border:0;background:linear-gradient(140deg,#6E9BFF,#3B6FE0);color:#fff;font-size:17px;box-shadow:0 10px 22px -10px rgba(59,111,224,.95);opacity:0;pointer-events:none;transform:translateY(10px);transition:opacity .2s,transform .2s}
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

  <section class="view on" id="view-home">
    <div class="sechead"><h2>目录</h2><button class="link" id="toAllDirs">全部 <span id="catcount"></span></button></div>
    <div class="grid" id="gridHome"></div>
    <button class="expand" id="expandBtn">查看全部目录</button>
    <div class="sechead"><h2 id="sectitle">最新入库</h2><span class="link" id="pagemeta"></span></div>
    <div id="listMain"></div>
    <footer>资源存放于 Telegram 私有频道</footer>
  </section>

  <section class="view" id="view-dirs">
    <div class="sechead"><h2>全部目录</h2><span class="link" id="dircount"></span></div>
    <div class="grid" id="gridAll"></div>
  </section>

  <section class="view" id="view-search">
    <div class="sechead"><h2 id="searchtitle">搜索结果</h2><span class="link" id="searchmeta"></span></div>
    <div id="list"></div>
  </section>

  <section class="view" id="view-folder">
    <div class="fhead">
      <button class="fback" id="fback">‹ 返回目录</button>
      <h2 class="fname" id="fname">目录</h2>
      <div class="fcount" id="fcount"></div>
      <div class="fdesc" id="fdesc"></div>
      <button class="fget" id="fget">📥 获取资源</button>
      <div class="fnote">点击后回到机器人聊天，由机器人分批发送，每次 20 个</div>
    </div>
    <div class="sechead" style="margin-top:18px"><h2>目录内资源</h2><span class="link" id="foldermeta"></span></div>
    <div id="listFolder"></div>
  </section>

  <section class="view" id="view-admin">
    <div class="sechead"><h2>管理概览</h2><span class="link" id="admmeta"></span></div>
    <div class="cards">
      <div class="stat"><b id="admUsers">—</b><span>注册用户</span></div>
      <div class="stat"><b id="admFiles">—</b><span>资源总数</span></div>
      <div class="stat"><b id="admActive">—</b><span>今日活跃</span></div>
    </div>
    <div class="sechead" style="margin-top:18px"><h2>备份可用性</h2><span class="link" id="bkmeta"></span></div>
    <div class="arow">
      <div class="ahead"><b id="bkstate">还没有抽检</b><span id="bkcount"></span></div>
      <div class="fdesc" id="bkdesc">从备份频道随机取 8 个文件，确认备份里的东西真的还能取出来。服务器上备份跑得再勤，也要能还原才算数。</div>
      <div class="abtns"><button class="abtn" id="bkrun">抽检备份</button></div>
    </div>
    <div class="sechead" style="margin-top:18px"><h2>目录管理</h2><span class="link">改完点保存即生效</span></div>
    <div id="admCats"><div class="empty">正在加载…</div></div>
    <div class="rows" style="margin-top:14px">
      <button class="row" id="admBot"><span>上传 / 备份 / 验证码等设置</span><span class="go2">›</span></button>
    </div>
    <footer>高级设置在机器人「🛠 管理设置」里</footer>
  </section>

  <section class="view" id="view-mine">
    <div class="profile">
      <div class="avatar" id="av">会</div>
      <div>
        <div class="pname" id="myname">会员</div>
        <div class="ptier" id="mytier">正在验证身份…</div>
      </div>
    </div>
    <div class="cards">
      <div class="stat"><b id="stcat">—</b><span>目录数量</span></div>
      <div class="stat"><b id="stfile">—</b><span>资源总数</span></div>
    </div>
    <div class="rows">
      <button class="row" id="rowBot"><span>在机器人里领取资源</span><span class="go2">›</span></button>
      <button class="row" id="rowRefresh"><span>刷新数据</span><span class="rt">↻</span></button>
      <button class="row" id="rowHelp"><span>使用说明</span><span class="rt">查看</span></button>
    </div>
    <footer>资源存放于 Telegram 私有频道</footer>
  </section>
</main>
</div>

<nav>
  <button data-tab="home" class="on"><svg viewBox="0 0 24 24"><path d="M3 10.5 12 3l9 7.5"/><path d="M5 9.5V20h14V9.5"/></svg>首页</button>
  <button data-tab="dirs"><svg viewBox="0 0 24 24"><rect x="3" y="4" width="7" height="7" rx="1.6"/><rect x="14" y="4" width="7" height="7" rx="1.6"/><rect x="3" y="13" width="7" height="7" rx="1.6"/><rect x="14" y="13" width="7" height="7" rx="1.6"/></svg>目录</button>
  <button data-tab="search"><svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="M20 20l-3.6-3.6"/></svg>搜索</button>
  <button data-tab="admin" id="navAdmin" style="display:none"><svg viewBox="0 0 24 24"><path d="M12 3l7 3v6c0 4-3 7-7 9-4-2-7-5-7-9V6l7-3z"/><path d="M9 12l2 2 4-4"/></svg>管理</button>
  <button data-tab="mine"><svg viewBox="0 0 24 24"><circle cx="12" cy="8" r="3.6"/><path d="M4.5 20c1.4-3.7 4.2-5.5 7.5-5.5s6.1 1.8 7.5 5.5"/></svg>我的</button>
</nav>
<button id="totop" aria-label="回到顶部">↑</button>

<script>
/* Runs before the app script so a crash there still has a witness. */
window.onerror = function (message, source, line) {
  try {
    var el = document.getElementById("sub");
    if (el) el.textContent = "脚本错误：" + message + " @" + line;
  } catch (e) {}
  return false;
};
window.addEventListener("unhandledrejection", function (event) {
  try {
    var el = document.getElementById("sub");
    var reason = event.reason || {};
    if (el) el.textContent = "请求异常：" + (reason.message || reason);
  } catch (e) {}
});
setTimeout(function () {
  if (window.__mc6boot) return;
  try {
    var el = document.getElementById("sub");
    if (el && el.textContent.indexOf("加载中") >= 0) {
      el.textContent = "脚本未执行：浏览器拦了脚本或解析失败";
    }
  } catch (e) {}
}, 15000);
</script>
<script>
var tg = window.Telegram && window.Telegram.WebApp;
window.__mc6boot = true;
var initData = tg ? tg.initData : "";
var HOME_CATS = 6;
var state = {q:"", cat:"", page:1, pages:1, loading:false, total:0, cats:[], files:[], tab:"home", loaded:false, bot:"", admin:false, adminLoaded:false};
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
  root.setProperty("--panel", light ? "#FFFFFF" : bg);
  root.setProperty("--panel2", (p && p.secondary_bg_color) || (light ? "#EEF1F6" : "#212934"));
  root.setProperty("--text", (p && p.text_color) || (light ? "#141A22" : "#EDF3FA"));
  root.setProperty("--muted", (p && (p.subtitle_text_color || p.hint_color)) || (light ? "#6B7785" : "#93A3B6"));
  root.setProperty("--line", light ? "rgba(16,24,40,.08)" : "rgba(255,255,255,.10)");
  root.setProperty("--accent", (p && p.link_color) || "#3B6FE0");
  root.setProperty("--soft", light ? "rgba(59,111,224,.10)" : "rgba(120,170,255,.15)");
  root.setProperty("--shadow", light ? "0 6px 18px rgba(16,24,40,.07)" : "0 6px 18px rgba(0,0,0,.28)");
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
function setTab(tab){
  state.tab = tab;
  var views = {home:"view-home", dirs:"view-dirs", search:"view-search", mine:"view-mine", folder:"view-folder", admin:"view-admin"};
  for(var k in views){ $(views[k]).classList.toggle("on", k === tab); }
  document.querySelectorAll("nav button").forEach(function(b){
    b.classList.toggle("on", b.dataset.tab === tab);
  });
  window.scrollTo({top:0});
  if(tab === "home" && state.cat){
    state.cat = "";
    state.page = 1;
    load(true);
  }
  if(tab === "search"){
    setTimeout(function(){ $("q").focus(); }, 120);
  }
  if(tab === "dirs" && !state.loaded) load(true);
  if(tab === "admin" && !state.adminLoaded) loadAdmin();
}
function catCard(c, i, selected){
  var g = GRADIENTS[i % GRADIENTS.length];
  var sel = selected === c.name ? " sel" : "";
  var glyph = String(c.name || "?").trim().slice(0,1);
  return '<button class="cat'+sel+'" data-cat="'+esc(c.name)+'">'
    + '<div class="cover" style="background:'+g+'">'
    + '<span class="badge">'+esc(c.count||0)+'</span>'
    + '<span class="glyph">'+esc(glyph)+'</span></div>'
    + '<div class="body"><div class="nm">'+esc(c.name)+'</div>'
    + '<div class="ds">'+esc(c.description||"暂无简介")+'</div></div></button>';
}
function bindCats(el){
  el.querySelectorAll(".cat").forEach(function(node){
    node.addEventListener("click", function(){
      haptic();
      openFolder(node.dataset.cat || "");
    });
  });
}
function openFolder(name){
  if(!name) return;
  var meta = state.catMeta[name] || {};
  state.cat = name;
  state.page = 1;
  var key = meta.share_key || "";
  state.folderLink = state.bot
    ? (key ? (state.bot + "?start=folder_" + key) : state.bot)
    : "";
  $("fname").textContent = name;
  $("fdesc").textContent = meta.description || "这个目录还没有填写简介，可在机器人的目录详情里编辑。";
  $("fcount").textContent = (meta.count || 0).toLocaleString() + " 项资源";
  $("fget").disabled = !state.folderLink;
  setTab("folder");
  load(true);
}
function renderCats(){
  var cats = state.cats || [];
  state.catMeta = {};
  for(var m=0;m<cats.length;m++){ state.catMeta[cats[m].name] = cats[m]; }
  $("catcount").textContent = cats.length ? "(" + cats.length + ")" : "";
  $("dircount").textContent = cats.length ? (cats.length + " 个") : "";
  var homeHtml = "";
  var limit = Math.min(HOME_CATS, cats.length);
  for(var i=0;i<limit;i++) homeHtml += catCard(cats[i], i, state.cat);
  $("gridHome").innerHTML = homeHtml || '<div class="empty" style="grid-column:1/-1"><b>还没有目录</b>先在机器人里创建文件夹</div>';
  bindCats($("gridHome"));
  $("expandBtn").style.display = cats.length > HOME_CATS ? "block" : "none";
  $("expandBtn").textContent = "查看全部 " + cats.length + " 个目录";
  var allHtml = "";
  for(var j=0;j<cats.length;j++) allHtml += catCard(cats[j], j, state.cat);
  $("gridAll").innerHTML = allHtml || '<div class="empty">还没有目录</div>';
  bindCats($("gridAll"));
}
function adminRow(c){
  var key = c.share_key || "";
  var link = state.bot ? (key ? (state.bot + "?start=folder_" + key) : state.bot) : "";
  return '<div class="arow">'
    + '<div class="ahead"><b>' + esc(c.name) + '</b><span>' + (c.count || 0) + ' 项</span></div>'
    + '<textarea class="ata" rows="2" spellcheck="false" placeholder="给这个目录写一句简介">' + esc(c.description || "") + '</textarea>'
    + '<input class="ata" style="margin-top:8px" data-rename="' + esc(c.name) + '" placeholder="要改名就填新目录名，不填不动">'
    + '<div class="abtns"><button class="abtn" data-save="' + esc(c.name) + '">保存简介</button>'
    + '<button class="abtn ghost" data-rename-btn="' + esc(c.name) + '">改名</button></div>'
    + '<div class="abtns"><button class="abtn ghost" data-copy="' + esc(link) + '">复制目录链接</button>'
    + '<button class="abtn ghost" data-del="' + esc(c.name) + '">删除空目录</button></div>'
    + '</div>';
}
function loadAdmin(){
  $("admCats").innerHTML = '<div class="empty">正在加载…</div>';
  fetch("/app/api/admin", {headers:{"X-Telegram-Init-Data":initData}, cache:"no-store"})
    .then(function(r){ return r.json(); })
    .then(function(d){
      if(!d || !d.ok){ $("admCats").innerHTML = '<div class="empty">' + esc((d && d.error) || "加载失败") + '</div>'; return; }
      state.adminLoaded = true;
      $("admUsers").textContent = (d.users || 0).toLocaleString();
      $("admFiles").textContent = (d.files || 0).toLocaleString();
      $("admActive").textContent = (d.active_day || 0).toLocaleString();
      $("admmeta").textContent = "近 7 天 " + (d.active_week || 0) + " 人";
      var cats = d.categories || [];
      $("admCats").innerHTML = cats.length
        ? cats.map(adminRow).join("")
        : '<div class="empty"><b>还没有目录</b>先在机器人里创建文件夹</div>';
      $("admCats").querySelectorAll("[data-save]").forEach(function(btn){
        btn.addEventListener("click", function(){
          haptic();
          var row = btn.closest(".arow");
          var box = row.querySelector(".ata");
          var name = btn.dataset.save;
          btn.disabled = true; btn.textContent = "保存中…";
          fetch("/app/api/admin/category", {
            method:"POST",
            headers:{"Content-Type":"application/json", "X-Telegram-Init-Data":initData},
            body: JSON.stringify({name:name, description: box.value})
          }).then(function(r){ return r.json(); }).then(function(res){
            btn.disabled = false;
            if(res && res.ok){
              btn.textContent = "已保存";
              var meta = state.catMeta && state.catMeta[name];
              if(meta){ meta.description = box.value; }
              setTimeout(function(){ btn.textContent = "保存简介"; }, 1600);
            } else {
              btn.textContent = "保存失败";
              setTimeout(function(){ btn.textContent = "保存简介"; }, 1600);
            }
          }).catch(function(){
            btn.disabled = false; btn.textContent = "保存失败";
            setTimeout(function(){ btn.textContent = "保存简介"; }, 1600);
          });
        });
      });
      $("admCats").querySelectorAll("[data-rename-btn]").forEach(function(btn){
        btn.addEventListener("click", function(){
          haptic();
          var row = btn.closest(".arow");
          var input = row.querySelector("[data-rename]");
          var newName = (input.value || "").trim();
          if(!newName){ btn.textContent = "先填新名"; setTimeout(function(){ btn.textContent = "改名"; }, 1600); return; }
          btn.disabled = true; btn.textContent = "改名中…";
          fetch("/app/api/admin/category/rename", {
            method:"POST",
            headers:{"Content-Type":"application/json", "X-Telegram-Init-Data":initData},
            body: JSON.stringify({name: btn.dataset.renameBtn, new_name: newName})
          }).then(function(r){ return r.json(); }).then(function(res){
            if(res && res.ok){
              btn.textContent = "已改名";
              state.adminLoaded = false;
              load(true);
              setTimeout(loadAdmin, 400);
            } else {
              btn.disabled = false;
              btn.textContent = (res && res.error) ? "失败" : "失败";
              if(tg && tg.showAlert && res && res.error){ tg.showAlert(res.error); }
              setTimeout(function(){ btn.textContent = "改名"; }, 1800);
            }
          }).catch(function(){
            btn.disabled = false; btn.textContent = "改名失败";
            setTimeout(function(){ btn.textContent = "改名"; }, 1800);
          });
        });
      });
      $("admCats").querySelectorAll("[data-del]").forEach(function(btn){
        btn.addEventListener("click", function(){
          haptic();
          var name = btn.dataset.del;
          var doIt = function(){
            btn.disabled = true; btn.textContent = "删除中…";
            fetch("/app/api/admin/category/delete", {
              method:"POST",
              headers:{"Content-Type":"application/json", "X-Telegram-Init-Data":initData},
              body: JSON.stringify({name: name})
            }).then(function(r){ return r.json(); }).then(function(res){
              if(res && res.ok){
                btn.textContent = "已删除";
                state.adminLoaded = false;
                load(true);
                setTimeout(loadAdmin, 400);
              } else {
                btn.disabled = false; btn.textContent = "删除空目录";
                if(tg && tg.showAlert && res && res.error){ tg.showAlert(res.error); }
              }
            }).catch(function(){
              btn.disabled = false; btn.textContent = "删除空目录";
            });
          };
          if(tg && tg.showConfirm){
            tg.showConfirm("删除目录「" + name + "」？只有空目录可以删除。", function(ok){ if(ok) doIt(); });
          } else if(window.confirm("删除目录「" + name + "」？只有空目录可以删除。")) {
            doIt();
          }
        });
      });
      $("admCats").querySelectorAll("[data-copy]").forEach(function(btn){
        btn.addEventListener("click", function(){
          haptic();
          var link = btn.dataset.copy;
          if(!link) return;
          var done = function(){ btn.textContent = "已复制"; setTimeout(function(){ btn.textContent = "复制目录链接"; }, 1600); };
          if(navigator.clipboard && navigator.clipboard.writeText){
            navigator.clipboard.writeText(link).then(done).catch(done);
          } else {
            var ta = document.createElement("textarea");
            ta.value = link; document.body.appendChild(ta); ta.select();
            try{ document.execCommand("copy"); }catch(e){}
            document.body.removeChild(ta); done();
          }
        });
      });
    })
    .catch(function(){
      $("admCats").innerHTML = '<div class="empty">网络异常，下拉重试</div>';
    });
}
function fileCard(f){
  var icon = ICONS[String(f.media_type||"").toLowerCase()] || "📦";
  var tags = '<span class="tag hl">'+esc(f.category||"未分类")+'</span>';
  if(f.claimed) tags += '<span class="tag done">已领取</span>';
  if(f.album_size > 1) tags += '<span class="tag">相册 '+f.album_size+' 项</span>';
  if(f.date) tags += '<span class="tag">'+esc(f.date)+'</span>';
  var thumb = f.thumb ? '<img class="thumb" loading="lazy" decoding="async" src="'+esc(f.thumb)+'" alt="" onerror="this.remove()">' : "";
  return '<button class="file" data-link="'+esc(f.link)+'">'
    + '<div class="ficon"><span class="emoji">'+icon+'</span>'+thumb+'</div>'
    + '<div class="fbody"><div class="fname">'+esc(f.name)+'</div><div class="fmeta">'+tags+'</div></div>'
    + '<div class="go">›</div></button>';
}
function renderFiles(target, files, append){
  if(!files.length){
    if(append) return;
    target.innerHTML = '<div class="empty"><b>没有找到资源</b>换个关键词或目录试试</div>';
    return;
  }
  var html = files.map(fileCard).join("");
  if(append){
    var old = target.querySelector(".more");
    if(old) old.remove();
    target.insertAdjacentHTML("beforeend", html);
  } else {
    target.innerHTML = html;
  }
  target.querySelectorAll(".file").forEach(function(el){
    el.addEventListener("click", function(){
      haptic();
      var link = el.dataset.link;
      if(tg && tg.openTelegramLink){ tg.openTelegramLink(link); } else { location.href = link; }
    });
  });
}
function appendMore(target, data){
  if(data.page < data.pages){
    var more = document.createElement("button");
    more.className = "more";
    var rest = data.total - data.page * 30;
    more.textContent = rest > 0 ? ("加载更多（还有 " + rest.toLocaleString() + " 项）") : "加载更多";
    more.addEventListener("click", function(){ haptic(); state.page += 1; load(false); });
    target.appendChild(more);
  } else if(data.page > 1){
    var done = document.createElement("button");
    done.className = "more"; done.disabled = true; done.textContent = "已经到底了";
    target.appendChild(done);
  }
}
function skeleton(){
  var g = "";
  for(var i=0;i<4;i++) g += '<div class="skcat"></div>';
  $("gridHome").innerHTML = g;
  var l = "";
  for(var j=0;j<4;j++) l += '<div class="file sk"><div class="ficon"></div><div class="fbody"><i class="w75"></i><i class="w40"></i></div></div>';
  $("listMain").innerHTML = l;
}
function renderFilters(){
  var parts = [];
  if(state.cat) parts.push('<div class="filterbar"><span>目录：'+esc(state.cat)+'</span><button data-clr="cat">✕</button></div>');
  if(state.q) parts.push('<div class="filterbar"><span>搜索：'+esc(state.q)+'</span><button data-clr="q">✕</button></div>');
  $("filterbar").innerHTML = parts.join("");
  $("filterbar").querySelectorAll("[data-clr]").forEach(function(btn){
    btn.addEventListener("click", function(){
      if(btn.dataset.clr === "cat"){ state.cat = ""; }
      else { state.q = ""; $("q").value = ""; $("clr").classList.remove("show"); }
      state.page = 1; load(true);
    });
  });
}
function fillProfile(data){
  var name = (data.user && (data.user.name || data.user.username)) || "会员";
  $("myname").textContent = name;
  $("av").textContent = name.slice(0,1);
  $("mytier").textContent = data.member ? (data.tier || "会员") : "未开通会员";
  $("stcat").textContent = (data.categories || []).length;
  $("stfile").textContent = (data.total || 0).toLocaleString();
  state.bot = data.bot || "";
  if(data.admin && !state.admin){
    state.admin = true;
    $("navAdmin").style.display = "";
  }
}
function api(params){
  var url = "/app/api/catalog?" + new URLSearchParams(params).toString();
  var controller = new AbortController();
  var timer = setTimeout(function(){ controller.abort(); }, 12000);
  return fetch(url, {headers:{"X-Telegram-Init-Data": initData}, signal: controller.signal})
    .then(function(r){ clearTimeout(timer); return r; })
    .catch(function(err){ clearTimeout(timer); throw err; })
    .then(function(r){
    return r.json().catch(function(){return {ok:false,error:"bad-json"};}).then(function(data){
      if(!r.ok || !data.ok) throw new Error(data.error || ("http-" + r.status));
      return data;
    });
  });
}
function load(reset){
  if(state.loading) return;
  state.loading = true;
  if(reset && !state.loaded) skeleton();
  if(reset){ state.page = 1; }
  api({q:state.q, category:state.cat, page:state.page}).then(function(data){
    state.loaded = true;
    state.cats = data.categories || [];
    state.total = data.total || 0;
    state.pages = data.pages || 1;
    state.page = data.page || 1;
    var name = (data.user && (data.user.name || data.user.username)) || "会员";
    var tier = $("tier");
    tier.textContent = data.member ? (data.tier || "会员") : "未开通";
    tier.className = "pill" + (data.member ? " on" : "");
    $("sub").textContent = name + " · " + state.total.toLocaleString() + " 个文件";
    $("sectitle").textContent = state.q ? "搜索结果" : (state.cat ? state.cat : "最新入库");
    $("pagemeta").textContent = state.total ? (state.page + " / " + state.pages + " 页") : "";
    $("searchtitle").textContent = state.q ? ("“" + state.q + "” 的结果") : "全部资源";
    $("searchmeta").textContent = state.total ? (state.total.toLocaleString() + " 项") : "";
    renderFilters();
    renderCats();
    fillProfile(data);
    var append = state.page > 1;
    renderFiles($("listMain"), data.files || [], append);
    renderFiles($("list"), data.files || [], append);
    renderFiles($("listFolder"), data.files || [], append);
    appendMore($("listMain"), data);
    appendMore($("list"), data);
    appendMore($("listFolder"), data);
    if(state.tab === "folder"){
      $("foldermeta").textContent = data.total ? (data.total.toLocaleString() + " 项 · " + data.page + "/" + data.pages + " 页") : "";
      var meta = state.catMeta[state.cat] || {};
      var got = Number(data.claimed_total || 0);
      var all = Number(meta.count || 0);
      $("fcount").textContent = all
        ? (all.toLocaleString() + " 项资源 · 已领 " + got.toLocaleString())
        : (got ? ("已领 " + got.toLocaleString() + " 项") : "暂无资源");
      if(meta.description && meta.description !== $("fdesc").textContent){ $("fdesc").textContent = meta.description; }
      if(state.folderLink){ $("fget").disabled = false; }
    }
  }).catch(function(err){
    var msg = String(err && err.message || err);
    if(msg.indexOf("AbortError") >= 0 || msg.indexOf("aborted") >= 0){
      msg = "请求超时，服务器没有响应";
    }
    $("sub").textContent = "加载失败 · " + msg;
    if(msg.indexOf("401") >= 0 || msg.indexOf("请在 Telegram") >= 0){
      $("tier").textContent = "未验证";
      $("tier").className = "pill";
      $("listMain").innerHTML = '<div class="deny"><b>请在 Telegram 里打开</b>这个页面需要 Telegram 的身份签名，直接访问网页无法验证。回到机器人，点输入框旁边的「资源库」按钮。</div>';
      $("list").innerHTML = "";
    } else {
      $("listMain").innerHTML = '<div class="empty"><b>加载失败</b>' + esc(msg) + '</div>';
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
    state.q = v;
    state.page = 1;
    if(v) setTab("search");
    load(true);
  }, 420);
}
$("q").addEventListener("input", onSearch);
$("q").addEventListener("keydown", function(e){ if(e.key === "Enter"){ $("q").blur(); } });
$("clr").addEventListener("click", function(){
  $("q").value = ""; $("clr").classList.remove("show");
  state.q = ""; state.page = 1; load(true);
});
$("expandBtn").addEventListener("click", function(){ haptic(); setTab("dirs"); });
$("toAllDirs").addEventListener("click", function(){ haptic(); setTab("dirs"); });
document.querySelectorAll("nav button").forEach(function(b){
  b.addEventListener("click", function(){ haptic(); setTab(b.dataset.tab); });
});
$("fget").addEventListener("click", function(){
  haptic();
  if(!state.folderLink) return;
  if(tg && tg.openTelegramLink){ tg.openTelegramLink(state.folderLink); }
  else { location.href = state.folderLink; }
});
$("fback").addEventListener("click", function(){
  haptic();
  state.cat = "";
  setTab("home");
  load(true);
});
$("bkrun").addEventListener("click", function(){
  haptic();
  var btn = $("bkrun");
  btn.disabled = true; btn.textContent = "抽检中…";
  $("bkstate").textContent = "正在抽查备份…";
  fetch("/app/api/admin/backup", {headers:{"X-Telegram-Init-Data":initData}, cache:"no-store"})
    .then(function(r){ return r.json(); })
    .then(function(d){
      btn.disabled = false; btn.textContent = "再抽检一次";
      if(!d || !d.ok){ $("bkstate").textContent = (d && d.error) || "抽检失败"; return; }
      var bad = (d.checked || 0) - (d.healthy || 0);
      $("bkstate").textContent = bad > 0
        ? ("抽检 " + d.checked + " 个，可用 " + d.healthy + " 个，异常 " + bad + " 个")
        : ("抽检 " + d.checked + " 个，全部可用");
      $("bkcount").textContent = "共 " + (d.total || 0) + " 项";
      var lines = [];
      lines.push("缺备份记录：" + (d.missing_backup || 0) + " 项 · 缺主存储记录：" + (d.missing_primary || 0) + " 项");
      if(d.samples && d.samples.length){
        var badOnes = d.samples.filter(function(x){ return x.state !== "ok"; });
        if(badOnes.length){ lines.push("取不到的样例：" + badOnes.map(function(x){ return x.name; }).join("、")); }
      }
      $("bkdesc").textContent = lines.join(String.fromCharCode(10));
    })
    .catch(function(){
      btn.disabled = false; btn.textContent = "抽检备份";
      $("bkstate").textContent = "网络异常，稍后再试";
    });
});
$("admBot").addEventListener("click", function(){
  haptic();
  if(!state.bot) return;
  if(tg && tg.openTelegramLink){ tg.openTelegramLink(state.bot); } else { location.href = state.bot; }
});
$("rowBot").addEventListener("click", function(){
  haptic();
  if(tg && tg.openTelegramLink && state.bot) tg.openTelegramLink(state.bot);
  else if(state.bot) location.href = state.bot;
});
$("rowRefresh").addEventListener("click", function(){ haptic(); load(true); });
$("rowHelp").addEventListener("click", function(){
  haptic();
  if(tg && tg.showAlert) tg.showAlert("点开任意资源卡片，会在机器人聊天里直接发送文件。领取权限与会员群一致，非会员无法获取。");
});
window.addEventListener("scroll", function(){
  var y = window.scrollY;
  $("totop").classList.toggle("show", y > 460);
  $("hdr").classList.toggle("stuck", y > 6);
}, {passive:true});
$("totop").addEventListener("click", function(){ window.scrollTo({top:0, behavior:"smooth"}); });

if(!initData){
  $("tier").textContent = "未验证";
  $("listMain").innerHTML = '<div class="deny"><b>请在 Telegram 里打开</b>这个页面需要 Telegram 的身份签名。回到机器人，点输入框旁边的「资源库」按钮即可。</div>';
  $("gridHome").innerHTML = "";
  $("expandBtn").style.display = "none";
} else {
  load(true);
}
</script>
</body>
</html>"""


def create_webapp_routes(database, bot_token, username_provider, membership_provider=None, thumb_provider=None, admin_provider=None, backup_probe=None):
    """Return (path, handler) pairs to attach to the catalog aiohttp app."""

    async def page_handler(request):
        return web.Response(
            text=APP_HTML,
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
                "claimed": str(key) in claimed_keys,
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
