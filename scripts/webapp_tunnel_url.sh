#!/usr/bin/env bash
# Refresh WEBAPP_URL from a running cloudflared *quick* tunnel and restart the app.
#
# Quick tunnels print a random https://<words>.trycloudflare.com address at
# start-up. That address survives restarts of the bot but not restarts of the
# tunnel, so after every tunnel restart run this script once:
#
#   bash scripts/webapp_tunnel_url.sh
#
# It reads the tunnel address from the log, writes it into .env, and recreates
# the app container so the Mini App menu button points at the new address.
set -euo pipefail

CF_LOG="${CF_LOG:-/var/log/cloudflared-mc6.log}"
ENV_FILE="${ENV_FILE:-/opt/member-cloud-6/.env}"
COMPOSE_DIR="${COMPOSE_DIR:-/opt/member-cloud-6}"
SERVICE="${SERVICE:-app}"

if [ ! -f "$CF_LOG" ]; then
  echo "找不到隧道日志：$CF_LOG（先启动 cloudflared 服务）" >&2
  exit 1
fi

URL="$(grep -oE 'https://[a-z0-9-]+\.trycloudflare\.com' "$CF_LOG" | tail -n 1 || true)"
if [ -z "$URL" ]; then
  echo "日志里还没有隧道地址，稍等几秒再跑一次。" >&2
  echo "查看：tail -n 40 $CF_LOG" >&2
  exit 1
fi

if [ ! -f "$ENV_FILE" ]; then
  echo "找不到 $ENV_FILE" >&2
  exit 1
fi

if grep -q '^WEBAPP_URL=' "$ENV_FILE"; then
  sed -i "s|^WEBAPP_URL=.*|WEBAPP_URL=$URL|" "$ENV_FILE"
else
  printf '\nWEBAPP_URL=%s\n' "$URL" >>"$ENV_FILE"
fi

echo "WEBAPP_URL 已更新为：$URL"
cd "$COMPOSE_DIR"
docker compose up -d "$SERVICE"
echo "已重启 $SERVICE。Telegram 里菜单按钮可能需要重进一次聊天才刷新。"
