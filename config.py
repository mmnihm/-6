import os
from dotenv import load_dotenv

load_dotenv()


def required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value or value.startswith("REPLACE_ME"):
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


BOT_TOKEN = required("BOT_TOKEN")
API_ID = int(required("API_ID"))
API_HASH = required("API_HASH")
ADMIN_ID = int(required("ADMIN_ID"))
DATABASE_PATH = os.getenv("DATABASE_PATH", "data/bot.db")
# EthioDeploy injects this automatically when the PostgreSQL addon is enabled.
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
WEB_PORT = int(os.getenv("PORT") or os.getenv("WEB_PORT", "8080"))

# Telegram Mini App (WebApp) address. Telegram only accepts HTTPS, so leave it
# empty until a tunnel / reverse proxy with a valid certificate is in place;
# an empty value simply hides the menu button and leaves the old flow untouched.
WEBAPP_URL = os.getenv("WEBAPP_URL", "").strip().rstrip("/")
