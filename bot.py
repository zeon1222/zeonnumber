import os
if os.path.exists(".env"):
    with open(".env") as _ef:
        for _line in _ef:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _v = _line.split("=", 1)
                os.environ.setdefault(_k.strip(), _v.strip())

import asyncio
import math
import html
import json
import logging
import asyncpg
import re

# --- POSTGRESQL (NEON) & RENDER HEALTH-CHECK ---
_PG_POOL = None

async def get_pg_pool():
    global _PG_POOL
    if _PG_POOL is None:
        db_url = os.environ.get("DATABASE_URL")
        if not db_url:
            raise RuntimeError("DATABASE_URL environment variable is not set!")
        _PG_POOL = await asyncpg.create_pool(dsn=db_url, min_size=1, max_size=10, statement_cache_size=0, max_inactive_connection_lifetime=300)
    return _PG_POOL

def _adapt_sql(sql: str) -> str:
    s = sql.strip()
    s = re.sub(r"INTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT", "SERIAL PRIMARY KEY", s, flags=re.IGNORECASE)
    s = re.sub(r"\buser_id\s+INTEGER\b", "user_id BIGINT", s, flags=re.IGNORECASE)
    s = re.sub(r"\breferrer_id\s+INTEGER\b", "referrer_id BIGINT", s, flags=re.IGNORECASE)
    s = re.sub(r"\border_id\s+INTEGER\b", "order_id BIGINT", s, flags=re.IGNORECASE)
    if re.match(r"^INSERT\s+OR\s+IGNORE\s+INTO\b", s, flags=re.IGNORECASE):
        s = re.sub(r"^INSERT\s+OR\s+IGNORE\s+INTO\b", "INSERT INTO", s, flags=re.IGNORECASE)
        if "ON CONFLICT" not in s.upper():
            s += " ON CONFLICT DO NOTHING"
    elif re.match(r"^INSERT\s+OR\s+REPLACE\s+INTO\s+settings\b", s, flags=re.IGNORECASE):
        s = re.sub(r"^INSERT\s+OR\s+REPLACE\s+INTO\s+settings\b", "INSERT INTO settings", s, flags=re.IGNORECASE)
        if "ON CONFLICT" not in s.upper():
            s += " ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
    elif re.match(r"^INSERT\s+OR\s+REPLACE\s+INTO\s+promocodes\b", s, flags=re.IGNORECASE):
        s = re.sub(r"^INSERT\s+OR\s+REPLACE\s+INTO\s+promocodes\b", "INSERT INTO promocodes", s, flags=re.IGNORECASE)
        if "ON CONFLICT" not in s.upper():
            s += " ON CONFLICT (code) DO UPDATE SET amount = EXCLUDED.amount, uses_left = EXCLUDED.uses_left, expires_at = EXCLUDED.expires_at"
    idx = 0
    out = []
    in_str = False
    quote_char = ""
    for ch in s:
        if ch in ("'", '"') and not in_str:
            in_str = True
            quote_char = ch
            out.append(ch)
        elif in_str and ch == quote_char:
            in_str = False
            out.append(ch)
        elif ch == "?" and not in_str:
            idx += 1
            out.append(f"${idx}")
        else:
            out.append(ch)
    return "".join(out)

class _PGCursor:
    def __init__(self, rows=None, rowcount=0, lastrowid=None):
        self._rows = rows or []
        self._pos = 0
        self.rowcount = rowcount
        self.lastrowid = lastrowid

    async def fetchone(self):
        if self._pos < len(self._rows):
            r = tuple(self._rows[self._pos])
            self._pos += 1
            return r
        return None

    async def fetchall(self):
        res = [tuple(r) for r in self._rows[self._pos:]]
        self._pos = len(self._rows)
        return res

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        pass

class _PGConnWrapper:
    def __init__(self):
        self._conn = None
        self._pool = None

    async def __aenter__(self):
        self._pool = await get_pg_pool()
        self._conn = await self._pool.acquire()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self._conn and self._pool:
            if exc_type or self._conn.is_in_transaction():
                await self.rollback()
            await self._pool.release(self._conn)

    def execute(self, sql: str, params=()):
        return _PGExecContext(self._conn, sql, params)

    async def commit(self):
        if self._conn and self._conn.is_in_transaction():
            await self._conn.execute("COMMIT")

    async def rollback(self):
        if self._conn and self._conn.is_in_transaction():
            try:
                await self._conn.execute("ROLLBACK")
            except Exception:
                pass

class _PGExecContext:
    def __init__(self, conn, sql, params):
        self._conn = conn
        self._sql = _adapt_sql(sql)
        self._params = tuple(params) if params else ()
        self._cursor = None

    async def _run(self):
        upper = self._sql.lstrip().upper()
        if upper.startswith("SELECT") or upper.startswith("WITH") or "RETURNING" in upper:
            rows = await self._conn.fetch(self._sql, *self._params)
            self._cursor = _PGCursor(rows=rows, rowcount=len(rows))
        elif upper.startswith("INSERT") and ("INTO TEMP_EMAILS" in upper or "INTO PAYMENTS" in upper):
            row = await self._conn.fetchrow(self._sql + " RETURNING id", *self._params)
            lid = row["id"] if row else None
            self._cursor = _PGCursor(rows=[], rowcount=1, lastrowid=lid)
        else:
            status = await self._conn.execute(self._sql, *self._params)
            rc = 0
            parts = status.split()
            if parts and parts[-1].isdigit():
                rc = int(parts[-1])
            self._cursor = _PGCursor(rows=[], rowcount=rc)
        return self._cursor

    def __await__(self):
        return self._run().__await__()

    async def __aenter__(self):
        return await self._run()

    async def __aexit__(self, exc_type, exc, tb):
        pass

class _AiosqliteCompat:
    @staticmethod
    def connect(*args, **kwargs):
        return _PGConnWrapper()

aiosqlite = _AiosqliteCompat()

async def start_health_server():
    from aiohttp import web
    async def handle(request):
        return web.Response(text="ZEON Bot is alive!")
    app = web.Application()
    app.router.add_get("/", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", 8080))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()

import aiohttp
from datetime import datetime, timedelta, timezone
try:
    from zoneinfo import ZoneInfo
    BAKU_TZ = ZoneInfo("Asia/Baku")
except Exception:
    BAKU_TZ = timezone(timedelta(hours=4))

def baku_now():
    return datetime.now(BAKU_TZ)
from telebot.async_telebot import AsyncTeleBot
from telebot.apihelper import ApiTelegramException
from telebot.types import (
    LabeledPrice,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    ReplyKeyboardMarkup,
    KeyboardButton
)

# ================= TƏNZİMLƏMƏLƏR =================
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
GRIZZLY_API_KEY = os.getenv("GRIZZLY_API_KEY", "")
ADMIN_IDS = [6693360037]

GRIZZLY_URL = "https://api.grizzlysms.com/stubs/handler_api.php"
USD_TO_AZN = 1.70
MARGIN = 1.50
REF_JOIN_BONUS = 0.02
STOCK_ALERT_MIN = 500
MAINTENANCE_MODE = False

MIN_DEPOSIT = 3.0
DAILY_DEPOSIT_LIMIT = 50.0
MAX_ACTIVE_ORDERS = 2
LOW_GRIZZLY_ALERT = 5.0
PEAKERR_API_KEY = os.getenv("PEAKERR_API_KEY", "")
PEAKERR_URL = "https://peakerr.com/api/v2"
TEMP_MAIL_PRICE = 0.10
CRYPTO_PAY_TOKEN = os.getenv("CRYPTO_PAY_TOKEN", "")
STARS_PER_AZN = 45
DB_PATH = "bot_database.db"

SERVICES = {
    "📱 WhatsApp": "wa",
    "✈️ Telegram": "tg",
    "📸 Instagram": "ig",
    "🎵 TikTok": "lf",
    "🔍 Google / Gmail": "go",
    "🌐 Digər Sayt (Any Other)": "ot"
}

COUNTRIES = {
    "🇦🇿 Azərbaycan": "35",
    "🇹🇷 Türkiyə": "62",
    "🇷🇺 Rusiya": "0",
    "🇬🇪 Gürcüstan": "128",
    "🇺🇸 ABŞ": "187",
    "🇺🇦 Ukrayna": "1",
    "🇰🇿 Qazaxıstan": "2",
    "🇬🇧 Böyük Britaniya": "16",
    "🇩🇪 Almaniya": "43",
    "🇫🇷 Fransa": "78",
    "🇵🇱 Polşa": "15",
    "🇳🇱 Niderland": "48",
    "🇮🇩 İndoneziya": "6",
    "🇵🇭 Filippin": "4",
    "🇻🇳 Vyetnam": "10",
    "🇧🇷 Braziliya": "73",
    "🇮🇳 Hindistan": "22",
    "🇪🇸 İspaniya": "56",
    "🇮🇹 İtaliya": "86",
    "🇨🇦 Kanada": "36",
}

# ================= ÇOXDİLLİ İNTERFEYS (AZ / RU / EN) =================
TEXTS = {
    "az": {
        "welcome": "Salam, <b>{name}</b>! Virtual nömrə botuna xoş gəldin.\n\n🆔 ID: <code>{uid}</code>\nAşağıdakı menyudan seçiminizi edin:",
        "rules_title": "📜 <b>Qaydalar və Şərtlər</b>\n\n1. Nömrə alındıqdan sonra SMS kod gəlməzsə, 15 dəqiqə ərzində ləğv edib pulu geri ala bilərsiniz.\n2. Kod gəldikdən sonra nömrəyə görə məsuliyyət istifadəçiyə aiddir.\n3. Qanunsuz məqsədlər üçün istifadə qadağandır.\n\nDavam etmək üçün qaydaları qəbul edin:",
        "accept_btn": "✅ Qaydaları Qəbul Edirəm",
        "menu_buy": "🛒 Nömrə Al",
        "menu_smm": "📈 SMM Xidmətləri",
        "menu_mail": "📧 Müvəqqəti E-poçt",
                        "menu_tools": "🛠 Pulsuz Alətlər",
        "invite_count": "Dəvət",
        "topup_choose": "💳 Balans Artırma Üsulunu Seçin:",
        "smm_choose_platform": "📈 SMM Platformasını seçin:",
        "mail_intro": "📧 <b>Müvəqqəti E-poçt (Temp Mail)</b>\n\nSaytlardan təsdiq kodu (OTP) almaq üçün birdəfəlik e-poçt yaradın.\n💵 Qiymət: 0.1 AZN",
        "promo_enter": "🎁 Promokodu yazın:",
        "tools_title": "🛠 <b>Pulsuz Alətlər</b>\n\nİstifadə etmək istədiyiniz aləti seçin:",
        "btn_bin": "🔍 BIN Yoxlayıcı",
        "btn_video": "🎬 Video Yükləyici (TikTok/Reels)",
        "bin_prompt": "🔍 Yoxlamaq istədiyiniz kartın ilk <b>6 və ya 8 rəqəmini</b> yazın (məs: <code>416973</code>):",
        "bin_wait": "⏳ BIN yoxlanılır...",
        "bin_min6": "❌ Ən azı 6 rəqəm yazmalısınız (məs: <code>416973</code>).",
        "bin_404": "❌ Bu BIN kodu üzrə məlumat tapılmadı.",
        "bin_429": "⚠️ Sorğu limiti dolub. Bir az sonra yenidən yoxlayın.",
        "bin_err": "❌ Yoxlama zamanı xəta baş verdi.",
        "vid_prompt": "🎬 <b>Video Yükləyici (TikTok / Instagram Reels)</b>\n\nYükləmək istədiyiniz videonun linkini göndərin:",
        "vid_bad_url": "❌ Düzgün link göndərin (https://...):",
        "vid_fmt": "📥 <b>Formatı seçin:</b>",
        "vid_btn_v": "🎬 Video (Loqosuz)",
        "vid_btn_a": "🎵 Səs (MP3)",
        "vid_wait": "⏳ Media hazırlanır, gözləyin...",
        "vid_fail": "❌ Videonu yükləmək mümkün olmadı. Linkin düzgün və açıq (public) olduğundan əmin olun.",
        "menu_bal": "💰 Balansım",
        "menu_pay": "💳 Ödəniş Et",
        "menu_hist": "📜 Tarixçə",
        "menu_ref": "👥 Dəvət Et",
        "menu_promo": "🎁 Promokod",
        "menu_sup": "🆘 Dəstək",
        "menu_info": "ℹ️ Məlumat",
        "menu_lang": "🌐 Dil / Язык / Lang",
        "menu_admin": "⚙️ Admin Panel",
        "sub_req": "⚠️ Botdan istifadə etmək üçün əvvəlcə kanalımıza abunə olun:",
        "sub_btn": "📢 Kanala Abunə Ol",
        "sub_check": "✅ Yoxla",
        "banned": "🚫 Siz botdan istifadə etmək hüququndan məhrum edilmisiniz.",
        "no_stock": "❌ Hazırda bu ölkə üçün nömrə stokda yoxdur.",
        "notify_stock": "🔔 Stok gələndə bildir",
        "stock_subscribed": "✅ Stok gələndə sizə dərhal bildiriş göndəriləcək!",
        "bal_info": "💰 Cari balansınız: <b>{bal} AZN</b>\n🆔 ID-niz: <code>{uid}</code>"
    },
    "ru": {
        "welcome": "Привет, <b>{name}</b>! Добро пожаловать в бот виртуальных номеров.\n\n🆔 ID: <code>{uid}</code>\nВыберите раздел в меню ниже:",
        "rules_title": "📜 <b>Правила и Условия</b>\n\n1. Если SMS-код не пришел, вы можете отменить заказ в течение 15 минут и вернуть средства.\n2. После получения кода ответственность за аккаунт несет пользователь.\n3. Использование в незаконных целях запрещено.\n\nПримите правила для продолжения:",
        "accept_btn": "✅ Принимаю правила",
        "menu_buy": "🛒 Купить номер",
        "menu_smm": "📈 SMM Услуги",
        "menu_mail": "📧 Временная почта",
                        "menu_tools": "🛠 Бесплатные инструменты",
        "invite_count": "Приглашено",
        "topup_choose": "💳 Выберите способ пополнения:",
        "smm_choose_platform": "📈 Выберите платформу SMM:",
        "mail_intro": "📧 <b>Временная почта (Temp Mail)</b>\n\nСоздайте одноразовую почту для получения OTP-кодов с сайтов.\n💵 Цена: 0.1 AZN",
        "promo_enter": "🎁 Введите промокод:",
        "tools_title": "🛠 <b>Бесплатные инструменты</b>\n\nВыберите нужный инструмент:",
        "btn_bin": "🔍 BIN Чекер",
        "btn_video": "🎬 Скачать видео (TikTok/Reels)",
        "bin_prompt": "🔍 Введите первые <b>6 или 8 цифр</b> карты (напр: <code>416973</code>):",
        "bin_wait": "⏳ Проверка BIN...",
        "bin_min6": "❌ Нужно ввести минимум 6 цифр (напр: <code>416973</code>).",
        "bin_404": "❌ Информация по этому BIN не найдена.",
        "bin_429": "⚠️ Лимит запросов исчерпан. Попробуйте позже.",
        "bin_err": "❌ Ошибка при проверке.",
        "vid_prompt": "🎬 <b>Загрузчик видео (TikTok / Instagram Reels)</b>\n\nОтправьте ссылку на видео:",
        "vid_bad_url": "❌ Отправьте корректную ссылку (https://...):",
        "vid_fmt": "📥 <b>Выберите формат:</b>",
        "vid_btn_v": "🎬 Видео (Без водяного знака)",
        "vid_btn_a": "🎵 Аудио (MP3)",
        "vid_wait": "⏳ Подготовка медиа, подождите...",
        "vid_fail": "❌ Не удалось скачать видео. Убедитесь, что ссылка верна и профиль открыт.",
        "menu_bal": "💰 Баланс",
        "menu_pay": "💳 Пополнить",
        "menu_hist": "📜 История",
        "menu_ref": "👥 Рефералы",
        "menu_promo": "🎁 Промокод",
        "menu_sup": "🆘 Поддержка",
        "menu_info": "ℹ️ Инфо",
        "menu_lang": "🌐 Dil / Язык / Lang",
        "menu_admin": "⚙️ Админ Панель",
        "sub_req": "⚠️ Для использования бота подпишитесь на наш канал:",
        "sub_btn": "📢 Подписаться",
        "sub_check": "✅ Проверить",
        "banned": "🚫 Вы заблокированы в боте.",
        "no_stock": "❌ Сейчас нет номеров для этой страны.",
        "notify_stock": "🔔 Уведомить о появлении",
        "stock_subscribed": "✅ Мы уведомим вас, как только номера появятся!",
        "bal_info": "💰 Ваш баланс: <b>{bal} AZN</b>\n🆔 Ваш ID: <code>{uid}</code>"
    },
    "en": {
        "welcome": "Hello, <b>{name}</b>! Welcome to the Virtual Number Bot.\n\n🆔 ID: <code>{uid}</code>\nChoose an option from the menu below:",
        "rules_title": "📜 <b>Terms & Rules</b>\n\n1. If no SMS code arrives, you can cancel within 15 minutes for a full refund.\n2. Once the code is received, account responsibility lies with the user.\n3. Illegal usage is strictly prohibited.\n\nAccept the rules to continue:",
        "accept_btn": "✅ I Accept the Rules",
        "menu_buy": "🛒 Buy Number",
        "menu_smm": "📈 SMM Services",
        "menu_mail": "📧 Temp Email",
                        "menu_tools": "🛠 Free Tools",
        "invite_count": "Invited",
        "topup_choose": "💳 Choose Top Up Method:",
        "smm_choose_platform": "📈 Choose SMM Platform:",
        "mail_intro": "📧 <b>Temporary Email (Temp Mail)</b>\n\nCreate a disposable email to receive OTP verification codes.\n💵 Price: 0.1 AZN",
        "promo_enter": "🎁 Enter promocode:",
        "tools_title": "🛠 <b>Free Tools</b>\n\nSelect a tool to use:",
        "btn_bin": "🔍 BIN Checker",
        "btn_video": "🎬 Video Downloader (TikTok/Reels)",
        "bin_prompt": "🔍 Enter the first <b>6 or 8 digits</b> of the card (e.g. <code>416973</code>):",
        "bin_wait": "⏳ Checking BIN...",
        "bin_min6": "❌ Enter at least 6 digits (e.g. <code>416973</code>).",
        "bin_404": "❌ No information found for this BIN.",
        "bin_429": "⚠️ Rate limit reached. Please try again later.",
        "bin_err": "❌ Error while checking BIN.",
        "vid_prompt": "🎬 <b>Video Downloader (TikTok / Instagram Reels)</b>\n\nSend the video link:",
        "vid_bad_url": "❌ Send a valid link (https://...):",
        "vid_fmt": "📥 <b>Choose format:</b>",
        "vid_btn_v": "🎬 Video (No Watermark)",
        "vid_btn_a": "🎵 Audio (MP3)",
        "vid_wait": "⏳ Preparing media, please wait...",
        "vid_fail": "❌ Could not download video. Make sure the link is valid and public.",
        "menu_bal": "💰 Balance",
        "menu_pay": "💳 Top Up",
        "menu_hist": "📜 History",
        "menu_ref": "👥 Invite",
        "menu_promo": "🎁 Promocode",
        "menu_sup": "🆘 Support",
        "menu_info": "ℹ️ Info",
        "menu_lang": "🌐 Dil / Язык / Lang",
        "menu_admin": "⚙️ Admin Panel",
        "sub_req": "⚠️ Please subscribe to our channel to use the bot:",
        "sub_btn": "📢 Subscribe",
        "sub_check": "✅ Check",
        "banned": "🚫 You are banned from using this bot.",
        "no_stock": "❌ Out of stock for this country right now.",
        "notify_stock": "🔔 Notify when in stock",
        "stock_subscribed": "✅ You will be notified as soon as stock arrives!",
        "bal_info": "💰 Current balance: <b>{bal} AZN</b>\n🆔 Your ID: <code>{uid}</code>"
    }
}

logging.basicConfig(level=logging.INFO)
bot = AsyncTeleBot(BOT_TOKEN)
user_states = {}
BOT_USERNAME = ""
rate_limits = {}

def is_rate_limited(uid: int, key: str, seconds: float = 2.5) -> bool:
    now = baku_now().timestamp()
    k = (uid, key)
    if now - rate_limits.get(k, 0) < seconds:
        return True
    rate_limits[k] = now
    return False

async def safe_edit(text, chat_id, msg_id, **kwargs):
    try:
        await bot.edit_message_text(text, chat_id, msg_id, **kwargs)
    except Exception:
        pass

# ================= VERİLƏNLƏR BAZASI (AIOSQLITE + WAL) =================
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        # await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            balance REAL DEFAULT 0.0,
            is_banned INTEGER DEFAULT 0,
            referrer_id INTEGER DEFAULT NULL,
            lang TEXT DEFAULT 'az',
            accepted_rules INTEGER DEFAULT 0,
            is_active INTEGER DEFAULT 1
        )""")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            activation_id TEXT PRIMARY KEY,
            user_id INTEGER,
            service TEXT,
            phone TEXT,
            price REAL,
            cost REAL DEFAULT 0.0,
            status TEXT,
            created_at TEXT
        )""")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )""")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            amount REAL,
            status TEXT DEFAULT 'PENDING',
            created_at TEXT
        )""")
        await db.execute("ALTER TABLE payments ADD COLUMN IF NOT EXISTS receipt_uid TEXT")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS promocodes (
            code TEXT PRIMARY KEY,
            amount REAL,
            uses_left INTEGER,
            expires_at TEXT DEFAULT NULL
        )""")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS promo_uses (
            user_id INTEGER,
            code TEXT,
            PRIMARY KEY (user_id, code)
        )""")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS stock_alerts (
            user_id INTEGER,
            service TEXT,
            country_id TEXT,
            PRIMARY KEY (user_id, service, country_id)
        )""")

        await db.execute("""
        CREATE TABLE IF NOT EXISTS smm_orders (
            order_id INTEGER PRIMARY KEY,
            user_id INTEGER,
            service_id INTEGER,
            service_name TEXT,
            link TEXT,
            quantity INTEGER,
            price REAL,
            cost REAL,
            status TEXT DEFAULT 'Pending',
            created_at TEXT
        )""")

        await db.execute("""
        CREATE TABLE IF NOT EXISTS temp_emails (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            email TEXT,
            token TEXT,
            created_at TEXT
        )""")

        await db.execute("""
        CREATE TABLE IF NOT EXISTS paid_invoices (
            invoice_id TEXT PRIMARY KEY,
            user_id INTEGER,
            amount REAL,
            method TEXT,
            created_at TEXT
        )""")

        for alter_sql in [
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS lang TEXT DEFAULT 'az'",
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS accepted_rules INTEGER DEFAULT 0",
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS is_active INTEGER DEFAULT 1",
            "ALTER TABLE promocodes ADD COLUMN IF NOT EXISTS expires_at TEXT DEFAULT NULL",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS country_id TEXT DEFAULT '35'",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS got_code INTEGER DEFAULT 0",
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS ref_earned REAL DEFAULT 0",
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS query_credits INTEGER DEFAULT 1",
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS ref_join_paid INTEGER DEFAULT 1"
        ]:
            try:
                await db.execute(alter_sql)
            except Exception:
                pass
        try:
            async with db.execute("SELECT data_type FROM information_schema.columns WHERE table_name = 'users' AND column_name = 'balance'") as cur:
                col_row = await cur.fetchone()
            if col_row and col_row[0].lower() != "double precision":
                await db.execute("ALTER TABLE users ALTER COLUMN balance TYPE DOUBLE PRECISION")
        except Exception:
            pass

        await db.execute("""
        CREATE TABLE IF NOT EXISTS channel_drafts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            text TEXT,
            created_at TEXT
        )""")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('card_number', '4169 7388 0000 0000')")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('req_channel', 'off')")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('log_channel', 'off')")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('margin', '1.50')")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('usd_to_azn', '1.70')")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('ref_join_bonus', '0.02')")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('stock_alert_min', '500')")
        await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES ('maintenance_mode', 'off')")
        await db.commit()
    await load_dynamic_settings()

async def load_dynamic_settings():
    global MARGIN, USD_TO_AZN, REF_JOIN_BONUS, STOCK_ALERT_MIN, MAINTENANCE_MODE
    try:
        MARGIN = float(await get_setting("margin", "1.50"))
    except Exception:
        MARGIN = 1.50
    try:
        USD_TO_AZN = float(await get_setting("usd_to_azn", "1.70"))
    except Exception:
        USD_TO_AZN = 1.70
    try:
        REF_JOIN_BONUS = float(await get_setting("ref_join_bonus", "0.02"))
    except Exception:
        REF_JOIN_BONUS = 0.02
    try:
        STOCK_ALERT_MIN = int(float(await get_setting("stock_alert_min", "500")))
    except Exception:
        STOCK_ALERT_MIN = 500
    MAINTENANCE_MODE = (await get_setting("maintenance_mode", "off")).strip().lower() == "on"

async def get_user(user_id: int, username: str = None, ref_id: int = None):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT balance, is_banned, referrer_id, lang, accepted_rules, COALESCE(ref_join_paid, 1) FROM users WHERE user_id = ?", (user_id,)) as cur:
            row = await cur.fetchone()
        if row is None:
            ref = None
            if ref_id and ref_id != user_id:
                async with db.execute("SELECT 1 FROM users WHERE user_id = ?", (ref_id,)) as rcur:
                    if await rcur.fetchone():
                        ref = ref_id
            join_paid = 0 if ref else 1
            await db.execute(
                "INSERT OR IGNORE INTO users (user_id, username, balance, is_banned, referrer_id, lang, accepted_rules, is_active, ref_join_paid) VALUES (?, ?, 0.0, 0, ?, 'az', 0, 1, ?)",
                (user_id, username or "Yoxdur", ref, join_paid)
            )
            await db.commit()
            return {"balance": 0.0, "is_banned": 0, "referrer_id": ref, "lang": "az", "accepted_rules": 0, "ref_join_paid": join_paid}
        if username:
            await db.execute("UPDATE users SET username = ?, is_active = 1 WHERE user_id = ?", (username, user_id))
            await db.commit()
        return {
            "balance": round(row[0], 2),
            "is_banned": row[1],
            "referrer_id": row[2],
            "lang": row[3] or "az",
            "accepted_rules": row[4] or 0,
            "ref_join_paid": row[5]
        }

async def update_balance(user_id: int, amount: float):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET balance = GREATEST(0.0, ROUND((balance + ?)::numeric, 2)::double precision) WHERE user_id = ?", (amount, user_id))
        await db.commit()

async def get_setting(key: str, default: str = "") -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT value FROM settings WHERE key = ?", (key,)) as cur:
            row = await cur.fetchone()
        return row[0] if row else default

async def set_setting(key: str, value: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))
        await db.commit()


def mask_phone(phone: str) -> str:
    if len(phone) >= 8:
        return phone[:3] + "xxxx" + phone[-5:]
    return phone[:2] + "xxxx"

COUNTRY_SHORT = {
    "35": "🇦🇿 AZ", "62": "🇹🇷 TR", "0": "🇷🇺 RU", "128": "🇬🇪 GE",
    "187": "🇺🇸 US", "1": "🇺🇦 UA", "2": "🇰🇿 KZ", "16": "🇬🇧 UK",
    "43": "🇩🇪 DE", "78": "🇫🇷 FR", "15": "🇵🇱 PL", "48": "🇳🇱 NL",
    "6": "🇮🇩 ID", "4": "🇵🇭 PH", "10": "🇻🇳 VN", "73": "🇧🇷 BR",
    "22": "🇮🇳 IN", "56": "🇪🇸 ES", "86": "🇮🇹 IT", "36": "🇨🇦 CA"
}

SERVICE_SHORT = {
    "wa": "📱 WhatsApp",
    "tg": "✈️ Telegram",
    "ig": "📸 Instagram",
    "lf": "🎵 TikTok",
    "go": "🔍 Google",
    "ot": "🌐 Digər Sayt"
}

async def send_otp_channel_log(scode: str, cid: str, phone: str, otp_code: str):
    log_ch = await get_setting("log_channel", "off")
    if log_ch == "off" or not log_ch:
        return
    c_label = COUNTRY_SHORT.get(cid, "🌍")
    s_label = SERVICE_SHORT.get(scode, scode.upper())
    masked = mask_phone(phone)
    req_ch = await get_setting("req_channel", "off")
    ch_url = f"https://t.me/{req_ch.lstrip('@')}" if (req_ch != "off" and req_ch) else f"https://t.me/{BOT_USERNAME}"

    kb = InlineKeyboardMarkup()
    try:
        from telebot.types import CopyTextButton
        otp_btn = InlineKeyboardButton(f"🔑 {otp_code}", copy_text=CopyTextButton(text=str(otp_code)))
    except Exception:
        otp_btn = InlineKeyboardButton(f"🔑 {otp_code}", callback_data="noop")
    kb.row(
        InlineKeyboardButton("📢 Channel", url=ch_url),
        otp_btn
    )
    kb.row(InlineKeyboardButton("📞 Get Number", url=f"https://t.me/{BOT_USERNAME}?start=otp"))
    text = f"{c_label} | {s_label} | <code>{masked}</code>"
    try:
        await bot.send_message(log_ch, text, parse_mode="HTML", reply_markup=kb)
    except Exception:
        pass

@bot.callback_query_handler(func=lambda call: call.data == "noop")
async def cb_noop(call):
    await bot.answer_callback_query(call.id)

async def send_admin_log(text: str):
    log_ch = await get_setting("log_channel", "off")
    if log_ch != "off" and log_ch:
        try:
            await bot.send_message(log_ch, text, parse_mode="HTML")
        except Exception:
            pass

async def check_subscription(user_id: int) -> bool:
    if user_id in ADMIN_IDS:
        return True
    for key in ("req_channel", "log_channel"):
        ch = (await get_setting(key, "off")).strip()
        if ch.lower() == "off" or not ch:
            continue
        if not ch.startswith("@") and not ch.startswith("-"):
            ch = "@" + ch
        try:
            member = await bot.get_chat_member(ch, user_id)
            if member.status not in ["member", "administrator", "creator"]:
                return False
        except Exception as e:
            print(f"Kanal yoxlama xətası ({ch}):", e)
            return False
    return True

async def process_ref_join_bonus(user_id: int):
    ref_id = None
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("BEGIN")
        try:
            async with db.execute(
                "UPDATE users SET ref_join_paid = 1 WHERE user_id = ? AND COALESCE(ref_join_paid, 1) = 0 AND referrer_id IS NOT NULL RETURNING referrer_id",
                (user_id,)
            ) as cur:
                row = await cur.fetchone()
            if not row or not row[0]:
                await db.rollback()
                return
            ref_id = row[0]
            await db.execute(
                "UPDATE users SET balance = ROUND((balance + ?)::numeric, 2)::double precision, ref_earned = ROUND((COALESCE(ref_earned, 0) + ?)::numeric, 2)::double precision WHERE user_id = ?",
                (REF_JOIN_BONUS, REF_JOIN_BONUS, ref_id)
            )
            await db.commit()
        except Exception:
            await db.rollback()
            return
    try:
        await bot.send_message(
            ref_id,
            f"👥 <b>Yeni Dəvət Bonusu!</b>\n\nDəvət etdiyiniz istifadəçi qeydiyyatı tamamladı.\n🎁 Balansınıza: <b>+{REF_JOIN_BONUS:.2f} AZN</b> əlavə edildi.",
            parse_mode="HTML"
        )
    except Exception:
        pass

async def ensure_access(user_id: int, chat_id: int) -> dict | None:
    if MAINTENANCE_MODE and user_id not in ADMIN_IDS:
        await bot.send_message(chat_id, "🛠 <b>Texniki Baxım</b>\n\nBotda hazırda yenilənmə işləri aparılır. Zəhmət olmasa bir az sonra yenidən yoxlayın.", parse_mode="HTML")
        return None
    u = await get_user(user_id)
    t = TEXTS[u["lang"]]
    if u["is_banned"] and user_id not in ADMIN_IDS:
        await bot.send_message(chat_id, t["banned"])
        return None
    if not u["accepted_rules"] and user_id not in ADMIN_IDS:
        kb = InlineKeyboardMarkup()
        kb.row(InlineKeyboardButton(t["accept_btn"], callback_data="accept_rules"))
        await bot.send_message(chat_id, t["rules_title"], parse_mode="HTML", reply_markup=kb)
        return None
    if not await check_subscription(user_id):
        kb = InlineKeyboardMarkup()
        for key, label in (("req_channel", t["sub_btn"]), ("log_channel", "📢 OTP Kanalı")):
            ch = (await get_setting(key, "off")).strip()
            if ch and ch.lower() != "off" and not ch.startswith("-"):
                kb.row(InlineKeyboardButton(label, url=f"https://t.me/{ch.lstrip('@')}"))
        kb.row(InlineKeyboardButton(t["sub_check"], callback_data="check_sub"))
        await bot.send_message(chat_id, t["sub_req"], reply_markup=kb)
        return None
    if u.get("referrer_id") and u.get("ref_join_paid", 1) == 0:
        await process_ref_join_bonus(user_id)
        u["ref_join_paid"] = 1
    return u

# ================= GRIZZLY API (TIMEOUT + RETRY) =================
async def grizzly_request(params: dict, retries: int = 2) -> str:
    params["api_key"] = GRIZZLY_API_KEY
    timeout = aiohttp.ClientTimeout(total=15)
    for attempt in range(retries + 1):
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(GRIZZLY_URL, params=params) as resp:
                    if resp.status >= 500:
                        if attempt < retries:
                            await asyncio.sleep(1)
                            continue
                        return "ERROR_5XX"
                    return await resp.text()
        except (asyncio.TimeoutError, aiohttp.ClientError):
            if attempt < retries:
                await asyncio.sleep(1)
                continue
            return "ERROR_TIMEOUT"
    return "ERROR_UNKNOWN"

async def get_grizzly_balance() -> float | None:
    res = await grizzly_request({"action": "getBalance"})
    if res.startswith("ACCESS_BALANCE:"):
        try:
            return float(res.split(":")[1])
        except ValueError:
            return None
    return None

import time as _oos_time
_OOS_CACHE = {}

def is_oos(scode: str, cid: str) -> bool:
    exp = _OOS_CACHE.get(f"{scode}_{cid}", 0)
    if exp > _oos_time.time():
        return True
    _OOS_CACHE.pop(f"{scode}_{cid}", None)
    return False

def mark_oos(scode: str, cid: str, ttl: int = 3600):
    _OOS_CACHE[f"{scode}_{cid}"] = _oos_time.time() + ttl

async def get_service_prices(service: str) -> dict:
    text = await grizzly_request({"action": "getPrices", "service": service})
    try:
        return json.loads(text)
    except Exception:
        return {}


# ================= PEAKERR SMM API =================
smm_cache = {"data": [], "time": 0}

async def peakerr_request(params: dict, retries: int = 2):
    params["key"] = PEAKERR_API_KEY
    timeout = aiohttp.ClientTimeout(total=15)
    for attempt in range(retries + 1):
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(PEAKERR_URL, data=params) as resp:
                    if resp.status >= 500:
                        if attempt < retries:
                            await asyncio.sleep(1)
                            continue
                        return None
                    return await resp.json(content_type=None)
        except Exception:
            if attempt < retries:
                await asyncio.sleep(1)
                continue
            return None
    return None

async def get_peakerr_services():
    now = baku_now().timestamp()
    if smm_cache["data"] and now - smm_cache["time"] < 600:
        return smm_cache["data"]
    res = await peakerr_request({"action": "services"})
    if isinstance(res, list):
        smm_cache["data"] = res
        smm_cache["time"] = now
        return res
    return []

async def get_peakerr_balance():
    res = await peakerr_request({"action": "balance"})
    if isinstance(res, dict) and "balance" in res:
        return f"{round(float(res['balance']), 2)} {res.get('currency', 'USD')}"
    return "-"

SMM_PLATFORMS = {
    "📸 Instagram": "instagram",
    "🎵 TikTok": "tiktok",
    "✈️ Telegram": "telegram",
    "▶️ YouTube": "youtube"
}

@bot.callback_query_handler(func=lambda call: call.data == "smm_menu")
async def cb_smm_menu(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    kb = InlineKeyboardMarkup()
    for pname, pkey in SMM_PLATFORMS.items():
        kb.row(InlineKeyboardButton(pname, callback_data=f"smm_plat_{pkey}_0"))
    await safe_edit("📈 <b>SMM Platformasını seçin:</b>", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("smm_plat_"))
async def cb_smm_plat(call):
    if is_rate_limited(call.from_user.id, "smm_plat", 2.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 2 saniyə gözləyin...")
        return
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        return
    _, _, pkey, page_str = call.data.split("_")
    page = int(page_str)
    await bot.answer_callback_query(call.id, "⏳")
    services = await get_peakerr_services()
    filtered = [s for s in services if pkey in (s.get("category", "") + " " + s.get("name", "")).lower()]
    if not filtered:
        await bot.answer_callback_query(call.id, "❌ Xidmət tapılmadı.", show_alert=True)
        return

    per_page = 8
    start = page * per_page
    chunk = filtered[start:start + per_page]
    kb = InlineKeyboardMarkup()
    for s in chunk:
        rate_azn = round(float(s["rate"]) * USD_TO_AZN * MARGIN, 2)
        name_short = s["name"][:32] + "..." if len(s["name"]) > 32 else s["name"]
        kb.row(InlineKeyboardButton(f"{name_short} | {rate_azn} AZN/1k", callback_data=f"smm_srv_{s['service']}"))

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️", callback_data=f"smm_plat_{pkey}_{page-1}"))
    if start + per_page < len(filtered):
        nav.append(InlineKeyboardButton("➡️", callback_data=f"smm_plat_{pkey}_{page+1}"))
    if nav:
        kb.row(*nav)
    kb.row(InlineKeyboardButton("🔙", callback_data="smm_menu"))
    await safe_edit(f"📈 <b>{pkey.upper()} Xidmətləri (Səhifə {page+1}):</b>", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("smm_srv_"))
async def cb_smm_srv(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    sid = int(call.data.split("_")[2])
    services = await get_peakerr_services()
    srv = next((s for s in services if int(s["service"]) == sid), None)
    if not srv:
        await bot.answer_callback_query(call.id, "❌ Tapılmadı.", show_alert=True)
        return
    rate_azn = round(float(srv["rate"]) * USD_TO_AZN * MARGIN, 2)
    cost_azn_1k = round(float(srv["rate"]) * USD_TO_AZN, 2)
    user_states[call.from_user.id] = {
        "step": "smm_wait_link",
        "sid": sid,
        "sname": srv["name"],
        "rate_azn": rate_azn,
        "cost_azn_1k": cost_azn_1k,
        "min": int(srv["min"]),
        "max": int(srv["max"])
    }
    await bot.send_message(
        call.message.chat.id,
        f"📌 <b>{html.escape(srv['name'])}</b>\n💵 1000 ədəd: <b>{rate_azn} AZN</b>\n📊 Min: {srv['min']} | Max: {srv['max']}\n\n🔗 Zəhmət olmasa <b>linki</b> göndərin:",
        parse_mode="HTML"
    )
    await bot.answer_callback_query(call.id)

async def smm_watcher_loop():
    while True:
        await asyncio.sleep(120)
        try:
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute("SELECT order_id, user_id, quantity, price FROM smm_orders WHERE status IN ('Pending', 'In progress', 'Processing')") as cur:
                    rows = await cur.fetchall()
            if not rows:
                continue
            ids_str = ",".join(str(r[0]) for r in rows[:100])
            res = await peakerr_request({"action": "status", "orders": ids_str})
            if not isinstance(res, dict):
                continue
            for oid, uid, qty, price in rows[:100]:
                info = res.get(str(oid))
                if not isinstance(info, dict) or "status" not in info:
                    continue
                st = info["status"]
                if st == "Completed":
                    async with aiosqlite.connect(DB_PATH) as db:
                        await db.execute("UPDATE smm_orders SET status = 'Completed' WHERE order_id = ?", (oid,))
                        await db.commit()
                    try:
                        await bot.send_message(uid, f"✅ SMM Sifariş #{oid} tamamlandı!")
                    except Exception:
                        pass
                elif st == "Canceled":
                    async with aiosqlite.connect(DB_PATH) as db:
                        cur = await db.execute("UPDATE smm_orders SET status = 'Canceled' WHERE order_id = ? AND status IN ('Pending', 'In progress', 'Processing')", (oid,))
                        await db.commit()
                    if cur.rowcount > 0:
                        await update_balance(uid, price)
                        try:
                            await bot.send_message(uid, f"❌ SMM Sifariş #{oid} ləğv edildi. {price} AZN balansınıza qaytarıldı.")
                        except Exception:
                            pass
                elif st == "Partial":
                    remains = int(float(info.get("remains") or 0))
                    refund = round(price * (remains / qty), 2) if qty > 0 else 0.0
                    async with aiosqlite.connect(DB_PATH) as db:
                        cur = await db.execute("UPDATE smm_orders SET status = 'Partial' WHERE order_id = ? AND status IN ('Pending', 'In progress', 'Processing')", (oid,))
                        await db.commit()
                    if cur.rowcount > 0:
                        if refund > 0:
                            await update_balance(uid, refund)
                        try:
                            await bot.send_message(uid, f"⚠️ SMM Sifariş #{oid} yarımçıq tamamlandı. Qalan {refund} AZN qaytarıldı.")
                        except Exception:
                            pass
        except Exception:
            pass


@bot.callback_query_handler(func=lambda call: call.data.startswith("smm_check_"))
async def cb_smm_check(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    if is_rate_limited(call.from_user.id, "smm_chk", 3.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 3 saniyə gözləyin...")
        return
    oid = int(call.data.split("_")[2])
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, quantity, price, status FROM smm_orders WHERE order_id = ?", (oid,)) as cur:
            row = await cur.fetchone()
    if not row or row[0] != call.from_user.id:
        await bot.answer_callback_query(call.id, "❌ Sifariş tapılmadı.", show_alert=True)
        return
    uid, qty, price, old_st = row
    res = await peakerr_request({"action": "status", "order": oid})
    if not isinstance(res, dict) or "status" not in res:
        await bot.answer_callback_query(call.id, "❌ Statusu yoxlamaq mümkün olmadı.", show_alert=True)
        return
    st = res["status"]
    remains = res.get("remains", "-")
    if st != old_st:
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute("UPDATE smm_orders SET status = ? WHERE order_id = ? AND status = ?", (st, oid, old_st))
            await db.commit()
        if cur.rowcount > 0:
            if st == "Canceled" and old_st in ("Pending", "In progress", "Processing"):
                await update_balance(uid, price)
            elif st == "Partial" and old_st in ("Pending", "In progress", "Processing"):
                try:
                    rem_i = int(float(remains))
                except Exception:
                    rem_i = 0
                refund = round(price * (rem_i / qty), 2) if qty > 0 and rem_i > 0 else 0.0
                if refund > 0:
                    await update_balance(uid, refund)
    await bot.answer_callback_query(call.id, f"📊 Sifariş #{oid}\nStatus: {st}\nQalıq: {remains}", show_alert=True)

@bot.callback_query_handler(func=lambda call: call.data.startswith("smm_refill_"))
async def cb_smm_refill(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    oid = int(call.data.split("_")[2])
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id FROM smm_orders WHERE order_id = ?", (oid,)) as cur:
            row = await cur.fetchone()
    if not row or row[0] != call.from_user.id:
        await bot.answer_callback_query(call.id, "❌ Sifariş tapılmadı.", show_alert=True)
        return
    res = await peakerr_request({"action": "refill", "order": oid})
    if isinstance(res, dict) and "refill" in res:
        await bot.answer_callback_query(call.id, "✅ Bərpa (Refill) sorğusu göndərildi!", show_alert=True)
    else:
        err = res.get("error", "Bu xidmətdə refill aktiv deyil və ya vaxtı çatmayıb.") if isinstance(res, dict) else "API xətası"
        await bot.answer_callback_query(call.id, f"❌ {err}", show_alert=True)

@bot.callback_query_handler(func=lambda call: call.data.startswith("smm_cancel_"))
async def cb_smm_cancel(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    oid = int(call.data.split("_")[2])
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id FROM smm_orders WHERE order_id = ?", (oid,)) as cur:
            row = await cur.fetchone()
    if not row or row[0] != call.from_user.id:
        await bot.answer_callback_query(call.id, "❌ Sifariş tapılmadı.", show_alert=True)
        return
    res = await peakerr_request({"action": "cancel", "orders": str(oid)})
    if isinstance(res, list) and len(res) > 0:
        item = res[0]
        if item.get("cancel") == 1:
            await bot.answer_callback_query(call.id, "✅ Ləğv sorğusu göndərildi! Təsdiqlənəndə pul qayıdacaq.", show_alert=True)
        else:
            err = item.get("cancel", {}).get("error", "Ləğv etmək mümkün deyil.") if isinstance(item.get("cancel"), dict) else "Ləğv edilə bilməz."
            await bot.answer_callback_query(call.id, f"❌ {err}", show_alert=True)
    else:
        await bot.answer_callback_query(call.id, "❌ API xətası.", show_alert=True)


# ================= TEMP MAIL (MAIL.TM) =================
import random, string

async def mailtm_create():
    timeout = aiohttp.ClientTimeout(total=15)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get("https://api.mail.tm/domains") as r:
                d = await r.json()
                domains = d.get("hydra:member", [])
                if not domains:
                    return None, None
                domain = domains[0]["domain"]
            rand_user = "zeon" + "".join(random.choices(string.ascii_lowercase + string.digits, k=6))
            email = f"{rand_user}@{domain}"
            pwd = "".join(random.choices(string.ascii_letters + string.digits, k=12))
            async with session.post("https://api.mail.tm/accounts", json={"address": email, "password": pwd}) as r:
                if r.status not in (200, 201):
                    return None, None
            async with session.post("https://api.mail.tm/token", json={"address": email, "password": pwd}) as r:
                t_data = await r.json()
                token = t_data.get("token")
                return email, token
    except Exception:
        return None, None

async def mailtm_messages(token: str):
    timeout = aiohttp.ClientTimeout(total=15)
    headers = {"Authorization": f"Bearer {token}"}
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            async with session.get("https://api.mail.tm/messages") as r:
                if r.status != 200:
                    return []
                data = await r.json()
                msgs = data.get("hydra:member", [])
                result = []
                for m in msgs[:5]:
                    mid = m["id"]
                    async with session.get(f"https://api.mail.tm/messages/{mid}") as mr:
                        full = await mr.json()
                        result.append({
                            "from": full.get("from", {}).get("address", "Naməlum"),
                            "subject": full.get("subject", "Başlıqsız"),
                            "text": full.get("text") or full.get("intro") or ""
                        })
                return result
    except Exception:
        return []

async def get_user_lang(uid):
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT lang FROM users WHERE user_id = ?", (uid,))
        row = await cur.fetchone()
        return row[0] if row and row[0] in TEXTS else "az"

@bot.callback_query_handler(func=lambda call: call.data == "tool_video")
async def cb_tool_video(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    user_states[call.from_user.id] = {"step": "waiting_video_link"}
    await bot.answer_callback_query(call.id)
    await bot.send_message(
        call.message.chat.id,
        TEXTS[await get_user_lang(call.from_user.id)].get("vid_prompt", "Link:"),
        parse_mode="HTML"
    )

@bot.callback_query_handler(func=lambda call: call.data in ("dl_vid", "dl_mp3"))
async def cb_dl_media(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    uid = call.from_user.id
    if is_rate_limited(uid, "dl_media", 4.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 4 saniyə gözləyin...")
        return
    st = user_states.get(uid)
    if not st or "video_url" not in st:
        await bot.answer_callback_query(call.id, "❌ Link tapılmadı. Yenidən göndərin.", show_alert=True)
        return
    url = st["video_url"]
    is_audio = (call.data == "dl_mp3")
    await bot.answer_callback_query(call.id, "⏳ Yüklənir...")
    wait_msg = await bot.send_message(call.message.chat.id, TEXTS[await get_user_lang(uid)].get("vid_wait", "⏳..."))

    try:
        timeout = aiohttp.ClientTimeout(total=25)
        # TikTok üçün sürətli və loqosuz TikWM API
        if "tiktok.com" in url.lower():
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post("https://www.tikwm.com/api/", data={"url": url}) as r:
                    res = await r.json()
            if res.get("code") == 0 and res.get("data"):
                data = res["data"]
                media_url = data.get("music") if is_audio else data.get("play")
                if media_url:
                    if is_audio:
                        await bot.send_audio(call.message.chat.id, media_url, caption="🎵 @ZEONnumberbot")
                    else:
                        await bot.send_video(call.message.chat.id, media_url, caption="🎬 @ZEONnumberbot")
                    await bot.delete_message(call.message.chat.id, wait_msg.message_id)
                    return

        # Instagram Reels və digər linklər üçün yt-dlp
        from urllib.parse import urlparse
        host = (urlparse(url).hostname or "").lower()
        if not host or host in ("localhost", "127.0.0.1", "0.0.0.0") or host.startswith(("10.", "192.168.", "169.254.", "172.")):
            await safe_edit("❌ Etibarsız link.", call.message.chat.id, wait_msg.message_id)
            return
        fmt = "bestaudio/best" if is_audio else "best[ext=mp4]/best"
        proc = await asyncio.create_subprocess_exec(
            "yt-dlp", "-g", "-f", fmt, "--no-playlist", "--no-warnings", "--", url,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )
        try:
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=20)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            raise
        direct_url = stdout.decode().strip().splitlines()[0] if stdout else ""
        if direct_url:
            if is_audio:
                await bot.send_audio(call.message.chat.id, direct_url, caption="🎵 @ZEONnumberbot")
            else:
                await bot.send_video(call.message.chat.id, direct_url, caption="🎬 @ZEONnumberbot")
            await bot.delete_message(call.message.chat.id, wait_msg.message_id)
            return

        await safe_edit(TEXTS[await get_user_lang(uid)].get("vid_fail", "❌ Failed"), call.message.chat.id, wait_msg.message_id)
    except Exception:
        await safe_edit("❌ Yükləmə zamanı xəta baş verdi. Bir az sonra yenidən yoxlayın.", call.message.chat.id, wait_msg.message_id)

@bot.callback_query_handler(func=lambda call: call.data == "tool_bin")
async def cb_tool_bin(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    user_states[call.from_user.id] = {"step": "waiting_bin"}
    await bot.answer_callback_query(call.id)
    await bot.send_message(call.message.chat.id, TEXTS[await get_user_lang(call.from_user.id)].get("bin_prompt", "BIN:"), parse_mode="HTML")

@bot.callback_query_handler(func=lambda call: call.data == "tmail_create")
async def cb_tmail_create(call):
    if is_rate_limited(call.from_user.id, "tmail_c", 3.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 3 saniyə gözləyin...")
        return
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        return
    uid = call.from_user.id
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "UPDATE users SET balance = ROUND((balance - ?)::numeric, 2)::double precision WHERE user_id = ? AND balance >= ?",
            (TEMP_MAIL_PRICE, uid, TEMP_MAIL_PRICE)
        )
        if cur.rowcount == 0:
            await bot.answer_callback_query(call.id, f"❌ Balans kifayət deyil! Qiymət: {TEMP_MAIL_PRICE} AZN", show_alert=True)
            return
        await db.commit()
    await bot.answer_callback_query(call.id, "⏳ E-poçt yaradılır...")
    email, token = await mailtm_create()
    if not email or not token:
        await update_balance(uid, TEMP_MAIL_PRICE)
        await bot.send_message(call.message.chat.id, "❌ Xidmət müvəqqəti əlçatan deyil. Bir az sonra yoxlayın.")
        return
    now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO temp_emails (user_id, email, token, created_at) VALUES (?, ?, ?, ?)",
            (uid, email, token, now_str)
        )
        mail_id = cur.lastrowid
        await db.commit()
    kb = InlineKeyboardMarkup()
    kb.row(
        InlineKeyboardButton("🔄 Gələn Qutunu Yoxla", callback_data=f"tmail_check_{mail_id}"),
        InlineKeyboardButton("🗑 Sil", callback_data=f"tmail_del_{mail_id}")
    )
    await safe_edit(
        f"📧 <b>Müvəqqəti E-poçt Hazırdır!</b>\n\n📬 Ünvan: <code>{email}</code>\n💵 Çıxılan məbləğ: <b>{TEMP_MAIL_PRICE} AZN</b>\n\n<i>Kod gəldikdən sonra aşağıdakı düymə ilə yoxlayın:</i>",
        call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("tmail_check_"))
async def cb_tmail_check(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    if is_rate_limited(call.from_user.id, "tmail_chk", 3.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 3 saniyə gözləyin...")
        return
    mail_id = int(call.data.split("_")[2])
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, email, token FROM temp_emails WHERE id = ?", (mail_id,)) as cur:
            row = await cur.fetchone()
    if not row or row[0] != call.from_user.id:
        await bot.answer_callback_query(call.id, "❌ E-poçt tapılmadı və ya silinib.", show_alert=True)
        return
    await bot.answer_callback_query(call.id, "🔄 Yoxlanılır...")
    msgs = await mailtm_messages(row[2])
    if not msgs:
        await bot.send_message(call.message.chat.id, f"📭 <code>{row[1]}</code> qutusu hələ boşdur. 10-15 saniyə sonra yenidən yoxlayın.", parse_mode="HTML")
        return
    txt = f"📬 <b>{row[1]} — Gələn Məktublar:</b>\n\n"
    for m in msgs:
        body = m["text"][:500] + "..." if len(m["text"]) > 500 else m["text"]
        txt += f"👤 <b>Kimdən:</b> {html.escape(m['from'])}\n📌 <b>Mövzu:</b> {html.escape(m['subject'])}\n💬 <b>Mətn:</b>\n<code>{html.escape(body)}</code>\n{'─'*20}\n"
    await bot.send_message(call.message.chat.id, txt, parse_mode="HTML")

@bot.callback_query_handler(func=lambda call: call.data.startswith("tmail_del_"))
async def cb_tmail_del(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    mail_id = int(call.data.split("_")[2])
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM temp_emails WHERE id = ? AND user_id = ?", (mail_id, call.from_user.id))
        await db.commit()
    await safe_edit("🗑 Müvəqqəti e-poçt silindi.", call.message.chat.id, call.message.message_id)


# ================= PİLLƏLİ REFERRAL SİSTEMİ =================
def get_ref_percent(ref_count: int) -> float:
    if ref_count <= 10:
        return 0.05
    elif ref_count <= 30:
        return 0.10
    return 0.15

async def give_ref_deposit_bonus(user_id: int, deposit_amount: float):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT referrer_id FROM users WHERE user_id = ?", (user_id,)) as cur:
            row = await cur.fetchone()
        if not row or not row[0]:
            return
        ref_id = row[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE referrer_id = ? AND COALESCE(ref_join_paid, 1) = 1", (ref_id,)) as cur:
            cnt_row = await cur.fetchone()
        ref_count = cnt_row[0] if cnt_row else 1
        pct = get_ref_percent(ref_count)
        bonus = round(deposit_amount * pct, 2)
        if bonus <= 0:
            return
        await db.execute(
            "UPDATE users SET balance = ROUND((balance + ?)::numeric, 2)::double precision, ref_earned = ROUND((COALESCE(ref_earned, 0) + ?)::numeric, 2)::double precision WHERE user_id = ?",
            (bonus, bonus, ref_id)
        )
        await db.commit()
    try:
        await bot.send_message(
            ref_id,
            f"💸 <b>Referral Depozit Bonusu!</b>\n\nDəvət etdiyiniz istifadəçi <b>{deposit_amount} AZN</b> balans artırdı.\n📊 Sizin dərəcəniz ({ref_count} dəvət): <b>{int(pct*100)}%</b>\n🎁 Qazancınız: <b>+{bonus} AZN</b>",
            parse_mode="HTML"
        )
    except Exception:
        pass


# ================= CRYPTOBOT & TELEGRAM STARS =================
receipt_cooldown = {}

async def cryptobot_create_invoice(amount_azn: float, uid: int = 0):
    amount_usd = round(amount_azn / USD_TO_AZN, 2)
    if amount_usd < 0.1:
        amount_usd = 0.1
    headers = {"Crypto-Pay-API-Token": CRYPTO_PAY_TOKEN}
    payload = {
        "currency_type": "fiat",
        "fiat": "USD",
        "amount": str(amount_usd),
        "accepted_assets": "USDT,TON,BTC,ETH",
        "description": f"ZEON Bot Balans ({amount_azn} AZN)",
        "payload": f"crypto_{uid}_{amount_azn}"
    }
    timeout = aiohttp.ClientTimeout(total=15)
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            async with session.post("https://pay.crypt.bot/api/createInvoice", json=payload) as r:
                data = await r.json()
                if data.get("ok"):
                    return data["result"]
                print("CryptoBot API xətası:", data)
    except Exception as e:
        print("CryptoBot əlaqə xətası:", e)
    return None

async def cryptobot_check_invoice(invoice_id: int):
    headers = {"Crypto-Pay-API-Token": CRYPTO_PAY_TOKEN}
    timeout = aiohttp.ClientTimeout(total=15)
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            async with session.get(f"https://pay.crypt.bot/api/getInvoices?invoice_ids={invoice_id}") as r:
                data = await r.json()
                if data.get("ok") and data["result"]["items"]:
                    return data["result"]["items"][0]
    except Exception:
        pass
    return None

async def send_card_payment_instructions(chat_id: int, uid: int, raw_amount: float):
    today = baku_now().strftime("%Y-%m-%d")
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM payments WHERE user_id = ? AND status = 'PENDING'", (uid,)) as cur:
            pending_cnt = (await cur.fetchone())[0] or 0
        if pending_cnt > 0:
            await bot.send_message(chat_id, "⏳ Artıq yoxlanışda olan kart ödənişi sorğunuz var. Admin təsdiqlədikdən sonra yeni ödəniş edə bilərsiniz.")
            return
        async with db.execute("SELECT SUM(amount) FROM payments WHERE user_id = ? AND status IN ('PENDING', 'APPROVED') AND created_at LIKE ?", (uid, f"{today}%")) as cur:
            today_dep = (await cur.fetchone())[0] or 0.0
        async with db.execute("SELECT amount FROM payments WHERE status = 'PENDING'") as cur:
            active_amounts = {round(float(r[0]), 2) for r in await cur.fetchall() if r[0] is not None}

    if not math.isfinite(raw_amount) or raw_amount < MIN_DEPOSIT or today_dep + raw_amount > DAILY_DEPOSIT_LIMIT:
        await bot.send_message(chat_id, f"❌ Məbləğ {MIN_DEPOSIT} AZN-dən az və ya günlük limitdən ({DAILY_DEPOSIT_LIMIT} AZN) çox ola bilməz.")
        return

    amount = round(raw_amount, 2)
    if amount == int(amount) or amount in active_amounts:
        start_k = (uid % 19) + 1
        offsets = [((start_k + i - 1) % 49) + 1 for i in range(49)]
        for k in offsets:
            cand = round(amount + (k / 100.0), 2)
            if cand not in active_amounts and today_dep + cand <= DAILY_DEPOSIT_LIMIT:
                amount = cand
                break

    raw_cards = (await get_setting("card_number")) or ""
    cards = [c.strip() for c in raw_cards.replace("\n", ";").split(";") if c.strip()]
    chosen_card = html.escape(random.choice(cards) if cards else raw_cards)

    user_states[uid] = {"step": "waiting_proof", "amount": amount}
    kb = InlineKeyboardMarkup()
    kb.row(InlineKeyboardButton("❌ Ödənişi Ləğv Et", callback_data="card_pay_cancel"))
    await bot.send_message(
        chat_id,
        f"💳 <b>Kartla Balans Artımı</b>\n\n"
        f"🏦 Kart: <code>{chosen_card}</code>\n"
        f"💵 Köçürüləcək dəqiq məbləğ: <b>{amount:.2f} AZN</b>\n\n"
        f"⚠️ <i>Ödənişin dərhal tanınması üçün qəpik hissəsi daxil olmaqla <b>dəqiq {amount:.2f} AZN</b> köçürün.</i>\n\n"
        f"📸 Köçürmədən sonra <b>qəbz (çek) şəklini və ya PDF faylını</b> bura göndərin:",
        parse_mode="HTML",
        reply_markup=kb
    )

@bot.callback_query_handler(func=lambda call: call.data == "pay_menu_card")
async def cb_pay_card_menu(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    uid = call.from_user.id
    today = baku_now().strftime("%Y-%m-%d")
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM payments WHERE user_id = ? AND status = 'PENDING'", (uid,)) as cur:
            pending_cnt = (await cur.fetchone())[0] or 0
        if pending_cnt > 0:
            await bot.answer_callback_query(call.id, "⏳ Artıq yoxlanışda olan ödənişiniz var!", show_alert=True)
            return
        async with db.execute("SELECT SUM(amount) FROM payments WHERE user_id = ? AND status IN ('PENDING', 'APPROVED') AND created_at LIKE ?", (uid, f"{today}%")) as cur:
            today_dep = (await cur.fetchone())[0] or 0.0
    if today_dep >= DAILY_DEPOSIT_LIMIT:
        await bot.answer_callback_query(call.id, f"⚠️ Gündəlik limit ({DAILY_DEPOSIT_LIMIT} AZN) dolub.", show_alert=True)
        return
    user_states[uid] = {"step": "waiting_amount", "today_dep": today_dep}
    kb = InlineKeyboardMarkup()
    kb.row(
        InlineKeyboardButton("💳 3 AZN", callback_data="card_amt_3"),
        InlineKeyboardButton("💳 5 AZN", callback_data="card_amt_5"),
    )
    kb.row(
        InlineKeyboardButton("💳 10 AZN", callback_data="card_amt_10"),
        InlineKeyboardButton("💳 20 AZN", callback_data="card_amt_20"),
    )
    kb.row(InlineKeyboardButton("❌ Ləğv et", callback_data="card_pay_cancel"))
    await bot.answer_callback_query(call.id)
    await bot.send_message(
        call.message.chat.id,
        f"💳 <b>Kartla Ödəniş</b>\n\nAşağıdan hazır məbləğ seçin və ya istədiyiniz məbləği (AZN) yazın (Min: {MIN_DEPOSIT} AZN):",
        parse_mode="HTML",
        reply_markup=kb
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("card_amt_"))
async def cb_pay_card_quick_amount(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    if is_rate_limited(call.from_user.id, "card_amt", 2.0):
        await bot.answer_callback_query(call.id, "⏳ Gözləyin...")
        return
    amt = float(call.data.split("_")[2])
    await bot.answer_callback_query(call.id)
    await send_card_payment_instructions(call.message.chat.id, call.from_user.id, amt)

@bot.callback_query_handler(func=lambda call: call.data == "card_pay_cancel")
async def cb_pay_card_cancel(call):
    user_states.pop(call.from_user.id, None)
    await bot.answer_callback_query(call.id, "❌ Ləğv edildi")
    await safe_edit("❌ Kartla ödəniş ləğv edildi.", call.message.chat.id, call.message.message_id)

@bot.callback_query_handler(func=lambda call: call.data == "pay_menu_crypto")
async def cb_pay_crypto_menu(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    kb = InlineKeyboardMarkup()
    kb.row(
        InlineKeyboardButton("💎 3 AZN", callback_data="pcrypto_3"),
        InlineKeyboardButton("💎 5 AZN", callback_data="pcrypto_5")
    )
    kb.row(
        InlineKeyboardButton("💎 10 AZN", callback_data="pcrypto_10"),
        InlineKeyboardButton("💎 20 AZN", callback_data="pcrypto_20")
    )
    await safe_edit("💎 <b>CryptoBot (USDT / TON / BTC)</b>\n\nArtırmaq istədiyiniz məbləği seçin:", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("pcrypto_"))
async def cb_pay_crypto_create(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    if is_rate_limited(call.from_user.id, "pcrypto", 3.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 3 saniyə gözləyin...")
        return
    amt = float(call.data.split("_")[1])
    await bot.answer_callback_query(call.id, "⏳ Faktura yaradılır...")
    inv = await cryptobot_create_invoice(amt, call.from_user.id)
    if not inv:
        await bot.send_message(call.message.chat.id, "❌ CryptoBot ilə əlaqə xətası. Bir az sonra yoxlayın.")
        return
    inv_id = inv["invoice_id"]
    pay_url = inv["bot_invoice_url"]
    kb = InlineKeyboardMarkup()
    kb.row(InlineKeyboardButton("💳 Ödəniş Et (CryptoBot)", url=pay_url))
    kb.row(InlineKeyboardButton("✅ Ödədim / Yoxla", callback_data=f"ccheck_{inv_id}_{amt}"))
    await safe_edit(
        f"💎 <b>Kripto Ödəniş Fakturası</b>\n\n💵 Məbləğ: <b>{amt} AZN</b>\n🆔 Faktura: <code>#{inv_id}</code>\n\n1️⃣ Aşağıdakı düymə ilə ödənişi edin.\n2️⃣ Sonra <b>Ödədim / Yoxla</b> düyməsini basın.",
        call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("ccheck_"))
async def cb_pay_crypto_check(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    if is_rate_limited(call.from_user.id, "ccheck", 3.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 3 saniyə gözləyin...")
        return
    parts = call.data.split("_")
    if len(parts) < 2 or not parts[1].isdigit():
        await bot.answer_callback_query(call.id, "❌ Yanlış faktura.", show_alert=True)
        return
    inv_id = int(parts[1])
    uid = call.from_user.id
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT 1 FROM paid_invoices WHERE invoice_id = ?", (f"crypto_{inv_id}",)) as cur:
            if await cur.fetchone():
                await bot.answer_callback_query(call.id, "✅ Bu ödəniş artıq balansa əlavə edilib.", show_alert=True)
                return
    inv = await cryptobot_check_invoice(inv_id)
    if not inv:
        await bot.answer_callback_query(call.id, "❌ Yoxlama xətası.", show_alert=True)
        return
    if inv.get("status") == "paid":
        pl = inv.get("payload") or ""
        pl_parts = pl.split("_")
        if len(pl_parts) != 3 or pl_parts[0] != "crypto" or not pl_parts[1].isdigit() or int(pl_parts[1]) != uid:
            await bot.answer_callback_query(call.id, "❌ Bu faktura sizə aid deyil.", show_alert=True)
            return
        amt = float(pl_parts[2])
        if amt <= 0:
            await bot.answer_callback_query(call.id, "❌ Yanlış məbləğ.", show_alert=True)
            return
        now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
        try:
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute("BEGIN")
                try:
                    cur = await db.execute("INSERT OR IGNORE INTO paid_invoices (invoice_id, user_id, amount, method, created_at) VALUES (?, ?, ?, 'cryptobot', ?)", (f"crypto_{inv_id}", uid, amt, now_str))
                    if cur.rowcount == 0:
                        await db.rollback()
                        await bot.answer_callback_query(call.id, "✅ Bu ödəniş artıq balansa əlavə edilib.", show_alert=True)
                        return
                    await db.execute("UPDATE users SET balance = ROUND((balance + ?)::numeric, 2)::double precision WHERE user_id = ?", (amt, uid))
                    await db.commit()
                except Exception:
                    await db.rollback()
                    raise
        except Exception:
            await bot.answer_callback_query(call.id, "❌ Bazaya yazılarkən xəta baş verdi. Adminə yazın.", show_alert=True)
            return
        if "give_ref_deposit_bonus" in globals():
            await give_ref_deposit_bonus(uid, amt)
        await safe_edit(f"✅ <b>Ödəniş Təsdiqləndi!</b>\n💰 Balansınıza <b>+{amt} AZN</b> əlavə edildi.", call.message.chat.id, call.message.message_id, parse_mode="HTML")
    else:
        await bot.answer_callback_query(call.id, "⏳ Ödəniş hələ tamamlanmayıb. Ödədikdən sonra yenidən basın.", show_alert=True)

@bot.callback_query_handler(func=lambda call: call.data == "pay_menu_stars")
async def cb_pay_stars_menu(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    kb = InlineKeyboardMarkup()
    kb.row(
        InlineKeyboardButton(f"⭐️ 3 AZN ({3*STARS_PER_AZN} ⭐️)", callback_data="pstars_3"),
        InlineKeyboardButton(f"⭐️ 5 AZN ({5*STARS_PER_AZN} ⭐️)", callback_data="pstars_5")
    )
    kb.row(
        InlineKeyboardButton(f"⭐️ 10 AZN ({10*STARS_PER_AZN} ⭐️)", callback_data="pstars_10"),
        InlineKeyboardButton(f"⭐️ 20 AZN ({20*STARS_PER_AZN} ⭐️)", callback_data="pstars_20")
    )
    await safe_edit("⭐️ <b>Telegram Stars (Avtomatik)</b>\n\nArtırmaq istədiyiniz məbləği seçin:", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("pstars_"))
async def cb_pay_stars_send(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    amt = int(call.data.split("_")[1])
    stars = amt * STARS_PER_AZN
    await bot.answer_callback_query(call.id)
    await bot.send_invoice(
        call.message.chat.id,
        title=f"ZEON Balans: {amt} AZN",
        description=f"Bot balansınıza {amt} AZN əlavə olunacaq.",
        invoice_payload=f"stars_{call.from_user.id}_{amt}",
        provider_token="",
        currency="XTR",
        prices=[LabeledPrice(label=f"{amt} AZN Balans", amount=stars)]
    )


@bot.message_handler(content_types=['refunded_payment'])
async def refunded_payment_handler(message):
    charge_id = message.refunded_payment.telegram_payment_charge_id
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, amount FROM paid_invoices WHERE invoice_id = ?", (charge_id,)) as cur:
            row = await cur.fetchone()
        if row:
            uid, amt = row
            await db.execute("UPDATE users SET balance = GREATEST(0.0, ROUND((balance - ?)::numeric, 2)::double precision), is_banned = 1 WHERE user_id = ?", (amt, uid))
            await db.commit()
            try:
                await bot.send_message(uid, "🚫 Ödəniş geri qaytarıldığı (Chargeback) üçün hesabınız avtomatik bloklandı.")
            except Exception:
                pass
            if "ADMIN_IDS" in globals():
                for adm in ADMIN_IDS:
                    try:
                        await bot.send_message(adm, f"⚠️ <b>CHARGEBACK AŞKARLANDI!</b>\n👤 İstifadəçi: <code>{uid}</code>\n💵 Məbləğ: <b>{amt} AZN</b>\n🔨 İstifadəçi avtomatik ban edildi!", parse_mode="HTML")
                    except Exception:
                        pass

@bot.pre_checkout_query_handler(func=lambda query: True)
async def pre_checkout_handler(pre_checkout_query):
    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=True)

@bot.message_handler(content_types=['successful_payment'])
async def successful_payment_handler(message):
    payload = message.successful_payment.invoice_payload
    if payload.startswith("stars_"):
        _, uid_str, amt_str = payload.split("_")
        uid = int(uid_str)
        amt = float(amt_str)
        charge_id = message.successful_payment.telegram_payment_charge_id
        now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("BEGIN")
            try:
                cur = await db.execute(
                    "INSERT OR IGNORE INTO paid_invoices (invoice_id, user_id, amount, method, created_at) VALUES (?, ?, ?, 'stars', ?)",
                    (charge_id, uid, amt, now_str)
                )
                if cur.rowcount == 0:
                    await db.rollback()
                    return
                await db.execute("UPDATE users SET balance = ROUND((balance + ?)::numeric, 2)::double precision WHERE user_id = ?", (amt, uid))
                await db.commit()
            except Exception as e:
                await db.rollback()
                logging.exception("Stars DB xətası: %s", e)
                for adm in ADMIN_IDS:
                    try:
                        await bot.send_message(adm, f"⚠️ <b>Stars DB Xətası!</b>\n👤 <code>{uid}</code> | 💵 {amt} AZN\n🆔 <code>{charge_id}</code>", parse_mode="HTML")
                    except Exception:
                        pass
                return
        if "give_ref_deposit_bonus" in globals():
            await give_ref_deposit_bonus(uid, amt)
        await bot.send_message(message.chat.id, f"✅ <b>Telegram Stars Ödənişi Uğurlu!</b>\n💰 Balansınıza <b>+{amt} AZN</b> əlavə edildi.", parse_mode="HTML")


# ================= GÜNDƏLİK QAZANC HESABATI =================
async def build_daily_report_text():
    today_str = baku_now().strftime("%Y-%m-%d")
    orders_cnt = 0
    orders_sum = 0.0
    dep_cnt = 0
    dep_sum = 0.0
    total_users = 0

    async with aiosqlite.connect(DB_PATH) as db:
        try:
            async with db.execute("SELECT COUNT(*), COALESCE(SUM(price), 0) FROM orders WHERE created_at LIKE ?", (f"{today_str}%",)) as cur:
                r = await cur.fetchone()
                if r:
                    orders_cnt, orders_sum = r[0], round(float(r[1]), 2)
        except Exception:
            pass
        try:
            async with db.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM paid_invoices WHERE created_at LIKE ?", (f"{today_str}%",)) as cur:
                r = await cur.fetchone()
                if r:
                    dep_cnt, dep_sum = r[0], round(float(r[1]), 2)
        except Exception:
            pass
        try:
            async with db.execute("SELECT COUNT(*) FROM users") as cur:
                r = await cur.fetchone()
                if r:
                    total_users = r[0]
        except Exception:
            pass

    return (
        f"📊 <b>Gündəlik Hesabat ({today_str})</b>\n\n"
        f"🛒 <b>Nömrə / Sifarişlər:</b> {orders_cnt} ədəd ({orders_sum} AZN)\n"
        f"💳 <b>Avtomatik Depozitlər:</b> {dep_cnt} ədəd ({dep_sum} AZN)\n"
        f"👥 <b>Ümumi İstifadəçi:</b> {total_users} nəfər"
    )

@bot.message_handler(commands=['hesabat'])
async def cmd_daily_report(message):
    if "ADMIN_IDS" in globals() and message.from_user.id not in ADMIN_IDS:
        return
    txt = await build_daily_report_text()
    await bot.send_message(message.chat.id, txt, parse_mode="HTML")

async def daily_report_loop():
    last_sent_date = None
    while True:
        try:
            now = baku_now()
            today_str = now.strftime("%Y-%m-%d")
            if now.hour == 23 and now.minute == 55 and last_sent_date != today_str:
                last_sent_date = today_str
                txt = await build_daily_report_text()
                if "ADMIN_IDS" in globals():
                    for adm in ADMIN_IDS:
                        try:
                            await bot.send_message(adm, txt, parse_mode="HTML")
                        except Exception:
                            pass
        except Exception:
            pass
        await asyncio.sleep(30)


# ================= 1-KLİKLƏ TƏKRAR SİFARİŞ =================
@bot.message_handler(commands=['tekrarla'])
async def cmd_repeat_order(message):
    if not await ensure_access(message.from_user.id, message.chat.id):
        return
    uid = message.from_user.id
    async with aiosqlite.connect(DB_PATH) as db:
        try:
            async with db.execute(
                "SELECT service, country_id, price FROM orders WHERE user_id = ? ORDER BY created_at DESC LIMIT 1",
                (uid,)
            ) as cur:
                row = await cur.fetchone()
        except Exception:
            row = None

    if not row:
        await bot.send_message(message.chat.id, "📭 Hələ heç bir sifarişiniz yoxdur.")
        return

    service, country_id, price = row
    kb = InlineKeyboardMarkup()
    kb.row(InlineKeyboardButton(f"🔄 Təkrarla ({price} AZN)", callback_data=f"repeat_buy_{service}_{country_id}"))
    await bot.send_message(
        message.chat.id,
        f"🕒 <b>Son Sifarişiniz:</b>\n\n📱 Xidmət: <b>{service}</b>\n🌍 Ölkə ID: <code>{country_id}</code>\n💵 Qiymət: <b>{price} AZN</b>\n\nTəkrar almaq üçün düyməyə basın:",
        parse_mode="HTML",
        reply_markup=kb
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("repeat_buy_"))
async def cb_repeat_buy(call):
    parts = call.data.split("_", 3)
    if len(parts) < 4:
        return
    service, country_id = parts[2], parts[3]
    await bot.answer_callback_query(call.id, "⏳ Sifariş hazırlanır...")
    call.data = f"cnt_{service}_{country_id}"
    await cb_confirm_country(call)

# ================= MENYULAR =================
def main_reply_menu(user_id: int, lang: str = "az"):
    t = TEXTS[lang]
    kb = ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    kb.add(KeyboardButton(t["menu_buy"]), KeyboardButton(t["menu_smm"]))
    kb.add(KeyboardButton(t["menu_mail"]), KeyboardButton(t["menu_tools"]))
    kb.add(KeyboardButton(t["menu_bal"]), KeyboardButton(t["menu_pay"]))
    kb.add(KeyboardButton(t["menu_hist"]), KeyboardButton(t["menu_ref"]))
    kb.add(KeyboardButton(t["menu_promo"]), KeyboardButton(t["menu_sup"]))
    kb.add(KeyboardButton(t["menu_info"]), KeyboardButton(t["menu_lang"]))
    if user_id in ADMIN_IDS:
        kb.add(KeyboardButton(t["menu_admin"]))
    return kb

ADMIN_BTNS = {
    "stats": "📊 Statistika & API",
    "search": "🔍 Axtar (ID / @user)",
    "users": "👥 İstifadəçilər",
    "pending": "⏳ Gözləyən Ödənişlər",
    "promos": "🎁 Promokodlar",
    "settings": "⚙️ Tənzimləmələr",
    "broadcast": "📣 Kütləvi Mesaj",
    "stock": "📈 Stok Artımını İndi Yoxla",
    "back": "🔙 Əsas Menyu",
}

def admin_reply_menu():
    kb = ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    kb.add(KeyboardButton(ADMIN_BTNS["stats"]))
    kb.add(KeyboardButton(ADMIN_BTNS["search"]), KeyboardButton(ADMIN_BTNS["users"]))
    kb.add(KeyboardButton(ADMIN_BTNS["pending"]), KeyboardButton(ADMIN_BTNS["promos"]))
    kb.add(KeyboardButton(ADMIN_BTNS["settings"]), KeyboardButton(ADMIN_BTNS["broadcast"]))
    kb.add(KeyboardButton(ADMIN_BTNS["stock"]))
    kb.add(KeyboardButton(ADMIN_BTNS["back"]))
    return kb

def admin_back_kb(cb: str = "adm_home"):
    kb = InlineKeyboardMarkup()
    kb.row(InlineKeyboardButton("🔙 Geri", callback_data=cb))
    return kb

# ================= START, QAYDALAR & DİL =================
@bot.message_handler(commands=["start"])
async def cmd_start(message):
    uid = message.from_user.id
    ref_id = None
    parts = message.text.split()
    if len(parts) > 1 and parts[1].isdigit():
        ref_id = int(parts[1])

    user_states.pop(uid, None)
    await get_user(uid, message.from_user.username, ref_id)
    u = await ensure_access(uid, message.chat.id)
    if not u:
        return

    t = TEXTS[u["lang"]]
    fname = html.escape(message.from_user.first_name or "User")
    await bot.send_message(
        message.chat.id,
        t["welcome"].format(name=fname, uid=uid),
        parse_mode="HTML",
        reply_markup=main_reply_menu(uid, u["lang"])
    )

@bot.callback_query_handler(func=lambda call: call.data == "accept_rules")
async def cb_accept_rules(call):
    uid = call.from_user.id
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET accepted_rules = 1 WHERE user_id = ?", (uid,))
        await db.commit()
    await bot.answer_callback_query(call.id, "✅")
    try:
        await bot.delete_message(call.message.chat.id, call.message.message_id)
    except Exception:
        pass
    u = await ensure_access(uid, call.message.chat.id)
    if u:
        t = TEXTS[u["lang"]]
        fname = html.escape(call.from_user.first_name or "User")
        await bot.send_message(call.message.chat.id, t["welcome"].format(name=fname, uid=uid), parse_mode="HTML", reply_markup=main_reply_menu(uid, u["lang"]))

@bot.callback_query_handler(func=lambda call: call.data == "check_sub")
async def cb_check_sub(call):
    uid = call.from_user.id
    if await check_subscription(uid):
        await bot.answer_callback_query(call.id, "✅")
        try:
            await bot.delete_message(call.message.chat.id, call.message.message_id)
        except Exception:
            pass
        u = await ensure_access(uid, call.message.chat.id)
        if u:
            await bot.send_message(call.message.chat.id, TEXTS[u["lang"]]["welcome"].format(name=html.escape(call.from_user.first_name or "User"), uid=uid), parse_mode="HTML", reply_markup=main_reply_menu(uid, u["lang"]))
    else:
        await bot.answer_callback_query(call.id, "❌ Hələ kanala abunə olmamısınız!", show_alert=True)

@bot.callback_query_handler(func=lambda call: call.data.startswith("setlang_"))
async def cb_set_lang(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    lang = call.data.split("_")[1]
    uid = call.from_user.id
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET lang = ? WHERE user_id = ?", (lang, uid))
        await db.commit()
    await bot.answer_callback_query(call.id, "✅")
    await bot.send_message(call.message.chat.id, "✅ Dil yeniləndi / Язык обновлен / Language updated.", reply_markup=main_reply_menu(uid, lang))

@bot.message_handler(commands=["admin"])
async def cmd_admin(message):
    if message.from_user.id not in ADMIN_IDS:
        return
    user_states.pop(message.from_user.id, None)
    await bot.send_message(message.chat.id, "⚙️ <b>Admin Panel</b> aktivdir. Aşağıdakı menyudan seçin:", parse_mode="HTML", reply_markup=admin_reply_menu())

# ================= NÖMRƏ ALMA & STOK BİLDİRİŞİ =================
@bot.callback_query_handler(func=lambda call: call.data == "buy_menu")
async def cb_services(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    kb = InlineKeyboardMarkup()
    for sname, scode in SERVICES.items():
        kb.row(InlineKeyboardButton(sname, callback_data=f"srv_{scode}"))
    await safe_edit("📲 Xidməti seçin:", call.message.chat.id, call.message.message_id, reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("srv_"))
async def cb_countries(call):
    if is_rate_limited(call.from_user.id, "cnt", 2.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 2 saniyə gözləyin...")
        return
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        return
    scode = call.data.split("_")[1]
    await bot.answer_callback_query(call.id, "⏳")
    prices_data = await get_service_prices(scode)
    kb = InlineKeyboardMarkup()
    for cname, cid in COUNTRIES.items():
        try:
            info = prices_data[cid][scode]
            raw_cost = float(info["cost"])
            count = 0 if is_oos(scode, cid) else int(info["count"])
            if count > 0:
                sell_price = round((raw_cost * USD_TO_AZN) * MARGIN, 2)
                btn_text = f"{cname} | {sell_price} AZN ({count})"
            else:
                btn_text = f"{cname} | 0"
        except Exception:
            btn_text = f"{cname} | -"
        kb.row(InlineKeyboardButton(btn_text, callback_data=f"cnt_{scode}_{cid}"))
    kb.row(InlineKeyboardButton("🔙", callback_data="buy_menu"))
    sname = next((k for k, v in SERVICES.items() if v == scode), scode)
    await safe_edit(f"🌍 <b>{html.escape(sname)}</b>:", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("cnt_"))
async def cb_confirm_country(call):
    u = await ensure_access(call.from_user.id, call.message.chat.id)
    if not u:
        await bot.answer_callback_query(call.id)
        return
    t = TEXTS[u["lang"]]
    _, scode, cid = call.data.split("_")
    prices_data = await get_service_prices(scode)

    try:
        info = prices_data[cid][scode]
        raw_cost = float(info["cost"])
        count = 0 if is_oos(scode, cid) else int(info["count"])
        if count == 0:
            raise ValueError("No stock")
        cost_azn = round(raw_cost * USD_TO_AZN, 2)
        sell_price = round((raw_cost * USD_TO_AZN) * MARGIN, 2)
    except Exception:
        kb = InlineKeyboardMarkup()
        kb.row(InlineKeyboardButton(t["notify_stock"], callback_data=f"notify_{scode}_{cid}"))
        alts = []
        if isinstance(prices_data, dict):
            for alt_name, alt_cid in COUNTRIES.items():
                if alt_cid == cid or is_oos(scode, alt_cid):
                    continue
                try:
                    alt_info = prices_data[alt_cid][scode]
                    alt_cnt = int(alt_info.get("count", 0))
                    alt_cost = float(alt_info.get("cost", 0))
                    if alt_cnt > 0 and alt_cost > 0:
                        alt_sell = round((alt_cost * USD_TO_AZN) * MARGIN, 2)
                        alts.append((alt_sell, alt_cid, alt_name, alt_cnt))
                except Exception:
                    continue
        alts.sort(key=lambda x: x[0])
        for alt_sell, alt_cid, alt_name, alt_cnt in alts[:3]:
            kb.row(InlineKeyboardButton(f"{alt_name} — {alt_sell} AZN ({alt_cnt})", callback_data=f"country_{scode}_{alt_cid}"))
        kb.row(InlineKeyboardButton("🔙", callback_data=f"srv_{scode}"))
        msg = t["no_stock"]
        if alts:
            msg += "\n\n💡 <b>Hazırda aktiv ən ucuz ölkələr:</b>"
        await safe_edit(msg, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)
        return

    sname = next((k for k, v in SERVICES.items() if v == scode), scode)
    cname = next((k for k, v in COUNTRIES.items() if v == cid), cid)
    kb = InlineKeyboardMarkup()
    kb.row(InlineKeyboardButton(f"✅ Al ({sell_price} AZN)", callback_data=f"confirm_{scode}_{cid}_{sell_price}_{cost_azn}"))
    kb.row(InlineKeyboardButton("🔙", callback_data=f"srv_{scode}"))
    extra_note = "\n\nℹ️ <i>Kataloqda olmayan digər sayt/tətbiqlər üçündür (WA, TG, Google, IG, TikTok kodları bu bölməyə gəlmir).</i>" if scode == "ot" else ""
    await safe_edit(
        f"🌍 <b>{html.escape(cname)}</b>\n📲 <b>{html.escape(sname)}</b>\n💵 <b>{sell_price} AZN</b>\n📦 <b>{count}</b>{extra_note}",
        call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("notify_"))
async def cb_notify_stock(call):
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    u = await get_user(call.from_user.id)
    _, scode, cid = call.data.split("_")
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT OR IGNORE INTO stock_alerts (user_id, service, country_id) VALUES (?, ?, ?)", (call.from_user.id, scode, cid))
        await db.commit()
    await bot.answer_callback_query(call.id, TEXTS[u["lang"]]["stock_subscribed"], show_alert=True)

_ACTIVE_BUY_USERS = set()

@bot.callback_query_handler(func=lambda call: call.data.startswith("confirm_"))
async def cb_buy_number(call):
    uid = call.from_user.id
    if uid in _ACTIVE_BUY_USERS:
        await bot.answer_callback_query(call.id, "⏳ Gözləyin, nömrə axtarılır...", show_alert=True)
        return
    if is_rate_limited(uid, "buy_num", 5.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 5 saniyə gözləyin...")
        return
    _ACTIVE_BUY_USERS.add(uid)
    try:
        await _cb_buy_number_impl(call)
    finally:
        _ACTIVE_BUY_USERS.discard(uid)

async def _cb_buy_number_impl(call):
    uid = call.from_user.id
    u = await ensure_access(uid, call.message.chat.id)
    if not u:
        return

    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM orders WHERE user_id = ? AND status = 'WAITING'", (uid,)) as cur:
            active_cnt = (await cur.fetchone())[0]
    if active_cnt >= MAX_ACTIVE_ORDERS:
        await bot.answer_callback_query(call.id, f"⚠️ Maksimum {MAX_ACTIVE_ORDERS} aktiv sifariş!", show_alert=True)
        return

    parts = call.data.split("_")
    if len(parts) < 4:
        await bot.answer_callback_query(call.id, "❌ Yanlış sorğu.", show_alert=True)
        return
    scode, cid = parts[1], parts[2]
    try:
        expected_price = float(parts[3])
    except ValueError:
        await bot.answer_callback_query(call.id, "❌ Yanlış qiymət.", show_alert=True)
        return

    prices_data = await get_service_prices(scode)
    try:
        info = prices_data[cid][scode]
        raw_cost = float(info["cost"])
        count = 0 if is_oos(scode, cid) else int(info["count"])
        if count == 0 or raw_cost <= 0:
            raise ValueError("No stock")
        cost_azn = round(raw_cost * USD_TO_AZN, 2)
        price = round((raw_cost * USD_TO_AZN) * MARGIN, 2)
        if price <= 0:
            raise ValueError("Invalid price")
    except Exception:
        await bot.answer_callback_query(call.id, "❌ Hazırda bu ölkə üçün aktiv nömrə yoxdur.", show_alert=True)
        return

    if abs(price - expected_price) > 0.01:
        await bot.answer_callback_query(call.id, f"⚠️ Qiymət yenilənib ({price} AZN). Zəhmət olmasa ölkəni yenidən seçin.", show_alert=True)
        return

    if u["balance"] < price:
        await bot.answer_callback_query(call.id, "❌ Balans kifayət deyil!", show_alert=True)
        return

    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("UPDATE users SET balance = ROUND((balance - ?)::numeric, 2)::double precision WHERE user_id = ? AND balance >= ?", (price, uid, price))
        if cur.rowcount == 0:
            await bot.answer_callback_query(call.id, "❌ Balans kifayət deyil!", show_alert=True)
            return
        await db.commit()

    res = ""
    for _try in range(3):
        res = await grizzly_request({"action": "getNumber", "service": scode, "country": cid}, retries=0)
        if "NO_NUMBERS" not in res:
            break
        if _try < 2:
            await asyncio.sleep(0.5)
    if res.startswith("ACCESS_NUMBER"):
        _, act_id, phone = res.split(":", 2)
        now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "INSERT INTO orders (activation_id, user_id, service, phone, price, cost, status, created_at, country_id) VALUES (?, ?, ?, ?, ?, ?, 'WAITING', ?, ?)",
                (act_id, uid, scode, phone, price, cost_azn, now_str, cid)
            )
            await db.commit()

        kb = InlineKeyboardMarkup()
        kb.row(
            InlineKeyboardButton("🔄 Nömrəni Dəyiş", callback_data=f"swap_{act_id}"),
            InlineKeyboardButton("❌ Ləğv et", callback_data=f"cancel_{act_id}")
        )
        await bot.answer_callback_query(call.id)
        await safe_edit(
            f"✅ Nömrə alındı!\n\n📞 <code>+{phone}</code>\n⏳ SMS kod gözlənilir (15 dəq)...",
            call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb
        )
        asyncio.create_task(wait_for_sms(uid, act_id, phone, price, scode, cid))

        g_bal = await get_grizzly_balance()
        if g_bal is not None and g_bal < LOW_GRIZZLY_ALERT:
            for adm in ADMIN_IDS:
                try:
                    await bot.send_message(adm, f"⚠️ <b>Grizzly balansı aşağıdır:</b> {g_bal}", parse_mode="HTML")
                except Exception:
                    pass
    elif "NO_BALANCE" in res:
        await update_balance(uid, price)
        await bot.answer_callback_query(call.id, "⚠️ Texniki problem. Adminə bildirildi.", show_alert=True)
        for adm in ADMIN_IDS:
            try:
                await bot.send_message(adm, "🚨 Grizzly hesabında balans bitib!")
            except Exception:
                pass
    elif "NO_NUMBERS" in res:
        mark_oos(scode, cid, 3600)
        await update_balance(uid, price)
        await bot.answer_callback_query(call.id, "❌ Hazırda bu ölkə üçün aktiv nömrə yoxdur. Balansınızdan pul çıxılmadı, bir az sonra yenidən yoxlayın.", show_alert=True)
    else:
        await update_balance(uid, price)
        await bot.answer_callback_query(call.id, f"❌ Xəta: {res}", show_alert=True)

async def wait_for_sms(uid: int, act_id: str, phone: str, price: float, scode: str = 'wa', cid: str = '35'):
    for _ in range(180):
        await asyncio.sleep(5)
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("SELECT status FROM orders WHERE activation_id = ?", (act_id,)) as cur:
                row = await cur.fetchone()
        if not row or row[0] != "WAITING":
            return

        res = await grizzly_request({"action": "getStatus", "id": act_id}, retries=1)
        if res.startswith("STATUS_OK"):
            code = res.split(":", 1)[1]
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute("UPDATE orders SET status = 'DONE', got_code = 1 WHERE activation_id = ? AND status = 'WAITING'", (act_id,))
                await db.commit()
            kb = InlineKeyboardMarkup()
            kb.row(InlineKeyboardButton("🔄 Yeni kod istə", callback_data=f"newcode_{act_id}"))
            try:
                await bot.send_message(uid, f"📩 <b>SMS Kod:</b> <code>{code}</code>\n📞 <code>+{phone}</code>", parse_mode="HTML", reply_markup=kb)
            except Exception:
                pass
            await send_otp_channel_log(scode, cid, phone, code)
            return
        elif res in ("STATUS_CANCEL", "NO_ACTIVATION", "BAD_STATUS"):
            break

    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT status, COALESCE(got_code, 0) FROM orders WHERE activation_id = ?", (act_id,)) as cur:
            row = await cur.fetchone()
        if row and row[0] == "WAITING" and row[1] == 1:
            await db.execute("UPDATE orders SET status = 'DONE' WHERE activation_id = ? AND status = 'WAITING'", (act_id,))
            await db.commit()
    if row and row[0] == "WAITING":
        if row[1] == 1:
            try:
                await bot.send_message(uid, f"⌛ Yeni kod üçün vaxt bitdi: <code>+{phone}</code> tamamlandı.", parse_mode="HTML")
            except Exception:
                pass
            return
        await grizzly_request({"action": "setStatus", "id": act_id, "status": "8"})
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute("UPDATE orders SET status = 'CANCELLED' WHERE activation_id = ? AND status = 'WAITING' AND COALESCE(got_code, 0) = 0", (act_id,))
            rc = cur.rowcount
            await db.commit()
        if rc == 0:
            return
        await update_balance(uid, price)
        try:
            await bot.send_message(uid, f"⌛ Vaxt bitdi: <code>+{phone}</code> ləğv edildi, {price} AZN qaytarıldı.", parse_mode="HTML")
        except Exception:
            pass

@bot.callback_query_handler(func=lambda call: call.data.startswith("newcode_"))
async def cb_new_code(call):
    if is_rate_limited(call.from_user.id, f"newcode_{call.data}", 5.0):
        await bot.answer_callback_query(call.id, "⏳ Zəhmət olmasa 5 saniyə gözləyin...")
        return
    if not await ensure_access(call.from_user.id, call.message.chat.id):
        await bot.answer_callback_query(call.id)
        return
    act_id = call.data.split("_")[1]
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, phone, price, status, service, country_id FROM orders WHERE activation_id = ?", (act_id,)) as cur:
            row = await cur.fetchone()
    if not row or row[0] != call.from_user.id or row[3] != "DONE":
        await bot.answer_callback_query(call.id, "❌ Mümkün deyil.", show_alert=True)
        return
    res = await grizzly_request({"action": "setStatus", "id": act_id, "status": "3"})
    if "ACCESS" in res:
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("UPDATE orders SET status = 'WAITING' WHERE activation_id = ?", (act_id,))
            await db.commit()
        await bot.answer_callback_query(call.id, "🔄")
        await bot.send_message(call.from_user.id, f"🔄 <code>+{row[1]}</code> üçün yeni kod gözlənilir...", parse_mode="HTML")
        asyncio.create_task(wait_for_sms(row[0], act_id, row[1], row[2], row[4] or 'wa', row[5] or '35'))
    else:
        await bot.answer_callback_query(call.id, f"❌ {res}", show_alert=True)

@bot.callback_query_handler(func=lambda call: call.data.startswith("cancel_"))
async def cb_cancel(call):
    act_id = call.data.split("_")[1]
    if is_rate_limited(call.from_user.id, f"cancel_{act_id}", 3.0):
        await bot.answer_callback_query(call.id, "⏳ Gözləyin...")
        return
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, price, status, phone, COALESCE(got_code, 0) FROM orders WHERE activation_id = ?", (act_id,)) as cur:
            row = await cur.fetchone()
        if not row or row[0] != call.from_user.id or row[2] != "WAITING":
            await bot.answer_callback_query(call.id, "❌ Aktiv deyil.", show_alert=True)
            return
    uid, price, _, phone, got_code = row
    if got_code == 1:
        await bot.answer_callback_query(call.id, "📩 Artıq SMS kod gəlib, ləğv etmək mümkün deyil!", show_alert=True)
        return
    res = await grizzly_request({"action": "setStatus", "id": act_id, "status": "8"})
    if "EARLY_CANCEL_DENIED" in res:
        await bot.answer_callback_query(call.id, "⏳ API hələ ləğvə icazə vermir (bəzi ölkələrdə 2–5 dəq gözləmə tələb olunur). Bir az sonra yenidən yoxlayın.", show_alert=True)
        return
    if "ACCESS_CANCEL" not in res:
        st_res = await grizzly_request({"action": "getStatus", "id": act_id})
        if st_res.startswith("STATUS_OK"):
            await bot.answer_callback_query(call.id, "📩 Artıq SMS kod gəlib, ləğv etmək mümkün deyil!", show_alert=True)
            return
        await bot.answer_callback_query(call.id, "⚠️ API ləğvi təsdiqləmədi, bir neçə saniyə sonra yenidən yoxlayın.", show_alert=True)
        return
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("UPDATE orders SET status = 'CANCELLED' WHERE activation_id = ? AND status = 'WAITING'", (act_id,))
        if cur.rowcount == 0:
            await bot.answer_callback_query(call.id, "❌ Artıq ləğv edilib və ya tamamlanıb.", show_alert=True)
            return
        await db.commit()
    await update_balance(uid, price)
    await safe_edit(f"❌ Ləğv edildi. {price} AZN qaytarıldı.", call.message.chat.id, call.message.message_id)

_ACTIVE_SWAP_USERS = set()
_LAST_SWAP_AT = {}

@bot.callback_query_handler(func=lambda call: call.data.startswith("swap_"))
async def cb_swap(call):
    act_id = call.data.split("_")[1]
    uid = call.from_user.id
    now_ts = asyncio.get_running_loop().time()

    if uid in _ACTIVE_SWAP_USERS:
        await bot.answer_callback_query(call.id, "⏳ Gözləyin, nömrə dəyişdirilir...", show_alert=True)
        return

    last_ts = _LAST_SWAP_AT.get(uid, 0.0)
    if now_ts - last_ts < 5.0:
        wait_sec = max(1, int(5.0 - (now_ts - last_ts) + 0.99))
        await bot.answer_callback_query(call.id, f"⏳ Zəhmət olmasa {wait_sec} saniyə gözləyin...", show_alert=True)
        return

    _ACTIVE_SWAP_USERS.add(uid)
    _LAST_SWAP_AT[uid] = now_ts
    try:
        if not await ensure_access(uid, call.message.chat.id):
            return
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute(
                "SELECT user_id, price, cost, status, service, country_id, COALESCE(got_code, 0) FROM orders WHERE activation_id = ?",
                (act_id,)
            ) as cur:
                row = await cur.fetchone()
            if not row or row[0] != uid or row[3] != "WAITING":
                await bot.answer_callback_query(call.id, "❌ Aktiv deyil.", show_alert=True)
                return
        _, price, cost_azn, _, scode, cid, got_code = row
        if got_code == 1:
            await bot.answer_callback_query(call.id, "📩 Artıq SMS kod gəlib, dəyişmək mümkün deyil!", show_alert=True)
            return

        res = await grizzly_request({"action": "setStatus", "id": act_id, "status": "8"})
        if "EARLY_CANCEL_DENIED" in res:
            await bot.answer_callback_query(call.id, "⏳ API hələ dəyişməyə icazə vermir (bəzi ölkələrdə 2–5 dəq gözləmə tələb olunur). Bir az sonra yenidən yoxlayın.", show_alert=True)
            return
        if "ACCESS_CANCEL" not in res:
            st_res = await grizzly_request({"action": "getStatus", "id": act_id})
            if st_res.startswith("STATUS_OK"):
                await bot.answer_callback_query(call.id, "📩 Artıq SMS kod gəlib, dəyişmək mümkün deyil!", show_alert=True)
                return
            await bot.answer_callback_query(call.id, "⚠️ API ləğvi təsdiqləmədi, bir neçə saniyə sonra yenidən yoxlayın.", show_alert=True)
            return

        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute(
                "UPDATE orders SET status = 'CANCELLED' WHERE activation_id = ? AND status = 'WAITING' AND COALESCE(got_code, 0) = 0",
                (act_id,)
            )
            if cur.rowcount == 0:
                await bot.answer_callback_query(call.id, "❌ Artıq ləğv edilib və ya tamamlanıb.", show_alert=True)
                return
            await db.commit()

        await update_balance(uid, price)

        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute(
                "UPDATE users SET balance = ROUND((balance - ?)::numeric, 2)::double precision WHERE user_id = ? AND balance >= ?",
                (price, uid, price)
            )
            if cur.rowcount == 0:
                await bot.answer_callback_query(call.id, f"✅ Köhnə nömrə ləğv edildi ({price} AZN qaytarıldı), balans kifayət etmədi.", show_alert=True)
                return
            await db.commit()

        new_res = ""
        for _try in range(3):
            new_res = await grizzly_request({"action": "getNumber", "service": scode, "country": cid}, retries=0)
            if "NO_NUMBERS" not in new_res:
                break
            if _try < 2:
                await asyncio.sleep(0.5)
        _LAST_SWAP_AT[uid] = asyncio.get_running_loop().time()
        if new_res.startswith("ACCESS_NUMBER"):
            _, new_act_id, new_phone = new_res.split(":", 2)
            now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute(
                    "INSERT INTO orders (activation_id, user_id, service, phone, price, cost, status, created_at, country_id) VALUES (?, ?, ?, ?, ?, ?, 'WAITING', ?, ?)",
                    (new_act_id, uid, scode, new_phone, price, cost_azn, now_str, cid)
                )
                await db.commit()

            kb = InlineKeyboardMarkup()
            kb.row(
                InlineKeyboardButton("🔄 Nömrəni Dəyiş", callback_data=f"swap_{new_act_id}"),
                InlineKeyboardButton("❌ Ləğv et", callback_data=f"cancel_{new_act_id}")
            )
            await bot.answer_callback_query(call.id, "🔄 Yeni nömrə verildi!")
            await safe_edit(
                f"🔄 Nömrə dəyişdirildi!\n\n📞 <code>+{new_phone}</code>\n⏳ SMS kod gözlənilir (15 dəq)...",
                call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb
            )
            asyncio.create_task(wait_for_sms(uid, new_act_id, new_phone, price, scode, cid))
        else:
            await update_balance(uid, price)
            await bot.answer_callback_query(call.id)
            if "NO_NUMBERS" in new_res:
                mark_oos(scode, cid, 3600)
            if "NO_BALANCE" in new_res:
                for adm in ADMIN_IDS:
                    try:
                        await bot.send_message(adm, "🚨 Grizzly hesabında balans bitib!")
                    except Exception:
                        pass
            await safe_edit(
                f"❌ Köhnə nömrə ləğv edildi və {price} AZN balansınıza qaytarıldı.\n⚠️ Yeni nömrə alına bilmədi: <code>{new_res}</code>",
                call.message.chat.id, call.message.message_id, parse_mode="HTML"
            )
    finally:
        _ACTIVE_SWAP_USERS.discard(uid)

# ================= ADMİN PANEL CALLBACK-LƏRİ =================
async def build_user_card(t_uid: int):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT username, balance, is_banned, COALESCE(ref_earned, 0), lang FROM users WHERE user_id = ?", (t_uid,)) as cur:
            u_row = await cur.fetchone()
        if not u_row:
            return None, None
        async with db.execute("SELECT COUNT(*), COALESCE(SUM(price), 0) FROM orders WHERE user_id = ? AND status = 'DONE'", (t_uid,)) as cur:
            o_cnt, o_sum = await cur.fetchone()
        async with db.execute("SELECT COUNT(*), COALESCE(SUM(price), 0) FROM smm_orders WHERE user_id = ? AND status != 'Canceled'", (t_uid,)) as cur:
            s_cnt, s_sum = await cur.fetchone()
        async with db.execute("SELECT COALESCE(SUM(amount), 0) FROM payments WHERE user_id = ? AND status = 'APPROVED'", (t_uid,)) as cur:
            p_sum = (await cur.fetchone())[0] or 0.0
        async with db.execute("SELECT COALESCE(SUM(amount), 0) FROM paid_invoices WHERE user_id = ?", (t_uid,)) as cur:
            inv_sum = (await cur.fetchone())[0] or 0.0
        async with db.execute("SELECT COUNT(*) FROM users WHERE referrer_id = ? AND COALESCE(ref_join_paid, 1) = 1", (t_uid,)) as cur:
            ref_cnt = (await cur.fetchone())[0] or 0

    uname, bal, banned, ref_earned, ulang = u_row
    total_dep = round(float(p_sum) + float(inv_sum), 2)
    st_txt = "🚫 Banlıdır" if banned else "✅ Aktiv"
    txt = (
        f"👤 <b>İstifadəçi Profili</b>\n\n"
        f"🆔 ID: <code>{t_uid}</code> | @{html.escape(uname or 'Yoxdur')}\n"
        f"📌 Status: <b>{st_txt}</b> | 🌐 Dil: <b>{(ulang or 'az').upper()}</b>\n"
        f"💰 Balans: <b>{round(float(bal or 0.0), 2)} AZN</b>\n"
        f"💳 Ümumi Depozit: <b>{total_dep} AZN</b>\n"
        f"📱 Nömrə sifarişi: <b>{o_cnt or 0}</b> ({round(float(o_sum or 0.0), 2)} AZN)\n"
        f"📈 SMM sifarişi: <b>{s_cnt or 0}</b> ({round(float(s_sum or 0.0), 2)} AZN)\n"
        f"👥 Təsdiqlənmiş dəvət: <b>{ref_cnt}</b> (Qazanc: {round(float(ref_earned or 0.0), 2)} AZN)"
    )
    kb = InlineKeyboardMarkup()
    kb.row(
        InlineKeyboardButton("➕ Balans", callback_data=f"adm_q_addbal_{t_uid}"),
        InlineKeyboardButton("➖ Balans", callback_data=f"adm_q_subbal_{t_uid}")
    )
    ban_btn = InlineKeyboardButton("✅ Unban Et", callback_data=f"adm_q_unban_{t_uid}") if banned else InlineKeyboardButton("🚫 Ban Et", callback_data=f"adm_q_ban_{t_uid}")
    kb.row(ban_btn, InlineKeyboardButton("✉️ Mesaj Yaz", callback_data=f"sup_reply_{t_uid}"))
    kb.row(InlineKeyboardButton("🔙 Admin Panel", callback_data="adm_home"))
    return txt, kb

async def build_settings_view():
    card_v = html.escape(await get_setting("card_number") or "Silinib")
    ch_v = html.escape(await get_setting("req_channel", "off"))
    log_v = html.escape(await get_setting("log_channel", "off"))
    maint_txt = "✅ Aktiv (Bağlıdır)" if MAINTENANCE_MODE else "❌ Söndürülüb"
    txt = (
        f"⚙️ <b>Dinamik Tənzimləmələr</b>\n\n"
        f"📈 Qiymət Əmsalı (Margin): <b>{MARGIN}x</b>\n"
        f"💵 USD/AZN Məzənnə: <b>{USD_TO_AZN}</b>\n"
        f"🎁 Dəvət Bonusu: <b>{REF_JOIN_BONUS:.2f} AZN</b>\n"
        f"📊 Stok Artım Bildiriş Həddi: <b>{STOCK_ALERT_MIN}</b> {'(Söndürülüb)' if STOCK_ALERT_MIN <= 0 else 'ədəd'}\n"
        f"🛠 Texniki Baxım Rejimi: <b>{maint_txt}</b>\n"
        f"💳 Kart: <code>{card_v}</code>\n"
        f"📢 Məcburi / Paylaşım Kanalı: <code>{ch_v}</code>\n"
        f"📝 Log Kanalı: <code>{log_v}</code>"
    )
    kb = InlineKeyboardMarkup()
    kb.row(
        InlineKeyboardButton(f"📈 Margin ({MARGIN})", callback_data="adm_set_margin"),
        InlineKeyboardButton(f"💵 USD ({USD_TO_AZN})", callback_data="adm_set_usd")
    )
    kb.row(
        InlineKeyboardButton(f"🎁 Dəvət ({REF_JOIN_BONUS:.2f})", callback_data="adm_set_refbonus"),
        InlineKeyboardButton(f"📊 Stok Həddi ({STOCK_ALERT_MIN})", callback_data="adm_set_stockmin")
    )
    kb.row(InlineKeyboardButton(f"🛠 Texniki Rejim: {'Söndür' if MAINTENANCE_MODE else 'Aktiv Et'}", callback_data="adm_toggle_maint"))
    kb.row(
        InlineKeyboardButton("💳 Kartı Dəyiş", callback_data="adm_card"),
        InlineKeyboardButton("📢 Kanalı Dəyiş", callback_data="adm_channel")
    )
    kb.row(
        InlineKeyboardButton("📝 Log Kanalı", callback_data="adm_logch"),
        InlineKeyboardButton("🔙 Geri", callback_data="adm_home")
    )
    return txt, kb

async def render_pending_view(page: int = 0):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT id, user_id, amount, created_at FROM payments WHERE status = 'PENDING' ORDER BY id DESC") as cur:
            rows = await cur.fetchall()
    if not rows:
        return "✅ Hazırda gözləyən kart ödənişi yoxdur.", admin_back_kb("adm_home")
    per_page = 5
    max_page = max(0, (len(rows) - 1) // per_page)
    page = max(0, min(page, max_page))
    chunk = rows[page * per_page:(page + 1) * per_page]
    txt = f"⏳ <b>Gözləyən Kart Ödənişləri ({len(rows)} ədəd):</b>\n\n"
    kb = InlineKeyboardMarkup()
    for pid, puid, pamt, pdate in chunk:
        txt += f"🆔 <b>#{pid}</b> | 👤 <code>{puid}</code> | 💵 <b>{round(float(pamt), 2)} AZN</b>\n🕒 {pdate}\n\n"
        kb.row(
            InlineKeyboardButton(f"✅ #{pid} ({round(float(pamt), 2)} AZN)", callback_data=f"adm_pend_ok_{pid}_{page}"),
            InlineKeyboardButton(f"❌ #{pid} Rədd", callback_data=f"adm_pend_no_{pid}_{page}")
        )
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️", callback_data=f"adm_pending_{page - 1}"))
    if page < max_page:
        nav.append(InlineKeyboardButton("➡️", callback_data=f"adm_pending_{page + 1}"))
    if nav:
        kb.row(*nav)
    kb.row(InlineKeyboardButton("🔙 Geri", callback_data="adm_home"))
    return txt, kb

async def render_promos_view():
    now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT code, amount, uses_left, expires_at FROM promocodes WHERE uses_left > 0 ORDER BY expires_at ASC") as cur:
            rows = await cur.fetchall()
    active = [r for r in rows if not r[3] or r[3] >= now_str]
    kb = InlineKeyboardMarkup()
    if not active:
        txt = "🎁 <b>Aktiv Promokodlar</b>\n\nHazırda aktiv promokod yoxdur."
    else:
        txt = f"🎁 <b>Aktiv Promokodlar ({len(active)} ədəd):</b>\n\n"
        for code, amt, left, exp in active[:15]:
            exp_short = (exp or "-")[:10]
            txt += f"🔹 <code>{html.escape(code)}</code> | <b>+{round(float(amt), 2)} AZN</b> | Qalıq: <b>{left}</b> | Bitir: {exp_short}\n"
            kb.row(InlineKeyboardButton(f"🗑 Sil: {code}", callback_data=f"adm_delpromo_{code}"))
    kb.row(InlineKeyboardButton("➕ Yeni Promokod Yarat", callback_data="adm_promo"))
    kb.row(InlineKeyboardButton("🔙 Geri", callback_data="adm_home"))
    return txt, kb

async def build_stats_view():
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*), COALESCE(SUM(price), 0), COALESCE(SUM(cost), 0) FROM orders WHERE status = 'DONE'") as cur:
            done_count, total_rev, total_cost = await cur.fetchone()
        async with db.execute("SELECT COUNT(*), COALESCE(SUM(price), 0), COALESCE(SUM(cost), 0) FROM smm_orders WHERE status != 'Canceled'") as cur:
            smm_cnt, smm_rev, smm_cost = await cur.fetchone()
        async with db.execute("SELECT service, COUNT(*) as cnt FROM orders WHERE status = 'DONE' GROUP BY service ORDER BY cnt DESC LIMIT 1") as cur:
            top_srv_row = await cur.fetchone()
        async with db.execute("SELECT COUNT(*), COALESCE(SUM(balance), 0), COALESCE(SUM(ref_earned), 0) FROM users") as cur:
            total_users, total_user_bal, total_ref_paid = await cur.fetchone()
        async with db.execute("SELECT COUNT(*) FROM users WHERE is_active = 1 AND is_banned = 0") as cur:
            active_users = (await cur.fetchone())[0]

    total_rev = round(float(total_rev or 0.0), 2)
    total_cost = round(float(total_cost or 0.0), 2)
    net_num = round(total_rev - total_cost, 2)
    smm_rev = round(float(smm_rev or 0.0), 2)
    smm_cost = round(float(smm_cost or 0.0), 2)
    net_smm = round(smm_rev - smm_cost, 2)
    top_srv = f"{top_srv_row[0].upper()} ({top_srv_row[1]})" if top_srv_row else "-"
    g_bal = await get_grizzly_balance()
    p_bal = await get_peakerr_balance()

    text = (
        f"📊 <b>Bot Statistikası</b>\n\n"
        f"👥 İstifadəçilər: <b>{total_users}</b> (Aktiv: <b>{active_users}</b>)\n"
        f"💼 Ümumi İstifadəçi Balansı: <b>{round(float(total_user_bal or 0.0), 2)} AZN</b>\n"
        f"🎁 Ödənilmiş Dəvət Bonusu: <b>{round(float(total_ref_paid or 0.0), 2)} AZN</b>\n\n"
        f"📱 <b>Nömrə Satışları ({done_count or 0}):</b>\n"
        f"   Gəlir: <b>{total_rev} AZN</b> | Xərc: <b>{total_cost} AZN</b> | Mənfəət: <b>{net_num} AZN</b>\n"
        f"   🏆 Top xidmət: <b>{top_srv}</b>\n\n"
        f"📈 <b>SMM Sifarişləri ({smm_cnt or 0}):</b>\n"
        f"   Gəlir: <b>{smm_rev} AZN</b> | Xərc: <b>{smm_cost} AZN</b> | Mənfəət: <b>{net_smm} AZN</b>\n\n"
        f"💰 <b>Cəmi Xalis Mənfəət:</b> <b>{round(net_num + net_smm, 2)} AZN</b>\n\n"
        f"🐻 Grizzly: <b>{g_bal}</b> | 📈 Peakerr: <b>{p_bal}</b>"
    )
    kb = InlineKeyboardMarkup()
    kb.row(InlineKeyboardButton("🔄 Yenilə", callback_data="adm_stats"), InlineKeyboardButton("✖️ Bağla", callback_data="adm_home"))
    return text, kb

async def build_users_view(flt: str = "all", page: int = 0):
    per_page = 15
    offset = page * per_page

    async with aiosqlite.connect(DB_PATH) as db:
        if flt == "bal":
            cnt_sql = "SELECT COUNT(*) FROM users WHERE balance > 0"
            data_sql = "SELECT user_id, username, balance, is_banned, 0 FROM users WHERE balance > 0 ORDER BY balance DESC LIMIT ? OFFSET ?"
            title = "💰 Balansı Olanlar"
        elif flt == "ban":
            cnt_sql = "SELECT COUNT(*) FROM users WHERE is_banned = 1"
            data_sql = "SELECT user_id, username, balance, is_banned, 0 FROM users WHERE is_banned = 1 ORDER BY user_id DESC LIMIT ? OFFSET ?"
            title = "🚫 Banlı İstifadəçilər"
        elif flt == "ref":
            cnt_sql = "SELECT COUNT(*) FROM users u WHERE EXISTS (SELECT 1 FROM users r WHERE r.referrer_id = u.user_id AND COALESCE(r.ref_join_paid, 1) = 1)"
            data_sql = "SELECT u.user_id, u.username, u.balance, u.is_banned, (SELECT COUNT(*) FROM users r WHERE r.referrer_id = u.user_id AND COALESCE(r.ref_join_paid, 1) = 1) AS rc FROM users u WHERE EXISTS (SELECT 1 FROM users r WHERE r.referrer_id = u.user_id AND COALESCE(r.ref_join_paid, 1) = 1) ORDER BY rc DESC, u.user_id DESC LIMIT ? OFFSET ?"
            title = "🏆 Top Dəvətçilər"
        else:
            cnt_sql = "SELECT COUNT(*) FROM users"
            data_sql = "SELECT user_id, username, balance, is_banned, 0 FROM users ORDER BY user_id DESC LIMIT ? OFFSET ?"
            title = "👥 Bütün İstifadəçilər"

        async with db.execute(cnt_sql) as cur:
            total = (await cur.fetchone())[0]
        async with db.execute(data_sql, (per_page, offset)) as cur:
            rows = await cur.fetchall()

    max_page = max(0, (total - 1) // per_page)
    text = f"<b>{title}</b> (Cəmi: {total} | Səhifə {page + 1}/{max_page + 1})\n\n"
    if not rows:
        text += "<i>Siyahı boşdur.</i>"
    for uid, uname, bal, banned, rcnt in rows:
        st = "🚫" if banned else "✅"
        extra = f" | 👥 {rcnt}" if flt == "ref" else ""
        text += f"<code>{uid}</code> | @{html.escape(uname or 'Yoxdur')} | {round(float(bal or 0.0), 2)} AZN{extra} | {st}\n"

    kb = InlineKeyboardMarkup()
    kb.row(
        InlineKeyboardButton("👥 Hamısı", callback_data="adm_users_all_0"),
        InlineKeyboardButton("💰 Balanslı", callback_data="adm_users_bal_0")
    )
    kb.row(
        InlineKeyboardButton("🏆 Top Dəvət", callback_data="adm_users_ref_0"),
        InlineKeyboardButton("🚫 Banlılar", callback_data="adm_users_ban_0")
    )
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️", callback_data=f"adm_users_{flt}_{page - 1}"))
    if page < max_page:
        nav.append(InlineKeyboardButton("➡️", callback_data=f"adm_users_{flt}_{page + 1}"))
    if nav:
        kb.row(*nav)
    kb.row(InlineKeyboardButton("✖️ Bağla", callback_data="adm_home"))
    return text, kb

@bot.callback_query_handler(func=lambda call: call.data == "adm_home")
async def cb_adm_home(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    user_states.pop(call.from_user.id, None)
    await bot.answer_callback_query(call.id)
    try:
        await bot.delete_message(call.message.chat.id, call.message.message_id)
    except Exception:
        await safe_edit("⚙️ Aşağıdakı Admin menyusundan seçim edin.", call.message.chat.id, call.message.message_id)

@bot.callback_query_handler(func=lambda call: call.data == "adm_stats")
async def cb_adm_stats(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    await bot.answer_callback_query(call.id, "⏳")
    text, kb = await build_stats_view()
    await safe_edit(text, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("adm_users_"))
async def cb_adm_users(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    _, _, flt, page_str = call.data.split("_")
    text, kb = await build_users_view(flt, int(page_str))
    await bot.answer_callback_query(call.id)
    await safe_edit(text, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data == "adm_settings")
async def cb_adm_settings(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    txt, kb = await build_settings_view()
    await bot.answer_callback_query(call.id)
    await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data == "adm_toggle_maint")
async def cb_adm_toggle_maint(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    new_val = "off" if MAINTENANCE_MODE else "on"
    await set_setting("maintenance_mode", new_val)
    await load_dynamic_settings()
    txt, kb = await build_settings_view()
    await bot.answer_callback_query(call.id, "🛠 Texniki rejim yeniləndi!")
    await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("adm_pending_"))
async def cb_adm_pending(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    page = int(call.data.split("_")[2])
    txt, kb = await render_pending_view(page)
    await bot.answer_callback_query(call.id)
    await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("adm_pend_ok_") or call.data.startswith("adm_pend_no_"))
async def cb_adm_pend_decision(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    parts = call.data.split("_")
    decision = parts[2]
    pay_id = int(parts[3])
    page = int(parts[4])
    new_status = "APPROVED" if decision == "ok" else "REJECTED"

    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("UPDATE payments SET status = ? WHERE id = ? AND status = 'PENDING'", (new_status, pay_id))
        if cur.rowcount == 0:
            await bot.answer_callback_query(call.id, "⚠️ Bu ödəniş artıq emal edilib!", show_alert=True)
            txt, kb = await render_pending_view(page)
            await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)
            return
        async with db.execute("SELECT user_id, amount FROM payments WHERE id = ?", (pay_id,)) as c2:
            puid, pamt = await c2.fetchone()
        await db.commit()

    if decision == "ok":
        await update_balance(puid, pamt)
        await give_ref_deposit_bonus(puid, pamt)
        try:
            await bot.send_message(puid, f"🎉 Ödənişiniz təsdiqləndi! Balansınıza <b>{pamt} AZN</b> əlavə edildi.", parse_mode="HTML")
        except Exception:
            pass
        await bot.answer_callback_query(call.id, f"✅ #{pay_id} təsdiqləndi!")
    else:
        try:
            await bot.send_message(puid, "❌ Ödənişiniz rədd edildi.")
        except Exception:
            pass
        await bot.answer_callback_query(call.id, f"❌ #{pay_id} rədd edildi!")

    txt, kb = await render_pending_view(page)
    await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data == "adm_promos")
async def cb_adm_promos(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    txt, kb = await render_promos_view()
    await bot.answer_callback_query(call.id)
    await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("adm_delpromo_"))
async def cb_adm_delpromo(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    pcode = call.data.split("adm_delpromo_", 1)[1]
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM promocodes WHERE code = ?", (pcode,))
        await db.commit()
    await bot.answer_callback_query(call.id, f"🗑 {pcode} silindi!")
    txt, kb = await render_promos_view()
    await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("adm_view_"))
async def cb_adm_view_user(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    user_states.pop(call.from_user.id, None)
    t_uid = int(call.data.split("_")[2])
    txt, kb = await build_user_card(t_uid)
    await bot.answer_callback_query(call.id)
    if txt:
        await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)

@bot.callback_query_handler(func=lambda call: call.data.startswith("adm_q_"))
async def cb_adm_quick_user(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    parts = call.data.split("_")
    act = parts[2]
    t_uid = int(parts[3])
    if act in ("ban", "unban"):
        val = 1 if act == "ban" else 0
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("UPDATE users SET is_banned = ? WHERE user_id = ?", (val, t_uid))
            await db.commit()
        await bot.answer_callback_query(call.id, "🚫 İstifadəçi ban edildi!" if val == 1 else "✅ Ban açıldı!")
        txt, kb = await build_user_card(t_uid)
        if txt:
            await safe_edit(txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=kb)
    elif act in ("addbal", "subbal"):
        step = "adm_q_addbal" if act == "addbal" else "adm_q_subbal"
        user_states[call.from_user.id] = {"step": step, "target_uid": t_uid}
        sign = "➕ artırılacaq" if act == "addbal" else "➖ silinəcək"
        await bot.answer_callback_query(call.id)
        await safe_edit(f"💰 <code>{t_uid}</code> üçün {sign} məbləği (AZN) yazın:", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=admin_back_kb(f"adm_view_{t_uid}"))

@bot.callback_query_handler(func=lambda call: call.data == "adm_check_stock")
async def cb_adm_check_stock(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    await bot.answer_callback_query(call.id, "⏳ Stoklar yoxlanılır...")
    alerts_sent = await run_stock_growth_check(manual_uid=call.from_user.id)
    if alerts_sent == 0:
        await safe_edit(f"ℹ️ Son yoxlamadan bəri <b>{STOCK_ALERT_MIN}+</b> ədəd artan stok tapılmadı.", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=admin_back_kb("adm_home"))
    else:
        await safe_edit(f"✅ <b>{alerts_sent}</b> stok artımı aşkarlandı və yuxarıda göndərildi!", call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=admin_back_kb("adm_home"))

@bot.callback_query_handler(func=lambda call: call.data.startswith("post_ch_"))
async def cb_post_to_channel(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    draft_id = int(call.data.split("_")[2])
    ch = (await get_setting("req_channel", "off")).strip()
    if ch.lower() == "off" or not ch:
        await bot.answer_callback_query(call.id, "❌ Əvvəlcə Tənzimləmələrdən Məcburi Kanalı təyin edin!", show_alert=True)
        return
    if not ch.startswith("@") and not ch.startswith("-"):
        ch = "@" + ch
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT text FROM channel_drafts WHERE id = ?", (draft_id,)) as cur:
            row = await cur.fetchone()
    if not row:
        await bot.answer_callback_query(call.id, "❌ Bu elan artıq silinib və ya paylaşılıb.", show_alert=True)
        return
    post_text = row[0]
    try:
        await bot.send_message(ch, post_text)
    except Exception:
        await bot.answer_callback_query(call.id, f"❌ {ch} kanalına göndərilmədi! Botun kanalda admin olduğundan əmin olun.", show_alert=True)
        return
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM channel_drafts WHERE id = ?", (draft_id,))
        await db.commit()
    await bot.answer_callback_query(call.id, "✅ Kanala paylaşıldı!")
    await safe_edit(f"✅ <b>Kanala ({html.escape(ch)}) paylaşıldı!</b>\n\n{html.escape(post_text)}", call.message.chat.id, call.message.message_id, parse_mode="HTML")

@bot.callback_query_handler(func=lambda call: call.data.startswith("del_draft_"))
async def cb_del_draft(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    draft_id = int(call.data.split("_")[2])
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM channel_drafts WHERE id = ?", (draft_id,))
        await db.commit()
    await bot.answer_callback_query(call.id, "🗑 Silindi")
    await safe_edit("🗑 Stok elanı ləğv edildi.", call.message.chat.id, call.message.message_id)

@bot.callback_query_handler(func=lambda call: call.data in ["adm_card", "adm_broadcast", "adm_promo", "adm_channel", "adm_logch", "adm_search", "adm_set_margin", "adm_set_usd", "adm_set_refbonus", "adm_set_stockmin"])
async def cb_adm_actions(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    action = call.data
    user_states[call.from_user.id] = {"step": action}
    prompts = {
        "adm_search": ("🔍 Axtarmaq istədiyiniz <code>USER_ID</code> və ya <code>@username</code> yazın:", "adm_home"),
        "adm_card": (f"💳 Hazırkı: <code>{html.escape(await get_setting('card_number'))}</code>\nYeni kartı yazın (silmək üçün <code>sil</code> və ya <code>off</code> yazın):", "adm_settings"),
        "adm_broadcast": ("📣 Bütün istifadəçilərə göndəriləcək mesajı yazın:", "adm_home"),
        "adm_promo": ("🎁 Format: <code>KOD MƏBLƏĞ SAY GÜN</code> (məs: <code>START1 0.5 20 7</code> - 7 gün keçərli):", "adm_promos"),
        "adm_channel": (f"📢 Hazırkı: <code>{html.escape(await get_setting('req_channel', 'off'))}</code>\nYeni @kanal / -100ID və ya <code>off</code>:", "adm_settings"),
        "adm_logch": (f"📝 Hazırkı Log Kanal: <code>{html.escape(await get_setting('log_channel', 'off'))}</code>\nYeni @kanal / -100ID və ya <code>off</code>:", "adm_settings"),
        "adm_set_margin": (f"📈 Hazırkı əmsal: <b>{MARGIN}</b>\nYeni qiymət əmsalını yazın (məs: <code>1.40</code> və ya <code>1.50</code>):", "adm_settings"),
        "adm_set_usd": (f"💵 Hazırkı məzənnə: <b>{USD_TO_AZN}</b>\nYeni USD/AZN məzənnəsini yazın (məs: <code>1.70</code>):", "adm_settings"),
        "adm_set_refbonus": (f"🎁 Hazırkı dəvət bonusu: <b>{REF_JOIN_BONUS:.2f} AZN</b>\nYeni bonusu yazın (məs: <code>0.02</code> və ya <code>0.05</code>):", "adm_settings"),
        "adm_set_stockmin": (f"📊 Hazırkı stok artım həddi: <b>{STOCK_ALERT_MIN}</b>\nYeni həddi yazın (söndürmək üçün <code>0</code> yazın, məs: <code>500</code>):", "adm_settings")
    }
    msg_txt, back_cb = prompts[action]
    await bot.answer_callback_query(call.id)
    await safe_edit(msg_txt, call.message.chat.id, call.message.message_id, parse_mode="HTML", reply_markup=admin_back_kb(back_cb))

@bot.callback_query_handler(func=lambda call: call.data.startswith("sup_reply_"))
async def cb_sup_reply(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    target_uid = int(call.data.split("_")[2])
    user_states[call.from_user.id] = {"step": "adm_sup_reply", "target_uid": target_uid}
    await bot.send_message(call.message.chat.id, f"✍️ <code>{target_uid}</code> üçün cavabınızı yazın:", parse_mode="HTML")
    await bot.answer_callback_query(call.id)

@bot.callback_query_handler(func=lambda call: call.data.startswith("pay_edit_"))
async def cb_pay_edit_prompt(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    pay_id = int(call.data.split("_")[2])
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, amount, status FROM payments WHERE id = ?", (pay_id,)) as cur:
            row = await cur.fetchone()
    if not row or row[2] != "PENDING":
        await bot.answer_callback_query(call.id, "⚠️ Bu ödəniş artıq emal edilib!", show_alert=True)
        return
    user_states[call.from_user.id] = {
        "step": "adm_pay_edit",
        "pay_id": pay_id,
        "msg_chat_id": call.message.chat.id,
        "msg_id": call.message.message_id
    }
    await bot.answer_callback_query(call.id)
    await bot.send_message(
        call.message.chat.id,
        f"✏️ <b>Ödəniş #{pay_id}</b> (İstifadəçi: <code>{row[0]}</code>, Sorğu: <b>{row[1]:.2f} AZN</b>)\n\nKarta faktiki daxil olan məbləği (AZN) yazın:",
        parse_mode="HTML"
    )

@bot.callback_query_handler(func=lambda call: call.data.startswith("pay_ok_") or call.data.startswith("pay_no_"))
async def cb_pay_decision(call):
    if call.from_user.id not in ADMIN_IDS:
        return
    _, decision, pay_id_str = call.data.split("_")
    pay_id = int(pay_id_str)
    new_status = "APPROVED" if decision == "ok" else "REJECTED"

    # Atomik yoxlama: Eyni anda iki dəfə basılmasının qarşısını alır
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("UPDATE payments SET status = ? WHERE id = ? AND status = 'PENDING'", (new_status, pay_id))
        if cur.rowcount == 0:
            await bot.answer_callback_query(call.id, "⚠️ Artıq emal edilib!", show_alert=True)
            return
        async with db.execute("SELECT user_id, amount FROM payments WHERE id = ?", (pay_id,)) as c2:
            uid, amount = await c2.fetchone()
        await db.commit()

    if decision == "ok":
        await update_balance(uid, amount)
        try:
            await bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=None)
        except Exception:
            pass
        await bot.answer_callback_query(call.id, "✅ Təsdiqləndi!")
        await bot.send_message(call.message.chat.id, f"✅ Ödəniş #{pay_id} təsdiqləndi ({uid} -> +{amount} AZN).")
        try:
            await bot.send_message(uid, f"🎉 Ödənişiniz təsdiqləndi! Balansınıza <b>{amount} AZN</b> əlavə edildi.", parse_mode="HTML")
        except Exception:
            pass

        await give_ref_deposit_bonus(uid, amount)
    else:
        try:
            await bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=None)
        except Exception:
            pass
        await bot.answer_callback_query(call.id, "❌ Rədd edildi!")
        await bot.send_message(call.message.chat.id, f"❌ Ödəniş #{pay_id} rədd edildi.")
        try:
            await bot.send_message(uid, "❌ Ödənişiniz rədd edildi.")
        except Exception:
            pass

# ================= MESAJ VƏ ALT MENYU HANDLER-İ =================
@bot.message_handler(content_types=["text", "photo", "document"])
async def handle_messages(message):
    uid = message.from_user.id
    u = await ensure_access(uid, message.chat.id)
    if not u:
        return
    t = TEXTS[u["lang"]]

    if message.content_type == "text":
        txt = message.text.strip()
        if txt == t.get("menu_tools"):
            user_states.pop(uid, None)
            kb = InlineKeyboardMarkup()
            kb.row(InlineKeyboardButton(t.get("btn_bin", "🔍 BIN Yoxlayıcı"), callback_data="tool_bin"))
            kb.row(InlineKeyboardButton(t.get("btn_video", "🎬 Video Yükləyici"), callback_data="tool_video"))
            await bot.send_message(message.chat.id, t.get("tools_title", "🛠 <b>Pulsuz Alətlər</b>"), parse_mode="HTML", reply_markup=kb)
            return
        elif txt == t["menu_mail"]:
            user_states.pop(uid, None)
            kb = InlineKeyboardMarkup()
            kb.row(InlineKeyboardButton(f"➕ Yeni E-poçt Yarat ({TEMP_MAIL_PRICE} AZN)", callback_data="tmail_create"))
            await bot.send_message(message.chat.id, f"📧 <b>Müvəqqəti E-poçt (Temp Mail)</b>\n\nSaytlardan təsdiq kodu (OTP) almaq üçün birdəfəlik e-poçt yaradın.\n💵 Qiymət: <b>{TEMP_MAIL_PRICE} AZN</b>", parse_mode="HTML", reply_markup=kb)
            return
        elif txt == t["menu_smm"]:
            user_states.pop(uid, None)
            kb = InlineKeyboardMarkup()
            for pname, pkey in SMM_PLATFORMS.items():
                kb.row(InlineKeyboardButton(pname, callback_data=f"smm_plat_{pkey}_0"))
            await bot.send_message(message.chat.id, "📈 <b>SMM Platformasını seçin:</b>", parse_mode="HTML", reply_markup=kb)
            return
        elif txt == t["menu_buy"]:
            user_states.pop(uid, None)
            kb = InlineKeyboardMarkup()
            for sname, scode in SERVICES.items():
                kb.row(InlineKeyboardButton(sname, callback_data=f"srv_{scode}"))
            await bot.send_message(message.chat.id, "📲 Xidməti seçin:", reply_markup=kb)
            return
        elif txt == t["menu_bal"]:
            user_states.pop(uid, None)
            await bot.send_message(message.chat.id, t["bal_info"].format(bal=u["balance"], uid=uid), parse_mode="HTML")
            return
        elif txt == t["menu_pay"]:
            user_states.pop(uid, None)
            card_num = None
            try:
                async with aiosqlite.connect(DB_PATH) as db:
                    async with db.execute("SELECT value FROM settings WHERE key IN ('card', 'card_number') LIMIT 1") as cur:
                        r = await cur.fetchone()
                        if r and r[0] and str(r[0]).strip() not in ("", "None", "-", "off", "sil", "yox", "0"):
                            card_num = str(r[0]).strip()
            except Exception:
                pass
            if not card_num and "CARD_NUMBER" in globals() and str(globals()["CARD_NUMBER"]).strip() not in ("", "None", "-", "off", "sil", "yox", "0"):
                card_num = str(globals()["CARD_NUMBER"]).strip()
            kb = InlineKeyboardMarkup()
            kb.row(InlineKeyboardButton("💎 Kripto (CryptoBot - Avtomatik)", callback_data="pay_menu_crypto"))
            kb.row(InlineKeyboardButton("⭐️ Telegram Stars (Avtomatik)", callback_data="pay_menu_stars"))
            if card_num:
                kb.row(InlineKeyboardButton("💳 Kartla Ödəniş (Admin Təsdiqi)", callback_data="pay_menu_card"))
            await bot.send_message(message.chat.id, "💳 <b>Balans Artırma Üsulunu Seçin:</b>", parse_mode="HTML", reply_markup=kb)
            return
        elif txt == t["menu_hist"]:
            user_states.pop(uid, None)
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute("SELECT service, phone, price, status FROM orders WHERE user_id = ? ORDER BY created_at DESC LIMIT 5", (uid,)) as cur:
                    num_rows = await cur.fetchall()
                async with db.execute("SELECT order_id, service_name, quantity, price, status FROM smm_orders WHERE user_id = ? ORDER BY order_id DESC LIMIT 5", (uid,)) as cur:
                    smm_rows = await cur.fetchall()
            if not num_rows and not smm_rows:
                await bot.send_message(message.chat.id, "📜 Tarixçə boşdur.")
                return
            hist = ""
            if num_rows:
                hist += "📱 <b>Son Nömrə Sifarişləri:</b>\n"
                for srv, ph, pr, st in num_rows:
                    ic = "✅" if st == "DONE" else ("⏳" if st == "WAITING" else "❌")
                    hist += f"{ic} <b>{srv.upper()}</b> | <code>+{ph}</code> | {round(pr or 0.0, 2)} AZN\n"
                hist += "\n"
            kb_hist = InlineKeyboardMarkup()
            if smm_rows:
                hist += "📈 <b>Son SMM Sifarişləri:</b>\n"
                for oid, sname, qty, pr, st in smm_rows:
                    ic = "✅" if st == "Completed" else ("❌" if st in ["Canceled", "Partial"] else "⏳")
                    short_name = sname[:20] + ".." if len(sname) > 20 else sname
                    hist += f"{ic} <code>#{oid}</code> | {html.escape(short_name)} ({qty}) | {round(pr or 0.0, 2)} AZN [{st}]\n"
                    if st in ("Pending", "In progress", "Processing"):
                        kb_hist.row(InlineKeyboardButton(f"🔄 Statusu Yoxla (#{oid})", callback_data=f"smm_check_{oid}"))
            await bot.send_message(message.chat.id, hist, parse_mode="HTML", reply_markup=kb_hist if kb_hist.keyboard else None)
            return
        elif txt == t["menu_ref"]:
            user_states.pop(uid, None)
            from urllib.parse import quote
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute("SELECT COUNT(*) FROM users WHERE referrer_id = ? AND COALESCE(ref_join_paid, 1) = 1", (uid,)) as cur:
                    cnt = (await cur.fetchone())[0]
                async with db.execute("SELECT COALESCE(ref_earned, 0) FROM users WHERE user_id = ?", (uid,)) as cur:
                    erow = await cur.fetchone()
                    earned = round(float(erow[0] or 0.0), 2) if erow else 0.0
            ref_link = f"https://t.me/{BOT_USERNAME}?start={uid}"
            pct = int(get_ref_percent(cnt) * 100)
            lang = u["lang"]

            if lang == "ru":
                promo_msg = (
                    f"🚀 <b>Виртуальные номера, SMM и бесплатные инструменты — в одном боте!</b>\n\n"
                    f"📱 <b>Номера:</b> WhatsApp, Telegram, Instagram, TikTok (20+ стран, авто-возврат если нет SMS)\n"
                    f"📈 <b>SMM услуги:</b> Instagram, TikTok, Telegram, YouTube\n"
                    f"📧 <b>Временная почта:</b> OTP-почта от {TEMP_MAIL_PRICE} AZN\n"
                    f"🛠 <b>Бесплатно:</b> Загрузчик TikTok/Reels без водяного знака и BIN чекер\n\n"
                    f"👇 <b>Переходи и пользуйся:</b>\n{ref_link}"
                )
                share_plain = "🚀 Виртуальные номера (WhatsApp, TG, IG, TikTok), SMM и бесплатный загрузчик видео — всё в одном боте!"
                next_info = f"до 10%: <b>{11 - cnt}</b>" if cnt <= 10 else (f"до 15%: <b>{31 - cnt}</b>" if cnt <= 30 else "🏆 Макс. уровень")
                stat_msg = (
                    f"📊 <b>Ваша реферальная статистика</b>\n\n"
                    f"🔗 Ссылка: <code>{ref_link}</code>\n"
                    f"👤 Приглашено (подтв.): <b>{cnt}</b>\n"
                    f"🏆 Текущий уровень: <b>{pct}%</b> ({next_info})\n"
                    f"💰 Заработано: <b>{earned:.2f} AZN</b>\n\n"
                    f"🎁 За каждого друга: <b>+{REF_JOIN_BONUS:.2f} AZN</b>\n"
                    f"💸 С каждого пополнения друзей: <b>{pct}%</b>\n"
                    f"<i>Уровни: 0-10 (5%) | 11-30 (10%) | 31+ (15%)</i>\n\n"
                    f"👆 <i>Скопируйте или перешлите сообщение выше в группы, либо нажмите кнопку ниже:</i>"
                )
                share_btn_txt = "📤 Поделиться в чат / группу"
            elif lang == "en":
                promo_msg = (
                    f"🚀 <b>Virtual Numbers, SMM & Free Tools — All in One Bot!</b>\n\n"
                    f"📱 <b>Virtual Numbers:</b> WhatsApp, Telegram, Instagram, TikTok (20+ countries, auto-refund if no SMS)\n"
                    f"📈 <b>SMM Services:</b> Instagram, TikTok, Telegram, YouTube\n"
                    f"📧 <b>Temp Mail:</b> Disposable OTP email from {TEMP_MAIL_PRICE} AZN\n"
                    f"🛠 <b>Free Tools:</b> No-watermark TikTok/Reels downloader & BIN Checker\n\n"
                    f"👇 <b>Join and try now:</b>\n{ref_link}"
                )
                share_plain = "🚀 Virtual numbers (WhatsApp, TG, IG, TikTok), SMM services & free video downloader in one bot!"
                next_info = f"to 10%: <b>{11 - cnt}</b>" if cnt <= 10 else (f"to 15%: <b>{31 - cnt}</b>" if cnt <= 30 else "🏆 Max tier")
                stat_msg = (
                    f"📊 <b>Your Referral Statistics</b>\n\n"
                    f"🔗 Your link: <code>{ref_link}</code>\n"
                    f"👤 Verified invites: <b>{cnt}</b>\n"
                    f"🏆 Current tier: <b>{pct}%</b> ({next_info})\n"
                    f"💰 Total earned: <b>{earned:.2f} AZN</b>\n\n"
                    f"🎁 Per verified invite: <b>+{REF_JOIN_BONUS:.2f} AZN</b>\n"
                    f"💸 From friends' top-ups: <b>{pct}%</b>\n"
                    f"<i>Tiers: 0-10 (5%) | 11-30 (10%) | 31+ (15%)</i>\n\n"
                    f"👆 <i>Copy or forward the message above to groups, or tap the button below:</i>"
                )
                share_btn_txt = "📤 Share to Group / Friend"
            else:
                promo_msg = (
                    f"🚀 <b>Virtual Nömrə, SMM və Pulsuz Alətlər — Tək Botda!</b>\n\n"
                    f"📱 <b>Virtual Nömrələr:</b> WhatsApp, Telegram, Instagram, TikTok (20+ ölkə, kod gəlməsə pul 100% geri qayıdır)\n"
                    f"📈 <b>SMM Xidmətləri:</b> Instagram, TikTok, Telegram, YouTube\n"
                    f"📧 <b>Temp Mail:</b> Təsdiq kodları üçün {TEMP_MAIL_PRICE} AZN-dən müvəqqəti poçt\n"
                    f"🛠 <b>Pulsuz Alətlər:</b> Loqosuz TikTok/Reels yükləyici və BIN yoxlayıcı\n\n"
                    f"💳 Kripto, Telegram Stars və Kartla sürətli ödəniş!\n"
                    f"👇 <b>İndi qoşul və yoxla:</b>\n{ref_link}"
                )
                share_plain = "🚀 Virtual nömrələr (WhatsApp, TG, IG, TikTok), SMM xidmətləri və pulsuz video yükləyici — hamısı tək botda!"
                if cnt <= 10:
                    next_info = f"10%-ə qalan: <b>{11 - cnt}</b> dəvət"
                elif cnt <= 30:
                    next_info = f"15%-ə qalan: <b>{31 - cnt}</b> dəvət"
                else:
                    next_info = "🏆 Maksimum pillədəsiniz"
                stat_msg = (
                    f"📊 <b>Sizin Dəvət Statistikanız</b>\n\n"
                    f"🔗 Linkiniz: <code>{ref_link}</code>\n"
                    f"👤 Təsdiqlənmiş dəvət: <b>{cnt} nəfər</b>\n"
                    f"🏆 Cari pilləniz: <b>{pct}%</b> ({next_info})\n"
                    f"💰 Ümumi qazancınız: <b>{earned:.2f} AZN</b>\n\n"
                    f"🎁 Hər təsdiqlənmiş dəvət: <b>+{REF_JOIN_BONUS:.2f} AZN</b>\n"
                    f"💸 Dostlarınızın hər balans artımından: <b>{pct}%</b>\n"
                    f"<i>Pillələr: 0-10 (5%) | 11-30 (10%) | 31+ (15%)</i>\n\n"
                    f"👆 <i>Yuxarıdakı hazır mətni kopyalayıb qruplara ata və ya aşağıdakı düymə ilə paylaşa bilərsiniz:</i>"
                )
                share_btn_txt = "📤 Qrupa / Dosta Paylaş"

            kb_ref = InlineKeyboardMarkup()
            kb_ref.row(InlineKeyboardButton(share_btn_txt, url=f"https://t.me/share/url?url={quote(ref_link)}&text={quote(share_plain)}"))
            await bot.send_message(message.chat.id, promo_msg, parse_mode="HTML", disable_web_page_preview=True)
            await bot.send_message(message.chat.id, stat_msg, parse_mode="HTML", reply_markup=kb_ref)
            return
        elif txt == t["menu_promo"]:
            user_states[uid] = {"step": "waiting_promo"}
            await bot.send_message(message.chat.id, t.get("promo_enter", "🎁 Promokodu yazın:"))
            return
        elif txt == t["menu_sup"]:
            user_states[uid] = {"step": "waiting_support"}
            await bot.send_message(message.chat.id, "🆘 Mesajınızı yazın:")
            return
        elif txt == t["menu_info"]:
            user_states.pop(uid, None)
            info_msg = t["rules_title"].rsplit("\n\n", 1)[0]
            await bot.send_message(message.chat.id, info_msg, parse_mode="HTML")
            return
        elif txt == t["menu_lang"]:
            kb = InlineKeyboardMarkup()
            kb.row(InlineKeyboardButton("🇦🇿 AZ", callback_data="setlang_az"), InlineKeyboardButton("🇷🇺 RU", callback_data="setlang_ru"), InlineKeyboardButton("🇬🇧 EN", callback_data="setlang_en"))
            await bot.send_message(message.chat.id, "🌐 Dil seçin / Выберите язык / Choose language:", reply_markup=kb)
            return
        elif txt == t["menu_admin"] and uid in ADMIN_IDS:
            user_states.pop(uid, None)
            await bot.send_message(message.chat.id, "⚙️ <b>Admin Panel</b> aktivdir. Aşağıdakı menyudan seçin:", parse_mode="HTML", reply_markup=admin_reply_menu())
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["back"]:
            user_states.pop(uid, None)
            await bot.send_message(message.chat.id, "🏠 <b>Əsas Menyu</b>", parse_mode="HTML", reply_markup=main_reply_menu(uid, u["lang"]))
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["stats"]:
            user_states.pop(uid, None)
            wmsg = await bot.send_message(message.chat.id, "⏳ Statistika hesablanır...")
            stxt, skb = await build_stats_view()
            await safe_edit(stxt, message.chat.id, wmsg.message_id, parse_mode="HTML", reply_markup=skb)
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["search"]:
            user_states[uid] = {"step": "adm_search"}
            await bot.send_message(message.chat.id, "🔍 Axtarmaq istədiyiniz <code>USER_ID</code> və ya <code>@username</code> yazın:", parse_mode="HTML", reply_markup=admin_back_kb("adm_home"))
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["users"]:
            user_states.pop(uid, None)
            utxt, ukb = await build_users_view("all", 0)
            await bot.send_message(message.chat.id, utxt, parse_mode="HTML", reply_markup=ukb)
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["pending"]:
            user_states.pop(uid, None)
            ptxt, pkb = await render_pending_view(0)
            await bot.send_message(message.chat.id, ptxt, parse_mode="HTML", reply_markup=pkb)
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["promos"]:
            user_states.pop(uid, None)
            prtxt, prkb = await render_promos_view()
            await bot.send_message(message.chat.id, prtxt, parse_mode="HTML", reply_markup=prkb)
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["settings"]:
            user_states.pop(uid, None)
            settxt, setkb = await build_settings_view()
            await bot.send_message(message.chat.id, settxt, parse_mode="HTML", reply_markup=setkb)
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["broadcast"]:
            user_states[uid] = {"step": "adm_broadcast"}
            await bot.send_message(message.chat.id, "📣 Bütün istifadəçilərə göndəriləcək mesajı yazın:", parse_mode="HTML", reply_markup=admin_back_kb("adm_home"))
            return
        elif uid in ADMIN_IDS and txt == ADMIN_BTNS["stock"]:
            user_states.pop(uid, None)
            wmsg = await bot.send_message(message.chat.id, "⏳ Stoklar yoxlanılır...")
            alerts_sent = await run_stock_growth_check(manual_uid=uid)
            if alerts_sent == 0:
                await safe_edit(f"ℹ️ Son yoxlamadan bəri <b>{STOCK_ALERT_MIN}+</b> ədəd artan stok tapılmadı.", message.chat.id, wmsg.message_id, parse_mode="HTML")
            else:
                await safe_edit(f"✅ <b>{alerts_sent}</b> stok artımı aşkarlandı və göndərildi!", message.chat.id, wmsg.message_id, parse_mode="HTML")
            return

    state = user_states.get(uid)
    if not state:
        return
    step = state["step"]

    if step == "waiting_bin" and message.content_type == "text":
        if is_rate_limited(uid, "bin_chk", 3.0):
            await bot.send_message(message.chat.id, "⏳ Zəhmət olmasa 3 saniyə gözləyin...")
            return
        bin_num = "".join(c for c in message.text.strip() if c.isdigit())[:8]
        if len(bin_num) < 6:
            await bot.send_message(message.chat.id, t.get("bin_min6", "❌ Min 6 digits"), parse_mode="HTML")
            return
        user_states.pop(uid, None)
        wait_msg = await bot.send_message(message.chat.id, t.get("bin_wait", "⏳..."))
        try:
            timeout = aiohttp.ClientTimeout(total=10)
            headers = {"Accept-Version": "3"}
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get(f"https://lookup.binlist.net/{bin_num}") as r:
                    if r.status == 404:
                        await safe_edit(t.get("bin_404", "❌ Not found"), message.chat.id, wait_msg.message_id)
                        return
                    elif r.status == 429:
                        await safe_edit(t.get("bin_429", "⚠️ Rate limit"), message.chat.id, wait_msg.message_id)
                        return
                    elif r.status != 200:
                        await safe_edit("❌ Xidmət müvəqqəti əlçatan deyil.", message.chat.id, wait_msg.message_id)
                        return
                    data = await r.json()
            scheme = (data.get("scheme") or "-").upper()
            ctype = (data.get("type") or "-").upper()
            brand = data.get("brand") or "-"
            country = data.get("country") or {}
            c_name = country.get("name") or "-"
            c_emoji = country.get("emoji") or "🌍"
            bank = data.get("bank") or {}
            b_name = bank.get("name") or "-"
            res_text = (
                f"🔍 <b>BIN Məlumatı:</b> <code>{bin_num}</code>\n\n"
                f"💳 <b>Sistem:</b> {html.escape(scheme)}\n"
                f"🏷 <b>Növ:</b> {html.escape(ctype)} ({html.escape(brand)})\n"
                f"{c_emoji} <b>Ölkə:</b> {html.escape(c_name)}\n"
                f"🏦 <b>Bank:</b> {html.escape(b_name)}"
            )
            await safe_edit(res_text, message.chat.id, wait_msg.message_id, parse_mode="HTML")
        except Exception:
            await safe_edit(t.get("bin_err", "❌ Error"), message.chat.id, wait_msg.message_id)
        return

    if step == "waiting_video_link" and message.content_type == "text":
        url = message.text.strip()
        if not url.startswith("http"):
            await bot.send_message(message.chat.id, t.get("vid_bad_url", "❌ Invalid URL"))
            return
        user_states[uid] = {"step": "waiting_video_choice", "video_url": url}
        kb = InlineKeyboardMarkup()
        kb.row(
            InlineKeyboardButton(t.get("vid_btn_v", "🎬 Video"), callback_data="dl_vid"),
            InlineKeyboardButton(t.get("vid_btn_a", "🎵 MP3"), callback_data="dl_mp3")
        )
        await bot.send_message(message.chat.id, t.get("vid_fmt", "📥 Format:"), parse_mode="HTML", reply_markup=kb)
        return

    if step == "smm_wait_link" and message.content_type == "text":
        state["link"] = message.text.strip()
        state["step"] = "smm_wait_qty"
        await bot.send_message(message.chat.id, f"🔢 İndi <b>sayı</b> yazın (Min: {state['min']} | Max: {state['max']}):", parse_mode="HTML")
        return
    elif step == "smm_wait_qty" and message.content_type == "text":
        try:
            qty = int(message.text.strip())
            if qty < state["min"] or qty > state["max"]:
                await bot.send_message(message.chat.id, f"❌ Say {state['min']} ilə {state['max']} arasında olmalıdır.")
                return
        except ValueError:
            await bot.send_message(message.chat.id, "❌ Düzgün rəqəm yazın.")
            return
        user_states.pop(uid, None)
        total_price = round(state["rate_azn"] * (qty / 1000.0), 2)
        total_cost = round(state["cost_azn_1k"] * (qty / 1000.0), 2)
        if total_price < 0.01:
            total_price = 0.01
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute(
                "UPDATE users SET balance = ROUND((balance - ?)::numeric, 2)::double precision WHERE user_id = ? AND balance >= ?",
                (total_price, uid, total_price)
            )
            if cur.rowcount == 0:
                await bot.send_message(message.chat.id, f"❌ Balans kifayət deyil! Lazım olan məbləğ: {total_price} AZN")
                return
            await db.commit()
        res = await peakerr_request({
            "action": "add",
            "service": state["sid"],
            "link": state["link"],
            "quantity": qty
        }, retries=0)
        if isinstance(res, dict) and "order" in res:
            oid = int(res["order"])
            now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute(
                    "INSERT INTO smm_orders (order_id, user_id, service_id, service_name, link, quantity, price, cost, status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'Pending', ?)",
                    (oid, uid, state["sid"], state["sname"], state["link"], qty, total_price, total_cost, now_str)
                )
                await db.commit()
            kb_smm = InlineKeyboardMarkup()
            kb_smm.row(
                InlineKeyboardButton("🔄 Refill (Bərpa)", callback_data=f"smm_refill_{oid}"),
                InlineKeyboardButton("❌ Ləğv Et", callback_data=f"smm_cancel_{oid}")
            )
            await bot.send_message(message.chat.id, f"✅ <b>SMM Sifariş Qəbul Edildi!</b>\n🆔 Sifariş ID: <code>#{oid}</code>\n💵 Çıxılan məbləğ: <b>{total_price} AZN</b>", parse_mode="HTML", reply_markup=kb_smm)
        else:
            await update_balance(uid, total_price)
            err = res.get("error", "Naməlum xəta") if isinstance(res, dict) else "API xətası"
            if "fund" in str(err).lower() or "balance" in str(err).lower():
                await bot.send_message(message.chat.id, "⚠️ Texniki problem baş verdi. Adminə məlumat verildi, balansınız geri qaytarıldı.")
                for adm in ADMIN_IDS:
                    try:
                        await bot.send_message(adm, f"🚨 <b>Peakerr hesabında balans bitib!</b>\n👤 İstifadəçi: <code>{uid}</code> | Cəhd: {total_price} AZN", parse_mode="HTML")
                    except Exception:
                        pass
            else:
                await bot.send_message(message.chat.id, f"❌ Xəta: {err}")
        return

    if step == "waiting_promo" and message.content_type == "text":
        user_states.pop(uid, None)
        pcode = message.text.strip().upper()
        now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("BEGIN")
            try:
                async with db.execute("SELECT amount, uses_left, expires_at FROM promocodes WHERE code = ?", (pcode,)) as cur:
                    row = await cur.fetchone()
                if not row or row[1] <= 0 or (row[2] and row[2] < now_str):
                    await db.rollback()
                    await bot.send_message(message.chat.id, "❌ Promokod etibarsızdır və ya vaxtı bitib.")
                    return
                async with db.execute("SELECT 1 FROM promo_uses WHERE user_id = ? AND code = ?", (uid, pcode)) as cur:
                    if await cur.fetchone():
                        await db.rollback()
                        await bot.send_message(message.chat.id, "❌ Bu promokodu artıq istifadə etmisiniz.")
                        return
                cur_upd = await db.execute("UPDATE promocodes SET uses_left = uses_left - 1 WHERE code = ? AND uses_left > 0", (pcode,))
                if cur_upd.rowcount == 0:
                    await db.rollback()
                    await bot.send_message(message.chat.id, "❌ Limit bitib.")
                    return
                amt = round(float(row[0]), 2)
                await db.execute("INSERT INTO promo_uses (user_id, code) VALUES (?, ?)", (uid, pcode))
                await db.execute("UPDATE users SET balance = ROUND((balance + ?)::numeric, 2)::double precision WHERE user_id = ?", (amt, uid))
                await db.commit()
            except Exception:
                await db.rollback()
                await bot.send_message(message.chat.id, "❌ Xəta baş verdi.")
                return
        await bot.send_message(message.chat.id, f"🎉 <b>{pcode}</b> aktivləşdirildi! +{amt} AZN", parse_mode="HTML")

    elif step == "waiting_support" and message.content_type == "text":
        user_states.pop(uid, None)
        kb = InlineKeyboardMarkup()
        kb.row(InlineKeyboardButton("✍️ Cavabla", callback_data=f"sup_reply_{uid}"))
        if message.from_user.username:
            kb.row(InlineKeyboardButton("💬 DM", url=f"https://t.me/{message.from_user.username}"))
        for adm in ADMIN_IDS:
            try:
                await bot.send_message(adm, f"🆘 <b>Dəstək</b>\n👤 {html.escape(message.from_user.first_name or '')} (<code>{uid}</code>)\n💬 {html.escape(message.text)}", parse_mode="HTML", reply_markup=kb)
            except Exception:
                pass
        await bot.send_message(message.chat.id, "✅ Mesajınız göndərildi.")

    elif step == "adm_pay_edit" and uid in ADMIN_IDS and message.content_type == "text":
        try:
            real_amt = round(float(message.text.replace(",", ".")), 2)
            if not math.isfinite(real_amt) or real_amt <= 0 or real_amt > 5000:
                await bot.send_message(message.chat.id, "❌ Düzgün müsbət məbləğ yazın.")
                return
        except ValueError:
            await bot.send_message(message.chat.id, "❌ Yalnız rəqəm yazın (məs: 5.00).")
            return
        pay_id = state["pay_id"]
        msg_chat_id = state.get("msg_chat_id")
        msg_id = state.get("msg_id")
        user_states.pop(uid, None)
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute("UPDATE payments SET status = 'APPROVED', amount = ? WHERE id = ? AND status = 'PENDING'", (real_amt, pay_id))
            if cur.rowcount == 0:
                await bot.send_message(message.chat.id, "⚠️ Bu ödəniş artıq emal edilib.")
                return
            async with db.execute("SELECT user_id FROM payments WHERE id = ?", (pay_id,)) as c2:
                target_uid = (await c2.fetchone())[0]
            await db.commit()
        await update_balance(target_uid, real_amt)
        if msg_chat_id and msg_id:
            try:
                await bot.edit_message_reply_markup(msg_chat_id, msg_id, reply_markup=None)
            except Exception:
                pass
        await bot.send_message(message.chat.id, f"✅ Ödəniş #{pay_id} faktiki məbləğlə təsdiqləndi (<code>{target_uid}</code> -> <b>+{real_amt:.2f} AZN</b>).", parse_mode="HTML")
        try:
            await bot.send_message(target_uid, f"🎉 Ödənişiniz təsdiqləndi! Balansınıza <b>{real_amt:.2f} AZN</b> əlavə edildi.", parse_mode="HTML")
        except Exception:
            pass
        await give_ref_deposit_bonus(target_uid, real_amt)

    elif step == "waiting_amount" and message.content_type == "text":
        if message.text.startswith("/"):
            user_states.pop(uid, None)
            return
        try:
            raw_amt = round(float(message.text.replace(",", ".")), 2)
            await send_card_payment_instructions(message.chat.id, uid, raw_amt)
        except ValueError:
            await bot.send_message(message.chat.id, "❌ Rəqəm yazın (məs: 5).")

    elif step == "waiting_proof":
        if message.content_type == "text" and message.text.startswith("/"):
            user_states.pop(uid, None)
            return
        receipt_uid = None
        if message.content_type == "photo":
            receipt_uid = message.photo[-1].file_unique_id
        elif message.content_type == "document":
            receipt_uid = message.document.file_unique_id
        elif message.content_type == "text":
            if len(message.text.strip()) < 4:
                await bot.send_message(message.chat.id, "❌ Zəhmət olmasa qəbz şəklini, PDF faylını və ya tam əməliyyat məlumatını göndərin.")
                return
        else:
            await bot.send_message(message.chat.id, "❌ Yalnız qəbz şəkli, PDF fayl və ya əməliyyat mətni göndərə bilərsiniz.")
            return

        if receipt_uid:
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute("SELECT id FROM payments WHERE receipt_uid = ? AND status IN ('PENDING', 'APPROVED')", (receipt_uid,)) as cur:
                    if await cur.fetchone():
                        await bot.send_message(message.chat.id, "❌ Bu qəbz artıq sistemdə istifadə olunub! Yeni ödəniş qəbzini göndərin.")
                        return

        amount = state["amount"]
        user_states.pop(uid, None)
        now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute(
                "INSERT INTO payments (user_id, amount, status, created_at, receipt_uid) VALUES (?, ?, 'PENDING', ?, ?)",
                (uid, amount, now_str, receipt_uid)
            )
            pay_id = cur.lastrowid
            await db.commit()

        kb = InlineKeyboardMarkup()
        kb.row(
            InlineKeyboardButton(f"✅ Təsdiqlə ({amount:.2f} AZN)", callback_data=f"pay_ok_{pay_id}"),
            InlineKeyboardButton("❌ Rədd et", callback_data=f"pay_no_{pay_id}")
        )
        kb.row(InlineKeyboardButton("✏️ Faktiki Məbləğlə Təsdiqlə", callback_data=f"pay_edit_{pay_id}"))
        uname = f"@{message.from_user.username}" if message.from_user.username else "Yoxdur"
        cap = f"🔔 <b>Kart Ödənişi #{pay_id}</b>\n👤 <code>{uid}</code> ({uname})\n💵 Gözlənilən: <b>{amount:.2f} AZN</b>"
        for adm in ADMIN_IDS:
            try:
                if message.content_type == "photo":
                    await bot.send_photo(adm, message.photo[-1].file_id, caption=cap, parse_mode="HTML", reply_markup=kb)
                elif message.content_type == "document":
                    await bot.send_document(adm, message.document.file_id, caption=cap, parse_mode="HTML", reply_markup=kb)
                else:
                    await bot.send_message(adm, cap + f"\n📝 <code>{html.escape(message.text or '')}</code>", parse_mode="HTML", reply_markup=kb)
            except Exception:
                pass
        await bot.send_message(message.chat.id, "✅ Qəbz adminə göndərildi. Təsdiqləndikdən sonra balansınız avtomatik artacaq.")

    elif uid in ADMIN_IDS and message.content_type == "text":
        user_states.pop(uid, None)
        txt = message.text.strip()
        if step == "adm_sup_reply":
            try:
                await bot.send_message(state["target_uid"], f"👨‍💻 <b>Admin:</b>\n{html.escape(txt)}", parse_mode="HTML")
                await bot.send_message(uid, "✅ Göndərildi.", reply_markup=admin_back_kb("adm_home"))
            except Exception:
                await bot.send_message(uid, "❌ Göndərilmədi.", reply_markup=admin_back_kb("adm_home"))
        elif step == "adm_search":
            t_uid = None
            if txt.isdigit():
                t_uid = int(txt)
            else:
                uname_q = txt.lstrip("@").lower()
                async with aiosqlite.connect(DB_PATH) as db:
                    async with db.execute("SELECT user_id FROM users WHERE LOWER(username) = ? LIMIT 1", (uname_q,)) as cur:
                        r = await cur.fetchone()
                        if r:
                            t_uid = r[0]
            if not t_uid:
                await bot.send_message(uid, "❌ İstifadəçi tapılmadı.", reply_markup=admin_back_kb("adm_home"))
                return
            card_txt, card_kb = await build_user_card(t_uid)
            if not card_txt:
                await bot.send_message(uid, "❌ İstifadəçi tapılmadı.", reply_markup=admin_back_kb("adm_home"))
                return
            await bot.send_message(uid, card_txt, parse_mode="HTML", reply_markup=card_kb)
        elif step in ("adm_q_addbal", "adm_q_subbal"):
            t_uid = state["target_uid"]
            try:
                amt = float(txt.replace(",", ".")) * (-1 if step == "adm_q_subbal" else 1)
                if not math.isfinite(amt) or amt == 0:
                    raise ValueError("Invalid")
                await update_balance(t_uid, amt)
                card_txt, card_kb = await build_user_card(t_uid)
                await bot.send_message(uid, f"✅ Balans yeniləndi ({'+' if amt > 0 else ''}{round(amt, 2)} AZN).\n\n" + (card_txt or ""), parse_mode="HTML", reply_markup=card_kb or admin_back_kb("adm_home"))
            except Exception:
                await bot.send_message(uid, "❌ Düzgün məbləğ yazın (məs: <code>2.5</code>).", parse_mode="HTML", reply_markup=admin_back_kb(f"adm_view_{t_uid}"))
        elif step in ("adm_set_margin", "adm_set_usd", "adm_set_refbonus", "adm_set_stockmin"):
            try:
                val = float(txt.replace(",", "."))
                if not math.isfinite(val):
                    raise ValueError("NaN")
                if step == "adm_set_margin":
                    if val < 1.0 or val > 10.0:
                        raise ValueError("Range")
                    await set_setting("margin", str(round(val, 2)))
                elif step == "adm_set_usd":
                    if val <= 0 or val > 20.0:
                        raise ValueError("Range")
                    await set_setting("usd_to_azn", str(round(val, 2)))
                elif step == "adm_set_refbonus":
                    if val < 0 or val > 5.0:
                        raise ValueError("Range")
                    await set_setting("ref_join_bonus", str(round(val, 2)))
                elif step == "adm_set_stockmin":
                    if val < 0:
                        raise ValueError("Range")
                    await set_setting("stock_alert_min", str(int(val)))
                await load_dynamic_settings()
                stxt, skb = await build_settings_view()
                await bot.send_message(uid, "✅ Yeniləndi!\n\n" + stxt, parse_mode="HTML", reply_markup=skb)
            except Exception:
                await bot.send_message(uid, "❌ Düzgün rəqəm daxil edin.", reply_markup=admin_back_kb("adm_settings"))
        elif step == "adm_promo":
            try:
                pcode, pamt, puses, pdays = txt.split()
                pamt_f, puses_i, pdays_i = float(pamt), int(puses), int(pdays)
                if not math.isfinite(pamt_f) or pamt_f <= 0 or puses_i <= 0 or pdays_i <= 0:
                    raise ValueError("Invalid")
                exp = (baku_now() + timedelta(days=pdays_i)).strftime("%Y-%m-%d %H:%M:%S")
                async with aiosqlite.connect(DB_PATH) as db:
                    await db.execute("INSERT OR REPLACE INTO promocodes (code, amount, uses_left, expires_at) VALUES (?, ?, ?, ?)", (pcode.upper(), round(pamt_f, 2), puses_i, exp))
                    await db.commit()
                await bot.send_message(uid, f"✅ Promokod yaradıldı: <code>{pcode.upper()}</code>", parse_mode="HTML", reply_markup=admin_back_kb("adm_promos"))
            except Exception:
                await bot.send_message(uid, "❌ Format: <code>KOD MƏBLƏĞ SAY GÜN</code>", parse_mode="HTML", reply_markup=admin_back_kb("adm_promos"))
        elif step == "adm_channel":
            txt = txt.replace("https://t.me/", "@").replace("http://t.me/", "@").lstrip("/")
            await set_setting("req_channel", txt)
            await bot.send_message(uid, "✅ Kanal yeniləndi.", reply_markup=admin_back_kb("adm_settings"))
        elif step == "adm_logch":
            await set_setting("log_channel", txt)
            await bot.send_message(uid, "✅ Log kanalı yeniləndi.", reply_markup=admin_back_kb("adm_settings"))
        elif step == "adm_card":
            if txt.lower() in ("sil", "off", "yox", "-", "0"):
                await set_setting("card_number", "")
                await bot.send_message(uid, "✅ Kart silindi! Ödəniş menyusunda yalnız Stars və Kripto görünəcək.", reply_markup=admin_back_kb("adm_settings"))
            else:
                await set_setting("card_number", txt)
                await bot.send_message(uid, "✅ Kart yeniləndi.", reply_markup=admin_back_kb("adm_settings"))
        elif step == "adm_broadcast":
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute("SELECT user_id FROM users WHERE is_banned = 0 AND is_active = 1") as cur:
                    users = await cur.fetchall()
            sent, blocked = 0, 0
            for (t_uid,) in users:
                try:
                    await bot.send_message(t_uid, f"📣 <b>Bildiriş:</b>\n\n{html.escape(txt)}", parse_mode="HTML")
                    sent += 1
                except ApiTelegramException as e:
                    if e.error_code == 403:
                        blocked += 1
                        async with aiosqlite.connect(DB_PATH) as db:
                            await db.execute("UPDATE users SET is_active = 0 WHERE user_id = ?", (t_uid,))
                            await db.commit()
                except Exception:
                    pass
                await asyncio.sleep(0.05)
            await bot.send_message(uid, f"✅ Göndərildi: {sent} | Bloklayan (passiv): {blocked}", reply_markup=admin_back_kb("adm_home"))

# ================= STOK BİLDİRİŞİ ARXA PLAN TASKI =================
_SEEN_CRYPTO_INVOICES = set()

async def crypto_watcher_loop():
    while True:
        await asyncio.sleep(15)
        if not CRYPTO_PAY_TOKEN:
            continue
        headers = {"Crypto-Pay-API-Token": CRYPTO_PAY_TOKEN}
        timeout = aiohttp.ClientTimeout(total=15)
        try:
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get("https://pay.crypt.bot/api/getInvoices?status=paid&count=50") as r:
                    data = await r.json()
            if not data.get("ok"):
                continue
            items = data.get("result", {}).get("items", [])
            for inv in items:
                inv_id = inv.get("invoice_id")
                if not inv_id or inv_id in _SEEN_CRYPTO_INVOICES:
                    continue
                pl = inv.get("payload") or ""
                if not pl.startswith("crypto_"):
                    _SEEN_CRYPTO_INVOICES.add(inv_id)
                    continue
                parts = pl.split("_")
                if len(parts) != 3:
                    _SEEN_CRYPTO_INVOICES.add(inv_id)
                    continue
                uid = int(parts[1])
                amt = float(parts[2])
                if uid <= 0 or amt <= 0:
                    _SEEN_CRYPTO_INVOICES.add(inv_id)
                    continue
                now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")
                credited = False
                async with aiosqlite.connect(DB_PATH) as db:
                    await db.execute("BEGIN")
                    try:
                        cur = await db.execute(
                            "INSERT OR IGNORE INTO paid_invoices (invoice_id, user_id, amount, method, created_at) VALUES (?, ?, ?, 'cryptobot', ?)",
                            (f"crypto_{inv_id}", uid, amt, now_str)
                        )
                        if cur.rowcount > 0:
                            await db.execute(
                                "UPDATE users SET balance = ROUND((balance + ?)::numeric, 2)::double precision WHERE user_id = ?",
                                (amt, uid)
                            )
                            await db.commit()
                            credited = True
                        else:
                            await db.rollback()
                    except Exception:
                        await db.rollback()
                        raise
                _SEEN_CRYPTO_INVOICES.add(inv_id)
                if credited:
                    if "give_ref_deposit_bonus" in globals():
                        await give_ref_deposit_bonus(uid, amt)
                    try:
                        await bot.send_message(
                            uid,
                            f"✅ <b>CryptoBot Ödənişi Təsdiqləndi!</b>\n💰 Balansınıza <b>+{amt} AZN</b> əlavə edildi.",
                            parse_mode="HTML"
                        )
                    except Exception:
                        pass
        except Exception as e:
            print("CryptoBot watcher xətası:", e)

async def stock_watcher_loop():
    while True:
        await asyncio.sleep(60)
        try:
            async with aiosqlite.connect(DB_PATH) as db:
                async with db.execute("SELECT DISTINCT service, country_id FROM stock_alerts") as cur:
                    pairs = await cur.fetchall()
            for scode, cid in pairs:
                prices_data = await get_service_prices(scode)
                try:
                    count = 0 if is_oos(scode, cid) else int(prices_data[cid][scode]["count"])
                    if count > 0:
                        async with aiosqlite.connect(DB_PATH) as db:
                            async with db.execute("SELECT user_id FROM stock_alerts WHERE service = ? AND country_id = ?", (scode, cid)) as cur:
                                uids = await cur.fetchall()
                            await db.execute("DELETE FROM stock_alerts WHERE service = ? AND country_id = ?", (scode, cid))
                            await db.commit()
                        for (u_id,) in uids:
                            try:
                                await bot.send_message(u_id, f"🔔 <b>Stok gəldi!</b> {scode.upper()} ({count} ədəd)", parse_mode="HTML")
                            except Exception:
                                pass
                except Exception:
                    pass
        except Exception:
            pass


async def run_stock_growth_check(manual_uid: int = None) -> int:
    if STOCK_ALERT_MIN <= 0 and manual_uid is None:
        return 0
    raw_snap = await get_setting("stock_snapshot", "")
    old_snap = {}
    first_run = False
    if raw_snap:
        try:
            old_snap = json.loads(raw_snap)
        except Exception:
            old_snap = {}
    else:
        first_run = True

    new_snap = dict(old_snap)
    increases = []

    for sname, scode in SERVICES.items():
        prices_data = await get_service_prices(scode)
        if not isinstance(prices_data, dict):
            continue
        for cname, cid in COUNTRIES.items():
            try:
                info = prices_data[cid][scode]
                cnt = 0 if is_oos(scode, cid) else int(info["count"])
                raw_cost = float(info["cost"])
            except Exception:
                continue
            key = f"{scode}_{cid}"
            if not first_run and key in old_snap:
                old_cnt = int(old_snap[key])
                diff = cnt - old_cnt
                threshold = STOCK_ALERT_MIN if STOCK_ALERT_MIN > 0 else 500
                if diff >= threshold and cnt > 0:
                    sell_price = round((raw_cost * USD_TO_AZN) * MARGIN, 2)
                    increases.append((diff, sname, cname, old_cnt, cnt, sell_price))
            new_snap[key] = cnt

    await set_setting("stock_snapshot", json.dumps(new_snap))
    if first_run or not increases:
        return 0

    increases.sort(key=lambda x: x[0], reverse=True)
    targets = [manual_uid] if manual_uid else ADMIN_IDS
    sent_count = 0
    now_str = baku_now().strftime("%Y-%m-%d %H:%M:%S")

    for diff, sname, cname, old_cnt, new_cnt, sell_price in increases[:5]:
        post_text = (
            f"📊 Stok yeniləndi — @{BOT_USERNAME}\n\n"
            f"🔹 {sname} ({cname}): +{diff:,} yeni nömrə\n"
            f"💰 Qiymət: {sell_price:.2f} AZN-dən başlayır\n\n"
            f"✅ Kod gəlməsə, pul 100% geri qaytarılır.\n"
            f"👉 @{BOT_USERNAME}"
        )
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("INSERT INTO channel_drafts (text, created_at) VALUES (?, ?) RETURNING id", (post_text, now_str)) as cur:
                d_row = await cur.fetchone()
            await db.commit()
        if not d_row:
            continue
        draft_id = d_row[0]
        kb = InlineKeyboardMarkup()
        kb.row(
            InlineKeyboardButton("📢 Kanala At", callback_data=f"post_ch_{draft_id}"),
            InlineKeyboardButton("🗑 Sil", callback_data=f"del_draft_{draft_id}")
        )
        for adm in targets:
            try:
                await bot.send_message(
                    adm,
                    f"📈 <b>Stok Artımı (+{diff:,} ədəd)!</b>\n\n<pre>{html.escape(post_text)}</pre>",
                    parse_mode="HTML",
                    reply_markup=kb
                )
            except Exception:
                pass
        sent_count += 1
    return sent_count

async def stock_growth_watcher_loop():
    await asyncio.sleep(15)
    try:
        await run_stock_growth_check()
    except Exception:
        pass
    while True:
        await asyncio.sleep(900)
        try:
            await run_stock_growth_check()
        except Exception:
            pass

async def main():
    await start_health_server()
    global BOT_USERNAME
    await init_db()
    me = await bot.get_me()
    BOT_USERNAME = me.username
    print(f"Bot işə düşdü: @{BOT_USERNAME}")
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, activation_id, phone, price, service, country_id FROM orders WHERE status = 'WAITING'") as cur:
            waiting_rows = await cur.fetchall()
    for w_uid, w_act, w_phone, w_price, w_srv, w_cid in waiting_rows:
        asyncio.create_task(wait_for_sms(w_uid, w_act, w_phone, w_price, w_srv, w_cid))
    asyncio.create_task(crypto_watcher_loop())
    asyncio.create_task(stock_watcher_loop())
    asyncio.create_task(stock_growth_watcher_loop())
    asyncio.create_task(smm_watcher_loop())
    asyncio.create_task(daily_report_loop())
    await bot.delete_webhook(drop_pending_updates=True)
    while True:
        try:
            await bot.infinity_polling(timeout=20, request_timeout=25)
        except Exception as e:
            print(f"Polling dayandı, 5s sonra yenidən başladılır: {e}", flush=True)
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(main())
