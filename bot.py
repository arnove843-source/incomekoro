"""
IncomeKoroBot — Telegram earning bot
"""

import asyncio
import logging
import os
import time
from datetime import datetime

import aiohttp
from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    ReplyKeyboardMarkup,
    Update,
)
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ConversationHandler,
    MessageHandler,
    filters,
    ContextTypes,
)

# ─── Config ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("IncomeKoroBot")

API_BASE = os.getenv("ADMIN_API_URL", "http://localhost:80/api")
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
ADMIN_IDS_ENV = os.getenv("ADMIN_IDS", "7411473308")
ADMIN_IDS = set(int(x.strip()) for x in ADMIN_IDS_ENV.split(",") if x.strip())
def _resolve_admin_url() -> str:
    base = os.getenv("WEB_ADMIN_URL", "").rstrip("/")
    if not base:
        domains = os.getenv("REPLIT_DOMAINS", "")
        first = domains.split(",")[0].strip() if domains else ""
        base = f"https://{first}" if first else "https://incomekorobot.replit.app"
    # Ensure the admin panel path is appended
    if not base.endswith("/admin-panel"):
        base = base.rstrip("/") + "/admin-panel"
    return base

WEB_ADMIN_URL = _resolve_admin_url()

ADMIN_CONTACTS = {
    "bonus": "@INCOMEKORO_BOUNS",
    "task": "@INCOMEKORO_TASK",
    "support": "@INCOMEKORO_SUPPORT",
}
PAYMENT_PROOF_CHANNEL = "https://t.me/INCOMEKORO_PAYMENT"

# ConversationHandler states
(
    AWAIT_WITHDRAW_AMOUNT,
    AWAIT_WITHDRAW_PAYMENT,
    AWAIT_WITHDRAW_DETAIL,
    AWAIT_PROMO_CODE,
    AWAIT_WITHDRAW_STATUS,
    AWAIT_SUPPORT_MSG,
    ADMIN_BROADCAST_MSG,
    ADMIN_BALANCE_ID,
    ADMIN_BALANCE_AMOUNT,
    ADMIN_TASK_NAME,
    ADMIN_TASK_LINK,
    ADMIN_TASK_REWARD,
    AWAIT_PROOF_SCREENSHOT,
    ADMIN_BROADCAST_TARGET,
    ADMIN_BROADCAST_UID,
) = range(15)

# ─── Persistent HTTP session (one TCP connection pool for all API calls) ───────

_http_session: aiohttp.ClientSession | None = None
_HTTP_TIMEOUT = aiohttp.ClientTimeout(total=15, connect=5)
_API_RETRIES = 3


def _get_session() -> aiohttp.ClientSession:
    global _http_session
    if _http_session is None or _http_session.closed:
        connector = aiohttp.TCPConnector(
            limit=20,
            ttl_dns_cache=300,
            enable_cleanup_closed=True,
        )
        _http_session = aiohttp.ClientSession(
            connector=connector,
            timeout=_HTTP_TIMEOUT,
            headers={"User-Agent": "IncomeKoroBot/1.0"},
        )
    return _http_session


async def _close_session() -> None:
    global _http_session
    if _http_session and not _http_session.closed:
        await _http_session.close()
        _http_session = None


# ─── API helpers (with retry + structured error logging) ──────────────────────

async def api_get(path: str) -> dict | list | None:
    url = f"{API_BASE}{path}"
    for attempt in range(1, _API_RETRIES + 1):
        try:
            async with _get_session().get(url) as r:
                if r.status == 200:
                    return await r.json()
                logger.warning("GET %s → HTTP %d (attempt %d/%d)", path, r.status, attempt, _API_RETRIES)
        except aiohttp.ClientConnectorError as e:
            logger.error("GET %s → connection error (attempt %d/%d): %s", path, attempt, _API_RETRIES, e)
        except asyncio.TimeoutError:
            logger.error("GET %s → timeout (attempt %d/%d)", path, attempt, _API_RETRIES)
        except Exception as e:
            logger.error("GET %s → unexpected error (attempt %d/%d): %s", path, attempt, _API_RETRIES, e)
        if attempt < _API_RETRIES:
            await asyncio.sleep(2 ** (attempt - 1))
    return None


async def api_post(path: str, data: dict) -> tuple[dict | None, int]:
    url = f"{API_BASE}{path}"
    for attempt in range(1, _API_RETRIES + 1):
        try:
            async with _get_session().post(url, json=data) as r:
                body = await r.json() if r.content_type == "application/json" else {}
                return body, r.status
        except aiohttp.ClientConnectorError as e:
            logger.error("POST %s → connection error (attempt %d/%d): %s", path, attempt, _API_RETRIES, e)
        except asyncio.TimeoutError:
            logger.error("POST %s → timeout (attempt %d/%d)", path, attempt, _API_RETRIES)
        except Exception as e:
            logger.error("POST %s → unexpected error (attempt %d/%d): %s", path, attempt, _API_RETRIES, e)
        if attempt < _API_RETRIES:
            await asyncio.sleep(2 ** (attempt - 1))
    return None, 500


async def api_patch(path: str, data: dict) -> dict | None:
    url = f"{API_BASE}{path}"
    for attempt in range(1, _API_RETRIES + 1):
        try:
            async with _get_session().patch(url, json=data) as r:
                if r.status == 200:
                    return await r.json()
                logger.warning("PATCH %s → HTTP %d (attempt %d/%d)", path, r.status, attempt, _API_RETRIES)
        except aiohttp.ClientConnectorError as e:
            logger.error("PATCH %s → connection error (attempt %d/%d): %s", path, attempt, _API_RETRIES, e)
        except asyncio.TimeoutError:
            logger.error("PATCH %s → timeout (attempt %d/%d)", path, attempt, _API_RETRIES)
        except Exception as e:
            logger.error("PATCH %s → unexpected error (attempt %d/%d): %s", path, attempt, _API_RETRIES, e)
        if attempt < _API_RETRIES:
            await asyncio.sleep(2 ** (attempt - 1))
    return None


# ─── Settings cache (TTL 60s) ─────────────────────────────────────────────────

_settings_cache: dict = {}
_settings_ts: float = 0.0


async def get_settings() -> dict:
    global _settings_cache, _settings_ts
    now = datetime.now().timestamp()
    if now - _settings_ts < 60 and _settings_cache:
        return _settings_cache
    data = await api_get("/settings")
    if data and isinstance(data, dict):
        _settings_cache = data
        _settings_ts = now
    return _settings_cache or {
        "withdrawEnabled": True,
        "withdrawDays": ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"],
        "minWithdrawAmount": 6666,
        "maxWithdrawAmount": 6666,
        "requiredTasks": 13,
        "requiredReferrals": 6,
        "referralReward": 444,
        "skipPenalty": 99,
        "leavePenaltyEnabled": True,
        "leavePenaltyAmount": 666,
        "leaveCheckIntervalHours": 1,
        "currencySymbol": "YZ",
        "dailyBonus": 50,
        "maintenanceMode": False,
        "paymentProofChannel": PAYMENT_PROOF_CHANNEL,
        "withdrawNotifyChannel": "",
    }


async def get_bot_settings() -> dict:
    data = await api_get("/bot/settings")
    return data or {"botName": "IncomeKoroBot", "welcomeMessage": "IncomeKoroBot-এ স্বাগতম!"}


# ─── Keyboard cache (TTL 60s) ─────────────────────────────────────────────────

_keyboard_cache: list = []
_keyboard_ts: float = 0.0

DEFAULT_KEYBOARD = [
    {"emoji": "📋", "label": "টাস্ক দেখুন",      "action": "tasks",    "visible": True,  "adminOnly": False},
    {"emoji": "💰", "label": "আমার ব্যালেন্স",   "action": "balance",  "visible": True,  "adminOnly": False},
    {"emoji": "💸", "label": "উইথড্র করুন",      "action": "withdraw", "visible": True,  "adminOnly": False},
    {"emoji": "👥", "label": "রেফার করুন",        "action": "referral", "visible": True,  "adminOnly": False},
    {"emoji": "🎁", "label": "প্রোমো কোড",        "action": "promo",    "visible": True,  "adminOnly": False},
    {"emoji": "ℹ️", "label": "তথ্য",              "action": "info",     "visible": True,  "adminOnly": False},
    {"emoji": "✅", "label": "অ্যাড টাস্ক",      "action": "add_task", "visible": True,  "adminOnly": False},
    {"emoji": "🔧", "label": "অ্যাডমিন প্যানেল", "action": "admin",    "visible": True,  "adminOnly": True},
]


async def get_keyboard_config() -> list:
    global _keyboard_cache, _keyboard_ts
    now = datetime.now().timestamp()
    if now - _keyboard_ts < 60 and _keyboard_cache:
        return _keyboard_cache
    data = await api_get("/bot/keyboard")
    if data and isinstance(data, list):
        _keyboard_cache = data
        _keyboard_ts = now
    return _keyboard_cache or DEFAULT_KEYBOARD


# ─── Keyboards ────────────────────────────────────────────────────────────────

async def build_main_keyboard(is_admin: bool = False) -> ReplyKeyboardMarkup:
    buttons = await get_keyboard_config()
    visible = [b for b in buttons if b.get("visible", True) and (not b.get("adminOnly", False) or is_admin)]
    rows: list[list[str]] = []
    for i in range(0, len(visible), 2):
        row = [f"{visible[i]['emoji']} {visible[i]['label']}"]
        if i + 1 < len(visible):
            row.append(f"{visible[i+1]['emoji']} {visible[i+1]['label']}")
        rows.append(row)
    return ReplyKeyboardMarkup(rows, resize_keyboard=True)


def admin_keyboard() -> ReplyKeyboardMarkup:
    rows = [
        ["📊 পরিসংখ্যান", "💸 উইথড্র অনুমোদন"],
        ["➕ টাস্ক যোগ", "📋 সব টাস্ক"],
        ["👤 ব্যালেন্স কন্ট্রোল", "📢 ব্রডকাস্ট"],
        ["🌐 ওয়েব অ্যাডমিন", "🔙 ফিরে যান"],
    ]
    return ReplyKeyboardMarkup(rows, resize_keyboard=True)


# ─── User helpers ─────────────────────────────────────────────────────────────

async def get_or_register(tg_user, referrer_id: str | None = None) -> dict | None:
    result, status = await api_post("/bot/register", {
        "telegramId": str(tg_user.id),
        "username": tg_user.username,
        "firstName": tg_user.first_name,
        "lastName": tg_user.last_name,
        "referredByTelegramId": referrer_id,
    })
    return result if status in (200, 201) else None


async def fetch_user(telegram_id: int) -> dict | None:
    data = await api_get(f"/bot/user/{telegram_id}")
    return data


def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


async def check_force_join(bot, user_id: int) -> list[dict]:
    channels = await api_get("/bot/channels") or []
    not_joined = []
    for ch in channels:
        # Prefer channelId (numeric), fall back to username (@handle)
        raw_id = (ch.get("channelId") or "").strip()
        raw_user = (ch.get("username") or "").strip()
        # Build candidate list: try channelId first, then username variants
        candidates: list[str] = []
        if raw_id:
            candidates.append(raw_id)
            if raw_id.lstrip("-").isdigit() and not raw_id.startswith("-100"):
                candidates.append(f"-100{raw_id.lstrip('-')}")
        if raw_user:
            candidates.append(raw_user if raw_user.startswith("@") else f"@{raw_user}")
            candidates.append(raw_user.lstrip("@"))
        if not candidates:
            logger.warning("Force channel '%s' has no channelId or username — skipping", ch.get("name", "?"))
            continue

        joined = False
        for cid in candidates:
            try:
                member = await bot.get_chat_member(chat_id=cid, user_id=user_id)
                if member.status not in ("left", "kicked"):
                    joined = True
                break
            except Exception as e:
                err_str = str(e).lower()
                if any(k in err_str for k in ("bad request", "chat not found", "invalid", "not found")):
                    logger.warning("Force-join check: '%s' → %s (trying next)", cid, e)
                    continue
                # Network / auth error — don't block user
                logger.warning("Force-join check: '%s' → network error: %s — assuming joined", cid, e)
                joined = True
                break
        if not joined:
            not_joined.append(ch)
    return not_joined


def _channel_invite_url(ch: dict) -> str:
    """Build a best-effort invite URL from channel data."""
    invite = (ch.get("inviteLink") or "").strip()
    if invite:
        return invite
    username = (ch.get("username") or "").strip().lstrip("@")
    if username:
        return f"https://t.me/{username}"
    return "https://t.me"


async def send_join_required(update: Update, not_joined: list[dict]) -> None:
    buttons = [[InlineKeyboardButton(f"📢 {ch['name']} যোগ দিন", url=_channel_invite_url(ch))] for ch in not_joined]
    buttons.append([InlineKeyboardButton("✅ যোগ দিয়েছি", callback_data="check_join")])
    await update.message.reply_text(
        "⚠️ *চ্যানেলে যোগ দিন!*\n\nবটটি ব্যবহার করতে নিচের চ্যানেলে যোগ দিন:",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(buttons),
    )


async def maintenance_check(update: Update) -> bool:
    s = await get_settings()
    if s.get("maintenanceMode", False):
        await update.message.reply_text(
            "🔧 *রক্ষণাবেক্ষণ চলছে!*\n\nকিছুক্ষণ পর আবার চেষ্টা করুন।",
            parse_mode=ParseMode.MARKDOWN,
        )
        return True
    return False


# ─── Start ────────────────────────────────────────────────────────────────────

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user
    args = context.args or []
    ref_id = None
    if args and args[0].startswith("ref_"):
        ref_id = args[0][4:]

    result = await get_or_register(tg_user, ref_id)
    if not result:
        await update.message.reply_text("❌ সার্ভার সমস্যা। পরে চেষ্টা করুন।")
        return

    user = result.get("user", {})
    is_new = result.get("isNew", False)
    referral_reward = result.get("referralReward", 0)
    settings = await get_settings()
    bot_cfg = await get_bot_settings()
    currency = settings.get("currencySymbol", "YZ")
    admin = is_admin(tg_user.id)

    # Check force join channels
    not_joined = await check_force_join(context.bot, tg_user.id)
    if not_joined:
        await send_join_required(update, not_joined)
        return

    # Notify referrer if new user (send once)
    if is_new and ref_id and referral_reward > 0:
        try:
            referrer_info = await fetch_user(int(ref_id))
            referrer_balance = referrer_info.get("balance", 0) if referrer_info else 0
            username_display = f"@{tg_user.username}" if tg_user.username else tg_user.first_name
            await context.bot.send_message(
                chat_id=int(ref_id),
                text=(
                    f"🎉 *রেফারেল বোনাস!*\n\n"
                    f"{username_display} আপনার লিংক দিয়ে যোগ দিয়েছে!\n\n"
                    f"💰 +{referral_reward} {currency} যোগ হয়েছে।\n"
                    f"💵 ব্যালেন্স: {referrer_balance} {currency}"
                ),
                parse_mode=ParseMode.MARKDOWN,
            )
        except Exception:
            pass

    welcome = bot_cfg.get("welcomeMessage", "IncomeKoroBot-এ স্বাগতম!")
    text = (
        f"👋 *হ্যালো {tg_user.first_name}!*\n\n"
        f"{welcome}\n\n"
        f"{'🆕 *নতুন অ্যাকাউন্ট তৈরি হয়েছে!*' if is_new else '✅ *আপনার অ্যাকাউন্টে স্বাগতম!*'}\n"
        f"💰 ব্যালেন্স: *{user.get('balance', 0)} {currency}*\n\n"
        f"নিচের মেনু থেকে শুরু করুন:"
    )
    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN, reply_markup=await build_main_keyboard(admin))


# ─── Profile ──────────────────────────────────────────────────────────────────

async def show_profile(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user
    user = await fetch_user(tg_user.id)
    if not user:
        await update.message.reply_text("❌ প্রথমে /start করুন।")
        return
    settings = await get_settings()
    cy = settings.get("currencySymbol", "YZ")
    req_tasks = settings.get("requiredTasks", 13)
    req_refs = settings.get("requiredReferrals", 6)
    min_wd = settings.get("minWithdrawAmount", 6666)

    joined = user.get("joinedAt", "")[:10]
    banned = "🚫 ব্যান" if user.get("isBanned") else "✅ সক্রিয়"

    text = (
        f"👤 *আপনার প্রোফাইল*\n"
        f"{'─' * 28}\n"
        f"🆔 ID: `{user.get('id')}`\n"
        f"📱 Telegram ID: `{user.get('telegramId')}`\n"
        f"👤 নাম: {user.get('firstName', '')} {user.get('lastName', '') or ''}\n"
        f"🔖 Username: @{user.get('username') or 'N/A'}\n"
        f"{'─' * 28}\n"
        f"💰 ব্যালেন্স: *{user.get('balance', 0)} {cy}*\n"
        f"✅ সম্পন্ন টাস্ক: {user.get('completedTasks', 0)}/{req_tasks}\n"
        f"👥 রেফারেল: {user.get('referralCount', 0)}/{req_refs}\n"
        f"{'─' * 28}\n"
        f"📅 যোগদানের তারিখ: {joined}\n"
        f"🔰 স্ট্যাটাস: {banned}\n"
    )
    wd_ok = (
        user.get("completedTasks", 0) >= req_tasks
        and user.get("referralCount", 0) >= req_refs
        and user.get("balance", 0) >= min_wd
    )
    text += f"💸 উইথড্র যোগ্য: {'✅ হ্যাঁ' if wd_ok else '❌ না'}"

    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)


# ─── Balance ──────────────────────────────────────────────────────────────────

async def show_balance(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user
    user = await fetch_user(tg_user.id)
    if not user:
        await update.message.reply_text("❌ প্রথমে /start করুন।")
        return
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    await update.message.reply_text(
        f"💰 *আপনার ব্যালেন্স*\n\n"
        f"💵 মোট ব্যালেন্স: *{user['balance']} {cy}*\n"
        f"✅ সম্পন্ন টাস্ক: {user['completedTasks']}\n"
        f"👥 মোট রেফারেল: {user['referralCount']}",
        parse_mode=ParseMode.MARKDOWN,
    )


# ─── Tasks ────────────────────────────────────────────────────────────────────

async def show_tasks(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user

    not_joined = await check_force_join(context.bot, tg_user.id)
    if not_joined:
        await send_join_required(update, not_joined)
        return

    user = await fetch_user(tg_user.id)
    if not user:
        await update.message.reply_text("❌ প্রথমে /start করুন।")
        return
    if user.get("isBanned"):
        await update.message.reply_text("🚫 আপনি ব্যান হয়েছেন।")
        return

    tasks = await api_get("/tasks?status=active")
    if not tasks:
        await update.message.reply_text("📋 এখন কোনো সক্রিয় টাস্ক নেই।")
        return

    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    skip_pen = s.get("skipPenalty", 99)

    # Fetch user's completed, skipped and pending tasks to filter them out
    tg_id_str = str(tg_user.id)
    excluded_ids: set[int] = set()

    user_proofs = await api_get(f"/bot/user-task-status/{tg_id_str}")
    if user_proofs and isinstance(user_proofs, list):
        for p in user_proofs:
            excluded_ids.add(int(p["taskId"]))

    # Filter tasks
    available = [t for t in tasks if t["id"] not in excluded_ids]

    if not available:
        await update.message.reply_text(
            "🎉 *দারুণ!*\n\nআপনি সব টাস্ক সম্পন্ন করেছেন অথবা বর্তমানে কোনো নতুন টাস্ক নেই।",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    await update.message.reply_text(
        f"📋 *সকল টাস্ক* ({len(available)} টি)\n\n"
        f"⚠️ Skip করলে -{skip_pen} {cy} পেনাল্টি কাটবে!",
        parse_mode=ParseMode.MARKDOWN,
    )

    for task in available[:10]:
        buttons = [
            [InlineKeyboardButton("🔗 টাস্ক করুন", url=task["link"])],
            [
                InlineKeyboardButton(f"✅ সম্পন্ন (+{task['reward']} {cy})", callback_data=f"done_{task['id']}"),
                InlineKeyboardButton(f"⏭ Skip (-{skip_pen} {cy})", callback_data=f"skip_{task['id']}"),
            ],
        ]
        await update.message.reply_text(
            f"📌 *{task['name']}*\n💰 পুরস্কার: *{task['reward']} {cy}*",
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=InlineKeyboardMarkup(buttons),
        )


# ─── Add Task Contact ─────────────────────────────────────────────────────────

async def show_add_task(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(
        "✅ অ্যাড টাস্ক\n\n"
        "আপনার টাস্ক Income Koro Bot-এ যুক্ত করতে চান?\n\n"
        "নিচের যোগাযোগে মেসেজ করুন:\n\n"
        f"👉 {ADMIN_CONTACTS['task']}\n\n"
        "📌 আমরা আপনার টাস্ক রিভিউ করে অনুমোদন সাপেক্ষে যুক্ত করব।\n\n"
        "⏰ দ্রুত অনুমোদনের জন্য আপনার টাস্কের সম্পূর্ণ বিস্তারিত পাঠান",
    )


# ─── Referral ─────────────────────────────────────────────────────────────────

async def show_referral(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    reward = s.get("referralReward", 444)
    req_refs = s.get("requiredReferrals", 6)

    bot_info = await context.bot.get_me()
    link = f"https://t.me/{bot_info.username}?start=ref_{tg_user.id}"

    user = await fetch_user(tg_user.id)
    ref_count = user.get("referralCount", 0) if user else 0

    text = (
        f"👥 *রেফারেল সিস্টেম*\n\n"
        f"🔗 আপনার রেফারেল লিংক:\n`{link}`\n\n"
        f"💰 প্রতি রেফারেলে: *{reward} {cy}*\n"
        f"👥 আপনার রেফারেল: {ref_count}/{req_refs}\n\n"
        f"বন্ধুদের এই লিংকটি শেয়ার করুন!"
    )
    share_btn = [[InlineKeyboardButton("📤 শেয়ার করুন", url=f"https://t.me/share/url?url={link}&text=IncomeKoroBot%20দিয়ে%20আয়%20করুন!")]]
    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN, reply_markup=InlineKeyboardMarkup(share_btn))


# ─── Withdraw flow ────────────────────────────────────────────────────────────

async def start_withdraw(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")

    if not s.get("withdrawEnabled", True):
        await update.message.reply_text("⚠️ *উইথড্র এখন বন্ধ আছে।*\nপরে আবার চেষ্টা করুন।", parse_mode=ParseMode.MARKDOWN)
        return

    today = datetime.now().strftime("%A")
    allowed_days = s.get("withdrawDays", [])
    if allowed_days and today not in allowed_days:
        await update.message.reply_text(
            f"⚠️ *আজ উইথড্র করা যাবে না।*\n\n"
            f"📅 উইথড্রের দিন: {', '.join(allowed_days)}",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    user = await fetch_user(tg_user.id)
    if not user:
        await update.message.reply_text("❌ প্রথমে /start করুন।")
        return
    if user.get("isBanned"):
        await update.message.reply_text("🚫 আপনি ব্যান হয়েছেন।")
        return

    req_tasks = s.get("requiredTasks", 13)
    req_refs = s.get("requiredReferrals", 6)
    min_wd = s.get("minWithdrawAmount", 6666)
    completed = user.get("completedTasks", 0)
    referrals = user.get("referralCount", 0)
    balance = user.get("balance", 0)

    tasks_ok = completed >= req_tasks
    refs_ok = referrals >= req_refs
    bal_ok = balance >= min_wd

    if not (tasks_ok and refs_ok and bal_ok):
        text = (
            f"⏳ *উইথড্র যোগ্যতা*\n\n"
            f"{'✅' if tasks_ok else '❌'} টাস্ক: {completed}/{req_tasks}\n"
            f"{'✅' if refs_ok else '❌'} রেফারেল: {referrals}/{req_refs}\n"
            f"{'✅' if bal_ok else '❌'} ব্যালেন্স: {balance}/{min_wd} {cy}\n\n"
            f"সব শর্ত পূরণ করলে উইথড্র করতে পারবেন।"
        )
        await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)
        return

    max_wd = s.get("maxWithdrawAmount", 6666)
    context.user_data["wd_balance"] = balance
    context.user_data["wd_min"] = min_wd
    context.user_data["wd_max"] = max_wd
    context.user_data["wd_cy"] = cy
    context.user_data["_state"] = "withdraw_amount"

    await update.message.reply_text(
        f"💸 *উইথড্র রিকোয়েস্ট*\n\n"
        f"💰 আপনার ব্যালেন্স: *{balance} {cy}*\n"
        f"📏 সর্বনিম্ন: *{min_wd} {cy}*\n"
        f"📏 সর্বোচ্চ: *{max_wd} {cy}*\n\n"
        f"কত {cy} উইথড্র করতে চান? (শুধু সংখ্যা লিখুন)\n"
        f"বাতিল করতে /cancel লিখুন।",
        parse_mode=ParseMode.MARKDOWN,
    )


async def withdraw_amount(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cy = context.user_data.get("wd_cy", "YZ")
    min_wd = context.user_data.get("wd_min", 6666)
    max_wd = context.user_data.get("wd_max", 6666)
    balance = context.user_data.get("wd_balance", 0)
    try:
        amount = float(update.message.text.strip())
    except ValueError:
        await update.message.reply_text("❌ সঠিক সংখ্যা লিখুন।")
        return
    if amount < min_wd:
        await update.message.reply_text(f"❌ সর্বনিম্ন উইথড্র {min_wd} {cy}।")
        return
    if amount > max_wd:
        await update.message.reply_text(f"❌ সর্বোচ্চ উইথড্র {max_wd} {cy}।")
        return
    if amount > balance:
        await update.message.reply_text("❌ আপনার পর্যাপ্ত ব্যালেন্স নেই।")
        return
    context.user_data["wd_amount"] = amount
    context.user_data["_state"] = "withdraw_payment"

    buttons = [
        [InlineKeyboardButton("📱 bKash", callback_data="pm_bKash")],
        [InlineKeyboardButton("📱 Nagad", callback_data="pm_Nagad")],
    ]
    await update.message.reply_text(
        f"💳 *পেমেন্ট পদ্ধতি বেছে নিন:*\n\nউইথড্র পরিমাণ: *{amount} {cy}*",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(buttons),
    )


async def withdraw_detail(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    tg_user = update.effective_user
    detail = update.message.text.strip()
    amount = context.user_data.get("wd_amount", 0)
    method = context.user_data.get("wd_method", "")
    cy = context.user_data.get("wd_cy", "YZ")
    context.user_data["_state"] = None

    # Check for duplicate number — pass telegramId so same user can reuse their own number
    check, _ = await api_post("/bot/withdraw/check-number", {
        "telegramId": str(tg_user.id),
        "paymentMethod": method,
        "paymentDetail": detail,
    })
    if check and check.get("isDuplicate"):
        await update.message.reply_text(
            "❌ *এই নাম্বারটি অন্য একজন ব্যবহারকারীর।*\n\n"
            "📌 অনুগ্রহ করে আপনার নিজের bKash/Nagad নাম্বার ব্যবহার করুন।",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    result, status = await api_post("/bot/withdraw/submit", {
        "telegramId": str(tg_user.id),
        "amount": amount,
        "paymentMethod": method,
        "paymentDetail": detail,
    })

    if status in (200, 201) and result:
        s = await get_settings()
        proof_channel = s.get("paymentProofChannel", PAYMENT_PROOF_CHANNEL)
        notify_channel = s.get("withdrawNotifyChannel", "")

        await update.message.reply_text(
            f"✅ *উইথড্র রিকোয়েস্ট সফল!*\n\n"
            f"🔖 Request ID: `{result['requestId']}`\n"
            f"💰 পরিমাণ: *{amount} {cy}*\n"
            f"💳 পেমেন্ট: {method} → {detail}\n"
            f"📊 স্ট্যাটাস: ⏳ Pending\n\n"
            f"অ্যাডমিন অনুমোদন করলে আপনাকে জানানো হবে।",
            parse_mode=ParseMode.MARKDOWN,
        )

        # Show payment proof channel if configured
        if proof_channel and proof_channel.startswith("http"):
            await update.message.reply_text(
                "📢 *পেমেন্ট প্রুফ চ্যানেল*\n\n"
                f"👉 {proof_channel}\n\n"
                "📌 এখানে পূর্বের সকল পেমেন্ট প্রুফ দেখতে পারবেন।\n\n"
                "✅ আমাদের পেমেন্ট ইতিহাস দেখুন এবং নিশ্চিন্তে কাজ করুন।",
                parse_mode=ParseMode.MARKDOWN,
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("📢 Payment Proof Channel", url=proof_channel)
                ]]),
            )

        # Notify admin channel if configured
        if notify_channel:
            username = tg_user.username
            display = f"@{username}" if username else f"#{tg_user.id}"
            notify_text = (
                f"💸 *নতুন উইথড্র রিকোয়েস্ট!*\n\n"
                f"🔖 Request ID: `{result['requestId']}`\n"
                f"👤 User: {display}\n"
                f"🆔 Telegram ID: `{tg_user.id}`\n"
                f"💰 পরিমাণ: *{amount} {cy}*\n"
                f"💳 পদ্ধতি: {method}\n"
                f"📞 নম্বর: `{detail}`\n"
                f"📊 স্ট্যাটাস: ⏳ Pending"
            )
            try:
                await context.bot.send_message(
                    chat_id=notify_channel,
                    text=notify_text,
                    parse_mode=ParseMode.MARKDOWN,
                )
            except Exception as e:
                logger.warning(f"Could not send withdraw notification to channel {notify_channel}: {e}")
    else:
        err = result.get("error", "অজানা ত্রুটি") if result else "সার্ভার ত্রুটি"
        await update.message.reply_text(f"❌ উইথড্র ব্যর্থ: {err}")


# ─── Withdraw status ──────────────────────────────────────────────────────────

async def start_withdraw_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    tg_user = update.effective_user
    rows = await api_get(f"/bot/withdrawals/{tg_user.id}")
    if not rows:
        await update.message.reply_text("📭 আপনার কোনো উইথড্র রিকোয়েস্ট নেই।")
        return ConversationHandler.END

    s = await get_settings()
    cy = s.get("currencySymbol", "৳")
    status_emoji = {"pending": "⏳", "approved": "✅", "rejected": "❌", "paid": "💸"}
    text = "🔍 *আপনার উইথড্র ইতিহাস:*\n\n"
    for w in rows[:5]:
        em = status_emoji.get(w["status"], "❓")
        text += f"{em} `{w['requestId']}` — {w['amount']} {cy} — {w['requestDate'][:10]}\n"
        if w.get("rejectReason"):
            text += f"   ↳ কারণ: {w['rejectReason']}\n"

    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)
    return ConversationHandler.END


# ─── Promo code ───────────────────────────────────────────────────────────────

async def start_promo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    context.user_data["_state"] = "promo_code"
    await update.message.reply_text(
        "🎁 *প্রোমো কোড রিডিম করুন*\n\nআপনার প্রোমো কোড লিখুন:\nবাতিল করতে /cancel লিখুন।",
        parse_mode=ParseMode.MARKDOWN,
    )


async def redeem_promo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    tg_user = update.effective_user
    code = update.message.text.strip().upper()
    context.user_data["_state"] = None
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")

    result, status = await api_post("/bot/promo/redeem", {"telegramId": str(tg_user.id), "code": code})
    if status == 200 and result and result.get("success"):
        await update.message.reply_text(
            f"🎉 *প্রোমো কোড সফল!*\n\n💰 +{result['reward']} {cy} যোগ হয়েছে!\n💵 নতুন ব্যালেন্স: {result['newBalance']} {cy}",
            parse_mode=ParseMode.MARKDOWN,
        )
    elif status == 409:
        await update.message.reply_text("⚠️ এই কোড আগেই ব্যবহার করেছেন।")
    elif status == 404:
        await update.message.reply_text("❌ অবৈধ প্রোমো কোড।")
    elif status == 400:
        err = (result or {}).get("error", "")
        if "expired" in err.lower():
            await update.message.reply_text("❌ প্রোমো কোডের মেয়াদ শেষ।")
        else:
            await update.message.reply_text("❌ প্রোমো কোড সীমা শেষ।")
    else:
        await update.message.reply_text("❌ প্রোমো কোড ব্যর্থ।")


# ─── Daily bonus ──────────────────────────────────────────────────────────────

async def daily_bonus(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")

    result, status = await api_post("/bot/daily-bonus", {"telegramId": str(tg_user.id)})
    if status == 200 and result and result.get("success"):
        await update.message.reply_text(
            f"🎯 *ডেইলি বোনাস!*\n\n💰 +{result['bonus']} {cy} যোগ হয়েছে!\n💵 নতুন ব্যালেন্স: {result['newBalance']} {cy}",
            parse_mode=ParseMode.MARKDOWN,
        )
    elif status == 429 and result:
        hours = result.get("hoursLeft", 24)
        await update.message.reply_text(
            f"⏰ *ডেইলি বোনাস নেওয়া হয়েছে।*\n\n{hours} ঘণ্টা পরে আবার নিন।",
            parse_mode=ParseMode.MARKDOWN,
        )
    else:
        await update.message.reply_text("❌ ডেইলি বোনাস নেওয়া যায়নি।")


# ─── Transactions ─────────────────────────────────────────────────────────────

async def show_transactions(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    tg_user = update.effective_user
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    data = await api_get(f"/bot/transactions/{tg_user.id}")
    if not data:
        await update.message.reply_text("📭 কোনো লেনদেন নেই।")
        return
    text = "💳 *আপনার লেনদেন ইতিহাস:*\n\n"
    for t in data[:15]:
        sign = t.get("sign", "+")
        text += f"{sign}{t['amount']} {cy} — {t.get('description', '')} — {t['date'][:10]}\n"
    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)


# ─── Support ──────────────────────────────────────────────────────────────────

async def start_support(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if await maintenance_check(update): return
    context.user_data["_state"] = "support_msg"
    await update.message.reply_text(
        f"💬 *সাপোর্ট*\n\n"
        f"আপনার সমস্যা লিখুন এবং পাঠান।\n"
        f"অথবা সরাসরি সাপোর্ট অ্যাডমিনকে মেসেজ করুন: {ADMIN_CONTACTS['support']}\n\n"
        f"বাতিল করতে /cancel লিখুন।",
        parse_mode=ParseMode.MARKDOWN,
    )


async def forward_support(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    tg_user = update.effective_user
    msg = update.message.text
    context.user_data["_state"] = None

    for admin_id in ADMIN_IDS:
        try:
            await context.bot.send_message(
                chat_id=admin_id,
                text=f"📨 *সাপোর্ট মেসেজ*\n\n"
                     f"👤 {tg_user.first_name} (@{tg_user.username or 'N/A'})\n"
                     f"🆔 {tg_user.id}\n\n"
                     f"💬 {msg}",
                parse_mode=ParseMode.MARKDOWN,
            )
        except Exception:
            pass
    await update.message.reply_text("✅ আপনার বার্তা অ্যাডমিনের কাছে পাঠানো হয়েছে।")


# ─── Info ─────────────────────────────────────────────────────────────────────

async def show_info(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    ref_reward = s.get("referralReward", 444)
    daily = s.get("dailyBonus", 50)
    skip_pen = s.get("skipPenalty", 99)
    leave_pen = s.get("leavePenaltyAmount", 666)
    req_tasks = s.get("requiredTasks", 13)
    req_refs = s.get("requiredReferrals", 6)
    min_wd = s.get("minWithdrawAmount", 6666)

    await update.message.reply_text(
        f"ℹ️ IncomeKoroBot সম্পর্কে\n\n"
        f"💰 মুদ্রা: {cy}\n\n"
        f"🎁 রেফারেল বোনাস: {ref_reward} {cy}\n"
        f"🎯 ডেইলি বোনাস: {daily} {cy}\n"
        f"⚠️ টাস্ক স্কিপ পেনাল্টি: {skip_pen} {cy}\n"
        f"🏦 চ্যানেল লিভ পেনাল্টি: {leave_pen} {cy}\n\n"
        f"💸 উইথড্র করতে প্রয়োজন:\n\n"
        f"• কমপক্ষে {req_tasks}টি টাস্ক সম্পন্ন করতে হবে\n"
        f"• কমপক্ষে {req_refs} জন রেফার করতে হবে\n"
        f"• সর্বনিম্ন {min_wd} {cy} ব্যালেন্স থাকতে হবে\n\n"
        f"👑 Bonus Admin: {ADMIN_CONTACTS['bonus']}\n"
        f"📢 Ad Task Admin: {ADMIN_CONTACTS['task']}\n"
        f"💬 Support Admin: {ADMIN_CONTACTS['support']}\n\n"
        f"📌 সকল শর্ত পূরণ হলে আপনি উইথড্র রিকোয়েস্ট করতে পারবেন।",
    )


# ─── Proof screenshot handler ─────────────────────────────────────────────────

async def receive_proof_screenshot(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    tg_user = update.effective_user
    task_id = context.user_data.get("proof_task_id")
    state = context.user_data.get("_state")

    if state != "proof_screenshot" or not task_id:
        return

    msg = update.message
    photo = msg.photo
    document = msg.document

    # Accept JPG/PNG images
    file_id = None
    if photo:
        file_id = photo[-1].file_id
    elif document and document.mime_type in ("image/jpeg", "image/png", "image/jpg"):
        file_id = document.file_id

    if not file_id:
        await msg.reply_text(
            "❌ *অনুগ্রহ করে একটি ছবি পাঠান।*\n\nAccepted: JPG, JPEG, PNG",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    context.user_data["_state"] = None

    result, status = await api_post("/bot/proof/submit", {
        "telegramId": str(tg_user.id),
        "taskId": task_id,
        "proofType": "screenshot",
        "proofContent": file_id,
    })

    if status in (200, 201) and result and result.get("success"):
        await msg.reply_text(
            f"✅ *প্রুফ জমা হয়েছে!*\n\n"
            f"📌 অ্যাডমিন যাচাই করার পর আপনার পুরস্কার যোগ হবে।\n"
            f"🔖 Proof ID: `{result.get('proofId', 'N/A')}`",
            parse_mode=ParseMode.MARKDOWN,
        )
    elif status == 409:
        err = (result or {}).get("error", "")
        if "already completed" in err.lower():
            await msg.reply_text("⚠️ এই টাস্ক আগেই সম্পন্ন করেছেন!")
        else:
            await msg.reply_text("⚠️ এই টাস্কের প্রুফ আগেই জমা দিয়েছেন। অ্যাডমিন যাচাই করছেন।")
    else:
        await msg.reply_text("❌ প্রুফ জমা দিতে সমস্যা হয়েছে। পরে চেষ্টা করুন।")


# ─── Callback queries ──────────────────────────────────────────────────────────

async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    tg_user = query.from_user
    data = query.data
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")

    if data == "check_join":
        not_joined = await check_force_join(context.bot, tg_user.id)
        if not_joined:
            await query.answer("❌ এখনো সব চ্যানেলে যোগ দেননি!", show_alert=True)
        else:
            await query.edit_message_text("✅ *সব চ্যানেলে যোগ দিয়েছেন!*\n/start করুন।", parse_mode=ParseMode.MARKDOWN)

    elif data.startswith("done_"):
        task_id = int(data[5:])

        # Check if already completed or proof pending
        tg_id_str = str(tg_user.id)
        task_status = await api_get(f"/bot/proof/status/{tg_id_str}/{task_id}")
        if task_status and isinstance(task_status, list) and len(task_status) > 0:
            latest = task_status[0]
            if latest["status"] == "approved":
                await query.answer("⚠️ এই টাস্ক আগেই সম্পন্ন করেছেন!", show_alert=True)
                return
            elif latest["status"] == "pending":
                await query.answer("⏳ এই টাস্কের প্রুফ যাচাই হচ্ছে।", show_alert=True)
                return

        # Check if already in completions table
        user = await fetch_user(tg_user.id)
        if not user:
            await query.answer("❌ প্রথমে /start করুন।", show_alert=True)
            return

        # Ask for screenshot proof
        context.user_data["proof_task_id"] = task_id
        context.user_data["_state"] = "proof_screenshot"

        await query.edit_message_text(
            "📤 *অনুগ্রহ করে আপনার টাস্ক সম্পন্ন করার Screenshot Proof পাঠান।*\n\n"
            "📌 Screenshot ছাড়া Reward দেওয়া হবে না।\n\n"
            "✅ Accepted: JPG, JPEG, PNG",
            parse_mode=ParseMode.MARKDOWN,
        )

    elif data.startswith("skip_"):
        task_id = int(data[5:])
        result, status = await api_post("/bot/task/skip", {
            "telegramId": str(tg_user.id),
            "taskId": task_id,
        })
        penalty = result.get("penalty", 0) if result else 0
        new_bal = result.get("newBalance", 0) if result else 0
        await query.edit_message_text(
            f"⏭ *টাস্ক Skip করা হয়েছে*\n\n"
            f"⚠️ -{penalty} {cy} পেনাল্টি কাটা হয়েছে।\n"
            f"💵 নতুন ব্যালেন্স: {new_bal} {cy}",
            parse_mode=ParseMode.MARKDOWN,
        )

    elif data.startswith("pm_"):
        if context.user_data.get("_state") != "withdraw_payment":
            await query.answer("⚠️ উইথড্র শুরু করুন।", show_alert=True)
            return
        method = data[3:]
        if method not in ("bKash", "Nagad"):
            await query.answer("❌ অবৈধ পেমেন্ট পদ্ধতি।", show_alert=True)
            return
        context.user_data["wd_method"] = method
        context.user_data["_state"] = "withdraw_detail"

        # Check if user has a saved number for this payment method
        user = await fetch_user(tg_user.id)
        saved_key = "savedBkashNumber" if method == "bKash" else "savedNagadNumber"
        saved_number = (user or {}).get(saved_key) or ""

        if saved_number:
            context.user_data["wd_saved_number"] = saved_number
            buttons = [
                [InlineKeyboardButton(f"✅ সেভ করা নম্বর ব্যবহার করুন\n{saved_number}", callback_data="use_saved_num")],
                [InlineKeyboardButton("🔄 নতুন নম্বর দিন", callback_data=f"new_num_{method}")],
            ]
            await query.edit_message_text(
                f"📱 *{method} নম্বর*\n\n"
                f"আপনার সেভ করা নম্বর: `{saved_number}`\n\n"
                f"এই নম্বর ব্যবহার করবেন নাকি নতুন নম্বর দেবেন?",
                parse_mode=ParseMode.MARKDOWN,
                reply_markup=InlineKeyboardMarkup(buttons),
            )
        else:
            await query.edit_message_text(
                f"📝 *আপনার {method} নম্বর লিখুন:*\n\n"
                f"📌 ১১ সংখ্যার মোবাইল নম্বর দিন।\n"
                f"বাতিল করতে /cancel লিখুন।",
                parse_mode=ParseMode.MARKDOWN,
            )

    elif data == "use_saved_num":
        saved_number = context.user_data.get("wd_saved_number", "")
        method = context.user_data.get("wd_method", "")
        amount = context.user_data.get("wd_amount", 0)
        cy = context.user_data.get("wd_cy", "YZ")
        if not saved_number or not method:
            await query.answer("⚠️ তথ্য পাওয়া যায়নি। আবার চেষ্টা করুন।", show_alert=True)
            return
        context.user_data["_state"] = None
        await query.edit_message_text(
            f"⏳ *প্রক্রিয়াকরণ হচ্ছে...*",
            parse_mode=ParseMode.MARKDOWN,
        )
        result, status = await api_post("/bot/withdraw/submit", {
            "telegramId": str(tg_user.id),
            "amount": amount,
            "paymentMethod": method,
            "paymentDetail": saved_number,
        })
        if status in (200, 201) and result:
            s = await get_settings()
            proof_channel = s.get("paymentProofChannel", PAYMENT_PROOF_CHANNEL)
            notify_channel = s.get("withdrawNotifyChannel", "")
            await query.edit_message_text(
                f"✅ *উইথড্র রিকোয়েস্ট সফল!*\n\n"
                f"🔖 Request ID: `{result['requestId']}`\n"
                f"💰 পরিমাণ: *{amount} {cy}*\n"
                f"💳 পেমেন্ট: {method} → {saved_number}\n"
                f"📊 স্ট্যাটাস: ⏳ Pending\n\n"
                f"অ্যাডমিন অনুমোদন করলে আপনাকে জানানো হবে।",
                parse_mode=ParseMode.MARKDOWN,
            )
            if proof_channel and proof_channel.startswith("http"):
                await context.bot.send_message(
                    chat_id=tg_user.id,
                    text=(
                        "📢 *পেমেন্ট প্রুফ চ্যানেল*\n\n"
                        f"👉 {proof_channel}\n\n"
                        "📌 এখানে পূর্বের সকল পেমেন্ট প্রুফ দেখতে পারবেন।"
                    ),
                    parse_mode=ParseMode.MARKDOWN,
                    reply_markup=InlineKeyboardMarkup([[
                        InlineKeyboardButton("📢 Payment Proof Channel", url=proof_channel)
                    ]]),
                )
            if notify_channel:
                display = f"@{tg_user.username}" if tg_user.username else f"#{tg_user.id}"
                notify_text = (
                    f"💸 *নতুন উইথড্র রিকোয়েস্ট!*\n\n"
                    f"🔖 Request ID: `{result['requestId']}`\n"
                    f"👤 User: {display}\n"
                    f"🆔 Telegram ID: `{tg_user.id}`\n"
                    f"💰 পরিমাণ: *{amount} {cy}*\n"
                    f"💳 পদ্ধতি: {method}\n"
                    f"📞 নম্বর: `{saved_number}`\n"
                    f"📊 স্ট্যাটাস: ⏳ Pending"
                )
                try:
                    await context.bot.send_message(chat_id=notify_channel, text=notify_text, parse_mode=ParseMode.MARKDOWN)
                except Exception as e:
                    logger.warning(f"Could not send withdraw notification: {e}")
        else:
            err = result.get("error", "অজানা ত্রুটি") if result else "সার্ভার ত্রুটি"
            await query.edit_message_text(f"❌ উইথড্র ব্যর্থ: {err}")

    elif data.startswith("new_num_"):
        method = data[8:]
        context.user_data["wd_method"] = method
        context.user_data["_state"] = "withdraw_detail"
        await query.edit_message_text(
            f"📝 *আপনার {method} নম্বর লিখুন:*\n\n"
            f"📌 ১১ সংখ্যার মোবাইল নম্বর দিন।\n"
            f"বাতিল করতে /cancel লিখুন।",
            parse_mode=ParseMode.MARKDOWN,
        )

    elif data.startswith("wd_approve_"):
        if not is_admin(tg_user.id): return
        req_id = data[11:]
        result, status = await api_post(f"/withdrawals/{req_id}/approve", {})
        if status == 200 and result:
            await query.edit_message_text(
                f"✅ *{req_id} অনুমোদিত হয়েছে।*",
                parse_mode=ParseMode.MARKDOWN,
            )
            # Notify user
            try:
                tg_id = result.get("telegramId")
                if not tg_id:
                    user_data = await api_get(f"/users/{result['userId']}")
                    if user_data:
                        tg_id = user_data.get("telegramId")
                if tg_id:
                    await context.bot.send_message(
                        chat_id=int(tg_id),
                        text=(
                            f"✅ *আপনার উইথড্র রিকোয়েস্ট অ্যাডমিন অনুমোদন করেছেন।*\n\n"
                            f"💸 কিছুক্ষণের মধ্যে আপনার নির্বাচিত ওয়ালেটে টাকা পেয়ে যাবেন।\n\n"
                            f"📌 Request ID: `{req_id}`\n\n"
                            f"—— INCOME KORO WITHDRAW TEAM"
                        ),
                        parse_mode=ParseMode.MARKDOWN,
                    )
            except Exception as e:
                logger.error(f"Failed to notify user for approval {req_id}: {e}")
        else:
            await query.answer("❌ অনুমোদন ব্যর্থ হয়েছে।", show_alert=True)

    elif data.startswith("wd_reject_"):
        if not is_admin(tg_user.id): return
        req_id = data[10:]
        result, status = await api_post(f"/withdrawals/{req_id}/reject", {"reason": "অ্যাডমিন কর্তৃক বাতিল"})
        if status == 200 and result:
            await query.edit_message_text(
                f"❌ *{req_id} বাতিল করা হয়েছে।*",
                parse_mode=ParseMode.MARKDOWN,
            )
            # Notify user with refund info
            try:
                tg_id = result.get("telegramId")
                if not tg_id:
                    user_data = await api_get(f"/users/{result['userId']}")
                    if user_data:
                        tg_id = user_data.get("telegramId")
                amount = result.get("amount", 0)
                if tg_id:
                    await context.bot.send_message(
                        chat_id=int(tg_id),
                        text=(
                            f"❌ *আপনার উইথড্র রিকোয়েস্ট অনুমোদিত হয়নি।*\n\n"
                            f"💰 {amount} YZ আপনার ব্যালেন্সে ফেরত যোগ করা হয়েছে।\n\n"
                            f"📞 বিস্তারিত জানার জন্য সাপোর্ট অ্যাডমিনের সাথে যোগাযোগ করুন।\n"
                            f"💬 Support: {ADMIN_CONTACTS['support']}\n\n"
                            f"📌 Request ID: `{req_id}`\n\n"
                            f"—— INCOME KORO WITHDRAW TEAM"
                        ),
                        parse_mode=ParseMode.MARKDOWN,
                    )
            except Exception as e:
                logger.error(f"Failed to notify user for rejection {req_id}: {e}")
        else:
            await query.answer("❌ বাতিল ব্যর্থ হয়েছে।", show_alert=True)

    elif data == "bc_all":
        context.user_data["bc_target"] = "all"
        context.user_data["bc_uid"] = None
        await query.edit_message_text(
            "📝 *ব্রডকাস্ট বার্তা পাঠান:*\n\n"
            "টেক্সট অথবা ছবি (ক্যাপশন সহ বা ছাড়া) পাঠান।\n"
            "বাতিল করতে /cancel লিখুন।",
            parse_mode=ParseMode.MARKDOWN,
        )
        context.user_data["_bc_state"] = "await_content"

    elif data == "bc_single":
        await query.edit_message_text(
            "👤 *নির্দিষ্ট ব্যবহারকারী:*\n\n"
            "User ID অথবা @username লিখুন:\n"
            "বাতিল করতে /cancel লিখুন।",
            parse_mode=ParseMode.MARKDOWN,
        )
        context.user_data["_bc_state"] = "await_uid"


# ─── Admin Panel ──────────────────────────────────────────────────────────────

async def admin_panel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id):
        await update.message.reply_text("🚫 অ্যাক্সেস নেই।")
        return
    await update.message.reply_text(
        "🔧 *অ্যাডমিন প্যানেল*\n\nনিচের মেনু থেকে অপশন বেছে নিন:",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=admin_keyboard(),
    )


async def admin_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id): return
    data = await api_get("/bot/stats") or {}
    await update.message.reply_text(
        f"📊 *বট পরিসংখ্যান*\n\n"
        f"👥 মোট ব্যবহারকারী: {data.get('totalUsers', 0)}\n"
        f"💸 মোট উইথড্র: {data.get('totalWithdrawals', 0)}\n"
        f"⏳ পেন্ডিং উইথড্র: {data.get('pendingWithdrawals', 0)}\n"
        f"✅ সম্পন্ন টাস্ক: {data.get('totalTasksCompleted', 0)}",
        parse_mode=ParseMode.MARKDOWN,
    )


async def admin_pending_withdrawals(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id): return
    data = await api_get("/withdrawals?status=pending&limit=10")
    if not data or not data.get("withdrawals"):
        await update.message.reply_text("✅ কোনো পেন্ডিং উইথড্র নেই।")
        return
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    for w in data["withdrawals"][:5]:
        buttons = [[
            InlineKeyboardButton("✅ অনুমোদন", callback_data=f"wd_approve_{w['requestId']}"),
            InlineKeyboardButton("❌ বাতিল", callback_data=f"wd_reject_{w['requestId']}"),
        ]]
        await update.message.reply_text(
            f"⏳ *{w['requestId']}*\n"
            f"👤 {w.get('username', 'N/A')}\n"
            f"💰 {w['amount']} {cy}\n"
            f"📅 {str(w['requestDate'])[:10]}",
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=InlineKeyboardMarkup(buttons),
        )


# Admin: Balance control
async def start_admin_balance(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id): return ConversationHandler.END
    await update.message.reply_text("👤 ব্যবহারকারীর Telegram ID লিখুন:")
    return ADMIN_BALANCE_ID


async def admin_balance_id(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    context.user_data["admin_bal_id"] = update.message.text.strip()
    await update.message.reply_text("💰 পরিমাণ লিখুন (বাদ দিতে - চিহ্ন দিন):")
    return ADMIN_BALANCE_AMOUNT


async def admin_balance_amount(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    try:
        amount = float(update.message.text.strip())
    except ValueError:
        await update.message.reply_text("❌ সংখ্যা লিখুন।")
        return ADMIN_BALANCE_AMOUNT

    tg_id = context.user_data.get("admin_bal_id")
    user = await fetch_user(int(tg_id))
    if not user:
        await update.message.reply_text("❌ ব্যবহারকারী পাওয়া যায়নি।")
        return ConversationHandler.END

    result, _ = await api_post(f"/users/{user['id']}/balance", {"amount": amount, "reason": "Admin adjustment"})
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    if result:
        await update.message.reply_text(f"✅ ব্যালেন্স আপডেট হয়েছে।")
        try:
            sign = "+" if amount >= 0 else ""
            await context.bot.send_message(
                chat_id=int(tg_id),
                text=f"💰 *অ্যাডমিন ব্যালেন্স আপডেট*\n\n{sign}{amount} {cy} যোগ/বিয়োগ হয়েছে।",
                parse_mode=ParseMode.MARKDOWN,
            )
        except Exception:
            pass
    return ConversationHandler.END


# Admin: Add task
async def start_admin_add_task(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id): return ConversationHandler.END
    await update.message.reply_text("📌 টাস্কের নাম লিখুন:")
    return ADMIN_TASK_NAME


async def admin_task_name(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    context.user_data["task_name"] = update.message.text.strip()
    await update.message.reply_text("🔗 টাস্কের লিংক দিন:")
    return ADMIN_TASK_LINK


async def admin_task_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    context.user_data["task_link"] = update.message.text.strip()
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    await update.message.reply_text(f"💰 পুরস্কার ({cy} তে) লিখুন:")
    return ADMIN_TASK_REWARD


async def admin_task_reward(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    try:
        reward = float(update.message.text.strip())
    except ValueError:
        await update.message.reply_text("❌ সংখ্যা লিখুন।")
        return ADMIN_TASK_REWARD

    result, status = await api_post("/tasks", {
        "name": context.user_data.get("task_name"),
        "link": context.user_data.get("task_link"),
        "reward": reward,
        "status": "active",
    })
    if status in (200, 201):
        await update.message.reply_text(f"✅ টাস্ক যোগ হয়েছে: *{context.user_data.get('task_name')}*", parse_mode=ParseMode.MARKDOWN)
    else:
        await update.message.reply_text("❌ টাস্ক যোগ করতে সমস্যা হয়েছে।")
    return ConversationHandler.END


# Admin: List tasks
async def admin_list_tasks(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id): return
    tasks = await api_get("/tasks") or []
    s = await get_settings()
    cy = s.get("currencySymbol", "YZ")
    if not tasks:
        await update.message.reply_text("📋 কোনো টাস্ক নেই।")
        return
    text = f"📋 *সব টাস্ক ({len(tasks)} টি)*\n\n"
    for t in tasks[:20]:
        em = "✅" if t["status"] == "active" else "❌"
        text += f"{em} {t['name']} — {t['reward']} {cy}\n"
    await update.message.reply_text(text, parse_mode=ParseMode.MARKDOWN)


# ─── Admin: Broadcast ─────────────────────────────────────────────────────────

async def start_admin_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id): return ConversationHandler.END
    context.user_data["_bc_state"] = None
    context.user_data["bc_target"] = None

    buttons = [
        [InlineKeyboardButton("📤 সব ব্যবহারকারী", callback_data="bc_all")],
        [InlineKeyboardButton("👤 নির্দিষ্ট ব্যবহারকারী", callback_data="bc_single")],
    ]
    await update.message.reply_text(
        "📢 *ব্রডকাস্ট*\n\nকাকে পাঠাতে চান?",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(buttons),
    )
    return ADMIN_BROADCAST_TARGET


async def admin_broadcast_uid(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id): return ConversationHandler.END
    bc_state = context.user_data.get("_bc_state")

    if bc_state == "await_uid":
        raw = update.message.text.strip()
        # Try to find user by ID or username
        user = None
        if raw.startswith("@"):
            # username search
            all_users_data = await api_get(f"/users?search={raw[1:]}&limit=5")
            if all_users_data and all_users_data.get("users"):
                user = all_users_data["users"][0]
        else:
            # Try as telegram ID
            try:
                user = await fetch_user(int(raw))
            except ValueError:
                pass
            if not user:
                # Try as internal ID search
                all_users_data = await api_get(f"/users?search={raw}&limit=5")
                if all_users_data and all_users_data.get("users"):
                    user = all_users_data["users"][0]

        if not user:
            await update.message.reply_text(
                "❌ ব্যবহারকারী পাওয়া যায়নি।\n\nUser ID বা @username লিখুন:"
            )
            return ADMIN_BROADCAST_UID

        context.user_data["bc_target"] = "single"
        context.user_data["bc_uid"] = str(user.get("telegramId", ""))
        context.user_data["bc_user_name"] = user.get("firstName", str(user.get("telegramId", "")))
        context.user_data["_bc_state"] = "await_content"

        await update.message.reply_text(
            f"✅ ব্যবহারকারী পেয়েছি: *{user.get('firstName', '')} (@{user.get('username') or 'N/A'})*\n\n"
            f"📝 এখন বার্তা পাঠান (টেক্সট বা ছবি):\n"
            f"বাতিল করতে /cancel লিখুন।",
            parse_mode=ParseMode.MARKDOWN,
        )
        return ADMIN_BROADCAST_UID

    elif bc_state == "await_content":
        return await do_admin_broadcast(update, context)

    return ConversationHandler.END


async def do_admin_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    if not is_admin(update.effective_user.id): return ConversationHandler.END

    bc_state = context.user_data.get("_bc_state")
    if bc_state != "await_content":
        return ConversationHandler.END

    context.user_data["_bc_state"] = None
    bc_target = context.user_data.get("bc_target", "all")
    bc_uid = context.user_data.get("bc_uid")

    msg = update.message
    has_photo = bool(msg.photo)
    has_text = bool(msg.text and msg.text.strip())
    caption = msg.caption or (msg.text if has_text and not has_photo else None)
    photo_file_id = msg.photo[-1].file_id if has_photo else None

    if not has_photo and not has_text:
        await msg.reply_text("❌ বার্তা খালি। পাঠানো হয়নি।")
        return ConversationHandler.END

    # Get target users
    if bc_target == "single" and bc_uid:
        target_ids = [bc_uid]
        target_label = f"1 ব্যবহারকারী ({context.user_data.get('bc_user_name', bc_uid)})"
    else:
        all_users_data = await api_get("/users?limit=10000")
        if not all_users_data or not all_users_data.get("users"):
            await msg.reply_text("❌ ব্যবহারকারী তালিকা পাওয়া যায়নি।")
            return ConversationHandler.END
        users = [u for u in all_users_data["users"] if not u.get("isBanned")]
        target_ids = [str(u["telegramId"]) for u in users if u.get("telegramId")]
        target_label = f"সব ব্যবহারকারী ({len(target_ids)} জন)"

    await msg.reply_text(f"📤 *ব্রডকাস্ট শুরু হচ্ছে...*\n🎯 লক্ষ্য: {target_label}", parse_mode=ParseMode.MARKDOWN)

    success = 0
    failed = 0

    for tg_id in target_ids:
        try:
            if has_photo and photo_file_id:
                await context.bot.send_photo(
                    chat_id=int(tg_id),
                    photo=photo_file_id,
                    caption=caption,
                    parse_mode=ParseMode.MARKDOWN if caption else None,
                )
            else:
                await context.bot.send_message(
                    chat_id=int(tg_id),
                    text=caption,
                    parse_mode=ParseMode.MARKDOWN,
                )
            success += 1
            await asyncio.sleep(0.05)  # Rate limit protection
        except Exception:
            failed += 1

    total = success + failed
    await msg.reply_text(
        f"📢 *ব্রডকাস্ট সম্পন্ন!*\n\n"
        f"👥 মোট ব্যবহারকারী: {total}\n"
        f"✅ সফল: {success}\n"
        f"❌ ব্যর্থ: {failed}",
        parse_mode=ParseMode.MARKDOWN,
    )
    return ConversationHandler.END


async def back_to_main(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data["_state"] = None
    admin = is_admin(update.effective_user.id)
    await update.message.reply_text(
        "🏠 মূল মেনুতে ফিরে এসেছেন।",
        reply_markup=await build_main_keyboard(admin),
    )


async def open_web_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update.effective_user.id): return
    await update.message.reply_text(
        "🌐 *ওয়েব অ্যাডমিন প্যানেল*",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("🌐 অ্যাডমিন প্যানেল খুলুন", url=WEB_ADMIN_URL)
        ]]),
    )


# ─── Leave penalty job ────────────────────────────────────────────────────────

async def leave_penalty_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    s = await api_get("/settings")
    if not s or not s.get("leavePenaltyEnabled", True):
        return
    channels = await api_get("/bot/channels") or []
    if not channels:
        return

    penalty = s.get("leavePenaltyAmount", 666)
    cy = s.get("currencySymbol", "YZ")

    users_data = await api_get("/users?limit=500")
    if not users_data:
        return
    users = users_data.get("users", [])

    for user in users:
        if user.get("isBanned"):
            continue
        tg_id_str = user.get("telegramId")
        if not tg_id_str:
            continue
        tg_id = int(tg_id_str)
        for ch in channels:
            # Build candidate chat_ids (same logic as check_force_join)
            raw_id = (ch.get("channelId") or "").strip()
            raw_user = (ch.get("username") or "").strip()
            chat_id = raw_id or (raw_user if raw_user.startswith("@") else f"@{raw_user}" if raw_user else "")
            if not chat_id:
                continue
            try:
                member = await context.bot.get_chat_member(chat_id=chat_id, user_id=tg_id)
                if member.status in ("left", "kicked"):
                    result, _ = await api_post("/bot/leave-penalty", {
                        "telegramId": tg_id_str,
                        "channelName": ch["name"],
                    })
                    if result and result.get("applied"):
                        try:
                            await context.bot.send_message(
                                chat_id=tg_id,
                                text=(
                                    f"⚠️ পেনাল্টি সতর্কবার্তা!\n\n"
                                    f"আপনি {ch['name']} চ্যানেল ছেড়ে দিয়েছেন!\n"
                                    f"💸 -{penalty} {cy} আপনার ব্যালেন্স থেকে কাটা হয়েছে।\n\n"
                                    f"পেনাল্টি এড়াতে চ্যানেলে থাকুন!"
                                ),
                            )
                        except Exception:
                            pass
            except Exception as e:
                err_str = str(e).lower()
                if any(k in err_str for k in ("bad request", "chat not found", "invalid", "not found")):
                    logger.warning("Leave-penalty check: user=%s ch=%s → %s", tg_id, chat_id, e)
                else:
                    logger.warning("Leave-penalty check network error: user=%s ch=%s → %s", tg_id, chat_id, e)


# ─── Cancel helper ────────────────────────────────────────────────────────────

async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    context.user_data["_state"] = None
    context.user_data["_bc_state"] = None
    admin = is_admin(update.effective_user.id)
    await update.message.reply_text("❌ বাতিল করা হয়েছে।", reply_markup=await build_main_keyboard(admin))
    return ConversationHandler.END


# ─── Unknown text & photo router ─────────────────────────────────────────────

async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = update.message.text
    tg_user = update.effective_user
    admin = is_admin(tg_user.id)

    # ── 1. Active conversation state machine ──
    state = context.user_data.get("_state")
    bc_state = context.user_data.get("_bc_state")

    if state == "withdraw_amount":
        await withdraw_amount(update, context)
        return
    elif state == "withdraw_detail":
        await withdraw_detail(update, context)
        return
    elif state == "promo_code":
        await redeem_promo(update, context)
        return
    elif state == "support_msg":
        await forward_support(update, context)
        return
    elif state == "proof_screenshot":
        await update.message.reply_text(
            "📸 অনুগ্রহ করে একটি ছবি (JPG/PNG) পাঠান।\nবাতিল করতে /cancel লিখুন।"
        )
        return

    # Broadcast content await (text message)
    if bc_state == "await_content":
        await do_admin_broadcast(update, context)
        return
    elif bc_state == "await_uid":
        await admin_broadcast_uid(update, context)
        return

    # ── 2. Cancel shortcut ──
    if text.strip() in ("❌ বাতিল", "বাতিল"):
        await cancel(update, context)
        return

    # ── 3. Admin fixed sub-menu buttons ──
    if admin:
        admin_fixed = {
            "📊 পরিসংখ্যান": admin_stats,
            "💸 উইথড্র অনুমোদন": admin_pending_withdrawals,
            "⏳ পেন্ডিং প্রুফ": admin_pending_withdrawals,
            "📋 সব টাস্ক": admin_list_tasks,
            "🌐 ওয়েব অ্যাডমিন": open_web_admin,
        }
        if text in admin_fixed:
            await admin_fixed[text](update, context)
            return

    if text == "🔙 ফিরে যান":
        await back_to_main(update, context)
        return

    # ── 4. Dynamic keyboard: resolve action from API config ──
    buttons = await get_keyboard_config()
    action: str | None = None
    for btn in buttons:
        full = f"{btn['emoji']} {btn['label']}"
        if text == full:
            if btn.get("adminOnly", False) and not admin:
                return
            action = btn.get("action")
            break

    # Hardcode "✅ অ্যাড টাস্ক" to always show contact info (strip spaces for robustness)
    if text.strip() == "✅ অ্যাড টাস্ক":
        await show_add_task(update, context)
        return

    if not action:
        return

    # ── 5. Dispatch by action ──
    action_map: dict[str, any] = {
        "tasks":           show_tasks,
        "balance":         show_balance,
        "referral":        show_referral,
        "info":            show_info,
        "daily_bonus":     daily_bonus,
        "transactions":    show_transactions,
        "support":         start_support,
        "withdraw_status": start_withdraw_status,
        "profile":         show_profile,
        "add_task":        show_add_task,
    }

    if action in action_map:
        await action_map[action](update, context)
    elif action == "withdraw":
        await start_withdraw(update, context)
    elif action == "promo":
        await start_promo(update, context)
    elif action == "admin" and admin:
        await admin_panel(update, context)


async def handle_photo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle photo messages — used for task proof screenshots and broadcast."""
    state = context.user_data.get("_state")
    bc_state = context.user_data.get("_bc_state")

    if state == "proof_screenshot":
        await receive_proof_screenshot(update, context)
    elif bc_state == "await_content" and is_admin(update.effective_user.id):
        await do_admin_broadcast(update, context)


# ─── Main ─────────────────────────────────────────────────────────────────────

async def _on_startup(app) -> None:
    """Called once when the bot starts — verify API connectivity."""
    logger.info("Bot startup: checking API connectivity at %s", API_BASE)
    data = await api_get("/settings")
    if data:
        logger.info("API connected ✓  (settings loaded: %d keys)", len(data))
    else:
        logger.warning("API unreachable at startup — will retry on demand")


async def _on_shutdown(app) -> None:
    """Called once when the bot stops — close HTTP session cleanly."""
    await _close_session()
    logger.info("HTTP session closed.")


def main() -> None:
    if not BOT_TOKEN:
        logger.error("TELEGRAM_BOT_TOKEN not set!")
        return

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .get_updates_read_timeout(30)
        .get_updates_write_timeout(30)
        .get_updates_connect_timeout(30)
        .get_updates_pool_timeout(30)
        .post_init(_on_startup)
        .post_shutdown(_on_shutdown)
        .build()
    )

    # Broadcast flow is fully handled by the state machine in handle_text / handle_photo / handle_callback.
    # No ConversationHandler needed for broadcast — removing it prevents the PTBUserWarning.

    # Admin: balance control
    balance_conv = ConversationHandler(
        entry_points=[MessageHandler(filters.Regex("^👤 ব্যালেন্স কন্ট্রোল$") & filters.User(list(ADMIN_IDS)), start_admin_balance)],
        states={
            ADMIN_BALANCE_ID:     [MessageHandler(filters.TEXT & ~filters.COMMAND, admin_balance_id)],
            ADMIN_BALANCE_AMOUNT: [MessageHandler(filters.TEXT & ~filters.COMMAND, admin_balance_amount)],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        per_message=False,
    )

    # Admin: add task
    task_conv = ConversationHandler(
        entry_points=[MessageHandler(filters.Regex("^➕ টাস্ক যোগ$") & filters.User(list(ADMIN_IDS)), start_admin_add_task)],
        states={
            ADMIN_TASK_NAME:   [MessageHandler(filters.TEXT & ~filters.COMMAND, admin_task_name)],
            ADMIN_TASK_LINK:   [MessageHandler(filters.TEXT & ~filters.COMMAND, admin_task_link)],
            ADMIN_TASK_REWARD: [MessageHandler(filters.TEXT & ~filters.COMMAND, admin_task_reward)],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        per_message=False,
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("cancel", cancel))
    app.add_handler(balance_conv)
    app.add_handler(task_conv)
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(MessageHandler(filters.PHOTO, handle_photo))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))

    # Schedule leave penalty check
    s_interval = 3600
    job_queue = app.job_queue
    if job_queue:
        job_queue.run_repeating(leave_penalty_job, interval=s_interval, first=120)
        logger.info(f"Leave penalty job scheduled every {s_interval}s")

    # Error handler: suppress 409 Conflict (old session still open on Telegram side)
    async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
        from telegram.error import Conflict, NetworkError
        err = context.error
        if isinstance(err, Conflict):
            logger.warning("409 Conflict — waiting for old session to expire...")
            return
        if isinstance(err, NetworkError):
            logger.warning("NetworkError: %s — will retry", err)
            return
        logger.error("Unhandled error: %s", err, exc_info=err)

    app.add_error_handler(error_handler)

    logger.info("IncomeKoroBot started!")
    app.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=True,
    )


if __name__ == "__main__":
    if not BOT_TOKEN:
        logger.error("TELEGRAM_BOT_TOKEN not set — exiting.")
    else:
        restart_delay = 5
        attempt = 0
        while True:
            attempt += 1
            logger.info("═══ Bot starting (attempt #%d) ═══", attempt)
            start_time = time.time()
            try:
                main()
                uptime = time.time() - start_time
                logger.info("Bot exited cleanly after %.0fs. Not restarting.", uptime)
                break  # Clean exit — don't restart
            except KeyboardInterrupt:
                logger.info("Bot stopped by user (KeyboardInterrupt).")
                break
            except Exception as exc:
                uptime = time.time() - start_time
                logger.error(
                    "Bot crashed after %.0fs (attempt #%d): %s — restarting in %ds",
                    uptime, attempt, exc, restart_delay,
                    exc_info=True,
                )
                time.sleep(restart_delay)
                restart_delay = min(restart_delay * 2, 120)  # Exponential back-off, max 120s
