"""BIEXC group balance bot — Telegram + BSC (BEP20).

Commands:
  /link 0x...        apna BEP20 address connect karo
  /unlink            address hatao
  /balance           apna balance
                     (kisi ke message par reply karke /balance = uska balance,
                      /balance @username = us bande ka balance)
  /housebalance      group ke saare linked addresses ka total

Token sirf environment variable BOT_TOKEN se aata hai — code me kabhi nahi.

Render Web Service ke liye ek chhota HTTP health server bhi chalta hai
(0.0.0.0:$PORT, GET / aur /health par 200) taaki Render port scan pass
ho jaye. Polling aur tracker loop usse alag thread me bina ruke chalte hain.
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional
from urllib.parse import urlparse

from dotenv import load_dotenv
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
)

from bsc import (
    BSCSCAN_ADDRESS,
    BSCSCAN_TX,
    DEFAULT_RPC_URLS,
    NATIVE_DECIMALS,
    TOKENS,
    BscRpc,
    InvalidAddress,
    RpcError,
    format_amount,
    short_address,
    validate_address,
)
from store import Store
from tracker import Tracker, display_name

logging.basicConfig(
    format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
log = logging.getLogger("balance-bot")
# httpx har Telegram request ka poora URL log karta hai jisme bot token
# hota hai — WARNING se neeche band rakho taaki token logs me kabhi na dikhe.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

load_dotenv()

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
try:
    GROUP_ID = int(os.environ["GROUP_ID"]) if os.environ.get("GROUP_ID", "").strip() else None
    POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "4"))
except ValueError:
    raise SystemExit("GROUP_ID number aur POLL_SECONDS seconds me hona chahiye (.env check karo).")
DB_PATH = os.environ.get("DB_PATH", "bot.db")
RPC_URLS = [u.strip() for u in os.environ.get("BSC_RPC_URLS", "").split(",") if u.strip()] \
    or list(DEFAULT_RPC_URLS)

store = Store(DB_PATH)
rpc = BscRpc(RPC_URLS)
tracker = Tracker(rpc, store, default_group_id=GROUP_ID)

TX_PAGE_SIZE = 5
_cooldowns: dict[int, float] = {}


def on_cooldown(user_id: int, seconds: float = 3.0) -> bool:
    now = time.monotonic()
    if len(_cooldowns) > 1000:  # purani entries saaf, memory na badhe
        for uid in [u for u, t in _cooldowns.items() if now - t > 60]:
            del _cooldowns[uid]
    if now - _cooldowns.get(user_id, 0) < seconds:
        return True
    _cooldowns[user_id] = now
    return False


def is_group(update: Update) -> bool:
    return bool(update.effective_chat and update.effective_chat.type in ("group", "supergroup"))


async def reply(update: Update, text: str, keyboard=None):
    return await update.effective_message.reply_text(
        text, parse_mode=ParseMode.HTML, reply_markup=keyboard,
        disable_web_page_preview=True)


async def edit_or_reply(update: Update, message, text: str, keyboard=None) -> None:
    """Placeholder message ko final jawab se edit karo; edit fail ho to
    naya message bhej do — user ko jawab har haal me mile."""
    if message is not None:
        try:
            await message.edit_text(
                text, parse_mode=ParseMode.HTML, reply_markup=keyboard,
                disable_web_page_preview=True)
            return
        except TelegramError as exc:
            if "not modified" in str(exc).lower():
                return
            log.warning("placeholder edit fail, naya message bhej raha hu: %s", exc)
    await reply(update, text, keyboard=keyboard)


# ------------------------------------------------------------------ balance

def balance_keyboard(telegram_id: int, address: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("🧾 Previous Transactions",
                             callback_data=f"tx:{address}:0"),
        InlineKeyboardButton("🔎 BscScan",
                             url=BSCSCAN_ADDRESS.format(address=address)),
    ]])


def format_balances(title: str, address: str, balances: dict[str, int]) -> str:
    lines = [title, f"<code>{address}</code>", ""]
    lines.append(f"🟡 <b>BNB:</b> {format_amount(balances['BNB'], NATIVE_DECIMALS)}")
    for symbol, token in TOKENS.items():
        lines.append(
            f"💵 <b>{symbol}:</b> {format_amount(balances[symbol], token['decimals'])}")
    return "\n".join(lines)


async def show_balance(update: Update, user_row: dict) -> None:
    address = user_row["address"]
    # Turant placeholder: RPC slow ho tab bhi user ko pata chale bot
    # kaam kar raha hai, khaali chuppi kabhi na ho.
    placeholder = await reply(update, "⏳ Balance la raha hu…")
    try:
        balances = await rpc.balances(address)
    except RpcError:
        await edit_or_reply(update, placeholder,
                            "⚠️ BSC network abhi jawab nahi de raha, "
                            "1 minute baad phir try karo.")
        return
    except Exception:
        log.exception("balance laane me unexpected error")
        await edit_or_reply(update, placeholder,
                            "⚠️ Kuch gadbad ho gayi, thodi der baad "
                            "phir try karo.")
        return
    title = f"💰 <b>{display_name(user_row, address)} ka Balance</b>"
    await edit_or_reply(update, placeholder,
                        format_balances(title, address, balances),
                        keyboard=balance_keyboard(user_row["telegram_id"], address))


def resolve_balance_target(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Return (user_row | None, error_text | None).

    Priority: reply-to user > @mention / text_mention > 0x address arg > sender.
    """
    msg = update.effective_message
    sender = update.effective_user

    if msg.reply_to_message and msg.reply_to_message.from_user:
        target = msg.reply_to_message.from_user
        if target.is_bot:
            return None, "Bot ka balance nahi hota bhai 😄 Kisi member ke message par reply karo."
        row = store.get_by_id(target.id)
        if not row:
            name = f"@{target.username}" if target.username else target.first_name
            return None, (f"{html.escape(name)} ne abhi address link nahi kiya. "
                          f"Use bolo: <code>/link 0x...</code>")
        return row, None

    # @username mention or direct address in the command text
    for arg in context.args or []:
        arg = arg.strip()
        if arg.startswith("@"):
            row = store.get_by_username(arg)
            if not row:
                return None, (f"{html.escape(arg)} ka address linked nahi hai "
                              f"(ya username galat hai).")
            return row, None
        if arg.lower().startswith("0x"):
            try:
                address = validate_address(arg)
            except InvalidAddress as exc:
                return None, f"⚠️ {html.escape(str(exc))}"
            row = store.get_by_address(address) or {
                "telegram_id": sender.id, "username": None, "address": address}
            return row, None

    # text_mention entity (user without a public username)
    for entity in msg.entities or []:
        if entity.type == "text_mention" and entity.user:
            row = store.get_by_id(entity.user.id)
            if not row:
                return None, "Us bande ne abhi address link nahi kiya."
            return row, None

    row = store.get_by_id(sender.id)
    if not row:
        return None, ("Tumne abhi address link nahi kiya. Pehle ye bhejo:\n"
                      "<code>/link 0xTumharaBEP20Address</code>")
    return row, None


# ------------------------------------------------------------------ commands

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await reply(update,
                "👋 <b>Balance Bot ready hai!</b>\n\n"
                "• <code>/link 0x...</code> — apna BEP20 address connect karo\n"
                "• <code>/balance</code> — apna balance\n"
                "• Kisi ke message par <b>reply</b> karke <code>/balance</code> — uska balance\n"
                "• <code>/balance @username</code> — us bande ka balance\n"
                "• <code>/housebalance</code> — group ka total balance\n"
                "• <code>/unlink</code> — address hatao\n\n"
                "Linked address par paisa aaye ya jaye, group me apne aap "
                "notification aa jayegi. 🔔")


async def cmd_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    store.touch_username(user.id, user.username)
    if not context.args:
        await reply(update, "Address bhi bhejo, aise:\n<code>/link 0x1234...abcd</code>")
        return
    try:
        address = validate_address(context.args[0])
    except InvalidAddress as exc:
        await reply(update, f"⚠️ {html.escape(str(exc))}")
        return
    group_id = update.effective_chat.id if is_group(update) else GROUP_ID
    result = store.link(user.id, user.username, address, group_id)
    if result == "taken":
        await reply(update, "⚠️ Ye address pehle se kisi aur member se linked hai. "
                            "Apna khud ka address link karo.")
        return
    verb = "update ho gaya" if result == "updated" else "link ho gaya"
    await reply(update,
                f"✅ {display_name({'username': user.username, 'telegram_id': user.id}, address)} "
                f"ka address {verb}!\n<code>{address}</code>\n\n"
                f"Ab <code>/balance</code> se balance dekho, aur is address par "
                f"transaction hote hi group me notification aayegi. 🔔"
                + ("" if group_id else
                   "\n\n⚠️ Tumne private chat me link kiya hai aur GROUP_ID "
                   "set nahi hai — notification ke liye group me /link karo "
                   "ya .env me GROUP_ID dalo."))


async def cmd_unlink(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if store.unlink(update.effective_user.id):
        await reply(update, "🗑️ Address unlink ho gaya. Tracking band.")
    else:
        await reply(update, "Tumhara koi address linked hi nahi hai.")


async def cmd_balance(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    store.touch_username(user.id, user.username)
    if on_cooldown(user.id):
        await reply(update, "⏳ Thoda ruk ke try karo bhai, "
                            "balance laane me kuch second lagte hain.")
        return
    row, error = resolve_balance_target(update, context)
    if error:
        await reply(update, error)
        return
    await show_balance(update, row)


async def cmd_housebalance(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_group(update):
        await reply(update, "🏠 <code>/housebalance</code> group me chalega.")
        return
    if on_cooldown(update.effective_user.id, seconds=5):
        await reply(update, "⏳ Thoda ruk ke try karo bhai, "
                            "house balance laane me kuch second lagte hain.")
        return
    users = store.users_in_group(update.effective_chat.id)
    if not users:
        await reply(update, "🏠 Is group me abhi kisi ne address link nahi kiya. "
                            "Pehle <code>/link 0x...</code> karo.")
        return
    placeholder = await reply(update, "⏳ House balance la raha hu…")
    semaphore = asyncio.Semaphore(5)

    async def fetch(row):
        async with semaphore:
            return await rpc.balances(row["address"])

    try:
        all_balances = await asyncio.gather(*(fetch(u) for u in users))
    except RpcError:
        await edit_or_reply(update, placeholder,
                            "⚠️ BSC network abhi jawab nahi de raha, "
                            "1 minute baad phir try karo.")
        return
    except Exception:
        log.exception("house balance laane me unexpected error")
        await edit_or_reply(update, placeholder,
                            "⚠️ Kuch gadbad ho gayi, thodi der baad "
                            "phir try karo.")
        return
    totals = {name: sum(b[name] for b in all_balances)
              for name in ["BNB"] + list(TOKENS)}
    lines = [f"🏠 <b>House Balance</b> ({len(users)} linked addresses)", ""]
    lines.append(f"🟡 <b>BNB:</b> {format_amount(totals['BNB'], NATIVE_DECIMALS)}")
    for symbol, token in TOKENS.items():
        lines.append(
            f"💵 <b>{symbol}:</b> {format_amount(totals[symbol], token['decimals'])}")
    await edit_or_reply(update, placeholder, "\n".join(lines))


# ------------------------------------------------------- previous transactions

def tx_history_text(user_row: dict, page: int) -> tuple[str, InlineKeyboardMarkup]:
    address = user_row["address"]
    total = store.tx_count_for_address(address)
    pages_total = max(1, (total + TX_PAGE_SIZE - 1) // TX_PAGE_SIZE)
    page = min(max(0, page), pages_total - 1)
    rows = store.txs_for_address(address, TX_PAGE_SIZE, page * TX_PAGE_SIZE)
    title = f"🧾 <b>{display_name(user_row, address)} — Previous Transactions</b>"
    if total == 0:
        text = (f"{title}\n\nAbhi tak koi transaction track nahi hui. "
                f"Tracking shuru hone ke baad ki transactions yahan dikhengi.\n"
                f"Purani history ke liye BscScan dekho 👇")
    else:
        lines = [title, ""]
        for tx in rows:
            incoming = tx["to_addr"] == address
            arrow = "📥 +" if incoming else "📤 −"
            other = tx["from_addr"] if incoming else tx["to_addr"]
            decimals = NATIVE_DECIMALS if tx["kind"] == "native" \
                else TOKENS[tx["token_symbol"]]["decimals"]
            amount = format_amount(int(tx["amount_wei"]), decimals)
            link = BSCSCAN_TX.format(tx_hash=tx["tx_hash"])
            lines.append(
                f"{arrow}<b>{amount} {tx['token_symbol']}</b> "
                f"{'from' if incoming else 'to'} <code>{short_address(other)}</code> "
                f'· <a href="{link}">tx</a>')
        pages = (total + TX_PAGE_SIZE - 1) // TX_PAGE_SIZE
        lines += ["", f"Page {page + 1}/{pages}"]
        text = "\n".join(lines)

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(
            "⬅️ Prev", callback_data=f"tx:{address}:{page - 1}"))
    if (page + 1) * TX_PAGE_SIZE < total:
        nav.append(InlineKeyboardButton(
            "Next ➡️", callback_data=f"tx:{address}:{page + 1}"))
    keyboard_rows = ([nav] if nav else []) + [[
        InlineKeyboardButton("🔎 BscScan par poori history",
                             url=BSCSCAN_ADDRESS.format(address=address))]]
    return text, InlineKeyboardMarkup(keyboard_rows)


async def on_tx_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    try:
        _, key, page = query.data.split(":")
        page = max(0, int(page))
    except (ValueError, AttributeError):
        return
    if key.lower().startswith("0x"):
        try:
            address = validate_address(key)
        except InvalidAddress:
            return
        row = store.get_by_address(address) or {
            "telegram_id": 0, "username": None, "address": address}
    else:  # purane message ke button (telegram_id wala format)
        try:
            row = store.get_by_id(int(key))
        except ValueError:
            return
        if not row:
            await query.edit_message_text("Ye address ab linked nahi hai.")
            return
    text, keyboard = tx_history_text(row, page)
    try:
        await query.edit_message_text(
            text, parse_mode=ParseMode.HTML, reply_markup=keyboard,
            disable_web_page_preview=True)
    except TelegramError as exc:
        if "not modified" not in str(exc).lower():
            raise


# ------------------------------------------------------------- health server
# Render Web Service ko ek khula port chahiye hota hai, warna deploy fail
# ho jata hai ("no open ports detected"). Ye stdlib-only chhota server
# alag daemon thread me chalta hai — polling/tracker ko kabhi block nahi
# karta. PORT env na ho (local/VPS/Background Worker) to default 10000
# try hota hai; port busy/galat ho to sirf warning log hoti hai, bot
# bina ruke chalta rehta hai.

_health_server: Optional[ThreadingHTTPServer] = None


class _HealthHandler(BaseHTTPRequestHandler):
    server_version = "BalanceBot/1.0"

    def _respond(self, include_body: bool = True) -> None:
        path = urlparse(self.path).path
        if path in ("/", "/health"):
            code, payload = 200, {"status": "ok", "service": "telegram-balance-bot"}
        else:
            code, payload = 404, {"status": "not found"}
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if include_body:
            self.wfile.write(body)

    def do_GET(self) -> None:
        self._respond()

    def do_HEAD(self) -> None:
        self._respond(include_body=False)

    def log_message(self, format, *args) -> None:  # noqa: A002 - stdlib signature
        log.debug("health: %s", format % args)


def start_health_server(port: Optional[int] = None) -> Optional[ThreadingHTTPServer]:
    """Health server daemon thread me shuru karo. Fail ho to None, bot chalta rahe."""
    global _health_server
    if port is None:
        raw = os.environ.get("PORT", "").strip()
        try:
            port = int(raw) if raw else 10000
        except ValueError:
            log.warning("PORT env galat hai (%r) — health server skip, bot chalta rahega.", raw)
            return None
    try:
        server = ThreadingHTTPServer(("0.0.0.0", port), _HealthHandler)
    except OSError as exc:
        log.warning("Health server port %s par nahi chala (%s) — bot chalta rahega.",
                    port, exc)
        return None
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.5},
        name="health-server", daemon=True)
    thread.start()
    _health_server = server
    log.info("Health server chal raha hai: http://0.0.0.0:%s/health",
             server.server_address[1])
    return server


# ---------------------------------------------------------------------- main

async def post_init(application: Application) -> None:
    async def send(group_id: int, text: str) -> None:
        await application.bot.send_message(
            group_id, text, parse_mode=ParseMode.HTML,
            disable_web_page_preview=True)

    application.bot_data["tracker_task"] = asyncio.create_task(
        tracker.run_forever(send, poll_seconds=POLL_SECONDS))
    log.info("Tracker shuru: har %.0f sec me naye blocks check honge.", POLL_SECONDS)


async def post_shutdown(application: Application) -> None:
    task = application.bot_data.get("tracker_task")
    if task:
        task.cancel()
    if _health_server is not None:
        # shutdown() serve loop rukne tak block karta hai — alag thread me karo
        threading.Thread(target=_health_server.shutdown,
                         name="health-shutdown", daemon=True).start()


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    log.exception("update handle karte waqt error", exc_info=context.error)


def build_application(token: Optional[str] = None) -> Application:
    # concurrent_updates: ek slow /balance baaki commands ko queue me
    # na rokhe — har update alag task me handle hota hai.
    app = (Application.builder().token(token or BOT_TOKEN)
           .concurrent_updates(True)
           .post_init(post_init).post_shutdown(post_shutdown).build())
    app.add_handler(CommandHandler(["start", "help"], cmd_start))
    app.add_handler(CommandHandler("link", cmd_link))
    app.add_handler(CommandHandler("unlink", cmd_unlink))
    app.add_handler(CommandHandler("balance", cmd_balance))
    app.add_handler(CommandHandler("housebalance", cmd_housebalance))
    app.add_handler(CallbackQueryHandler(on_tx_button, pattern=r"^tx:"))
    app.add_error_handler(on_error)
    return app


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit(
            "BOT_TOKEN environment variable set karo (README dekho). "
            "Token code me kabhi mat likho.")
    app = build_application()
    # Render Web Service ke port scan ke liye — polling se pehle khul jaye.
    start_health_server()
    log.info("Bot chal raha hai…")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
