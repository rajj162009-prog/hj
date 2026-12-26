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
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional
from urllib.parse import urlparse

from dotenv import load_dotenv
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest, TelegramError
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
    validate_address,
)
from store import Store
from tracker import Tracker, display_name, party_name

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
# Balance aur tracker ke alag RPC client/connection pool: tracker ka
# har-4-sec polling /balance ko slow na kare.
rpc = BscRpc(RPC_URLS)
tracker = Tracker(BscRpc(RPC_URLS), store, default_group_id=GROUP_ID)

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


def plain_text(html_text: str) -> str:
    """HTML message ka plain-text version (parse error par fallback ke liye).

    Links ko "text (url)" bana deta hai taaki BscScan link plain me bhi
    kaam kare, baaki tags hata ke entities (&lt; wagera) wapas asli
    character me badal deta hai.
    """
    text = re.sub(r'<a href="([^"]+)">([^<]*)</a>', r"\2 (\1)", html_text)
    text = re.sub(r"</?[a-zA-Z][^>]*>", "", text)
    return html.unescape(text)


def _is_parse_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return "parse" in msg or "entities" in msg


async def reply(update: Update, text: str, keyboard=None):
    try:
        return await update.effective_message.reply_text(
            text, parse_mode=ParseMode.HTML, reply_markup=keyboard,
            disable_web_page_preview=True)
    except BadRequest as exc:
        if not _is_parse_error(exc):
            raise
        # HTML parse fail: wahi message bina parse_mode bhejo, user ko
        # jawab har haal me mile (26 Dec 2026 live bug).
        log.warning("HTML parse error, plain text bhej raha hu: %s", exc)
        return await update.effective_message.reply_text(
            plain_text(text), reply_markup=keyboard,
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
        except BadRequest as exc:
            if _is_parse_error(exc):
                # Placeholder par atka na rahe: wahi message plain text
                # me edit kar do.
                log.warning("HTML parse error, plain text edit: %s", exc)
                try:
                    await message.edit_text(
                        plain_text(text), reply_markup=keyboard,
                        disable_web_page_preview=True)
                    return
                except TelegramError:
                    pass  # neeche naya message jayega
            elif "not modified" in str(exc).lower():
                return
            else:
                log.warning("placeholder edit fail, naya message: %s", exc)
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
    # Clean aur chhota: naam + teen line, bas. format_amount dust
    # balance par "<0.000001" deta hai — escape na karo to "<" HTML
    # tag ban ke parse tod deta hai (live bug).
    lines = [title]
    lines.append(
        f"BNB: {html.escape(format_amount(balances['BNB'], NATIVE_DECIMALS))}")
    for symbol, token in TOKENS.items():
        lines.append(
            f"{html.escape(symbol)}: "
            f"{html.escape(format_amount(balances[symbol], token['decimals']))}")
    return "\n".join(lines)


async def show_balance(update: Update, user_row: dict) -> None:
    address = user_row["address"]
    # Turant placeholder: RPC slow ho tab bhi user ko pata chale bot
    # kaam kar raha hai, khaali chuppi kabhi na ho.
    placeholder = await reply(update, "⏳ Fetching balance…")
    try:
        balances = await rpc.balances(address)
    except RpcError:
        await edit_or_reply(update, placeholder,
                            "⚠️ The BSC network is not responding right now. "
                            "Please try again in a minute.")
        return
    except Exception:
        log.exception("balance laane me unexpected error")
        await edit_or_reply(update, placeholder,
                            "⚠️ Something went wrong. "
                            "Please try again in a little while.")
        return
    title = f"💰 <b>{display_name(user_row, address)}</b>"
    await edit_or_reply(update, placeholder,
                        format_balances(title, address, balances),
                        keyboard=balance_keyboard(user_row["telegram_id"], address))


def _entity_text(text: str, entity) -> str:
    """Entity ka text nikalo. Telegram ke offset/length UTF-16 code
    units me hote hain, Python ke character index se alag pad sakte
    hain jab pehle emoji ho — isliye UTF-16 se kaato."""
    raw = text.encode("utf-16-le")
    start = entity.offset * 2
    end = start + entity.length * 2
    return raw[start:end].decode("utf-16-le", errors="ignore")


def _row_or_error(telegram_id: int, name: Optional[str] = None):
    row = store.get_by_id(telegram_id)
    if row:
        return row, None
    who = f"{html.escape(name)} " if name else "That user "
    return None, (f"{who}hasn't linked an address yet. "
                  f"Ask them to send: <code>/link 0x...</code>")


def resolve_balance_target(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Return (user_row | None, error_text | None).

    Priority: reply-to user > @mention / text_mention > 0x address arg
    > sender. Sakht niyam (26 Dec 2026 live bug): reply ya tag diya hai
    to jawab usi bande ka hoga ya saaf error — sender ke apne balance
    par chup-chaap fallback kabhi nahi. Pehle reply_to_message hai par
    from_user nahi (privacy mode / anonymous admin) ya bare username
    arg aane par code sender par gir jata tha, isliye group me reply/
    tag par apna hi balance aa raha tha.
    """
    msg = update.effective_message
    sender = update.effective_user

    # 1) Reply: reply hai to target wahi banda hai, har haal me.
    reply_msg = getattr(msg, "reply_to_message", None)
    if reply_msg is not None:
        target = getattr(reply_msg, "from_user", None)
        if target is None:
            return None, ("I can't see who you replied to. "
                          "Use <code>/balance @username</code> instead.")
        if target.is_bot:
            return None, "Bots don't have a balance 😄 Reply to a member's message instead."
        name = f"@{target.username}" if target.username else target.first_name
        return _row_or_error(target.id, name)

    bot_username = ""
    bot = getattr(context, "bot", None)
    if bot is not None and getattr(bot, "username", None):
        bot_username = bot.username.lower()

    # 2) Mention entities seedha message se: @username (mention) aur
    #    bina-username wale user ka tag (text_mention).
    text = getattr(msg, "text", None) or getattr(msg, "caption", None) or ""
    entities = (getattr(msg, "entities", None)
                or getattr(msg, "caption_entities", None) or [])
    for entity in entities:
        if entity.type == "text_mention" and getattr(entity, "user", None):
            target = entity.user
            if target.is_bot:
                return None, "Bots don't have a balance 😄"
            name = (f"@{target.username}" if target.username
                    else target.first_name)
            return _row_or_error(target.id, name)
        if entity.type == "mention" and text:
            mentioned = _entity_text(text, entity).strip()
            if mentioned.lstrip("@").lower() == bot_username:
                continue  # bot ka apna tag, target nahi hai
            row = store.get_by_username(mentioned)
            if not row:
                return None, (f"{html.escape(mentioned)} hasn't linked "
                              f"an address yet (or the username is wrong).")
            return row, None

    # 3) Command args: @username, bare username, ya direct 0x address.
    for arg in context.args or []:
        arg = arg.strip().strip(",")
        if not arg:
            continue
        if arg.startswith("@") or re.fullmatch(r"[A-Za-z0-9_]{3,32}", arg):
            if arg.lstrip("@").lower() == bot_username:
                continue
            row = store.get_by_username(arg)
            if not row:
                shown = arg if arg.startswith("@") else f"@{arg}"
                return None, (f"{html.escape(shown)} hasn't linked an "
                              f"address yet (or the username is wrong).")
            return row, None
        if arg.lower().startswith("0x"):
            try:
                address = validate_address(arg)
            except InvalidAddress as exc:
                return None, f"⚠️ {html.escape(str(exc))}"
            row = store.get_by_address(address) or {
                "telegram_id": sender.id, "username": None, "address": address}
            return row, None
        return None, ("I didn't understand that. Use <code>/balance</code>, "
                      "reply to a member with <code>/balance</code>, or "
                      "<code>/balance @username</code>.")

    # 4) Kuch nahi diya: sender ka apna balance.
    row = store.get_by_id(sender.id)
    if not row:
        return None, ("You have not linked an address yet. Send this first:\n"
                      "<code>/link 0xYourBEP20Address</code>")
    return row, None


# ------------------------------------------------------------------ commands

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await reply(update,
                "👋 <b>Balance Bot is ready!</b>\n\n"
                "• <code>/link 0x...</code> — connect your BEP20 address\n"
                "• <code>/balance</code> — your balance\n"
                "• <b>Reply</b> to someone's message with <code>/balance</code> — their balance\n"
                "• <code>/balance @username</code> — that user's balance\n"
                "• <code>/housebalance</code> — total balance of the group\n"
                "• <code>/unlink</code> — remove your address\n\n"
                "Whenever money moves in or out of a linked address, "
                "a notification will appear in the group automatically. 🔔")


async def cmd_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    store.touch_username(user.id, user.username)
    if not context.args:
        await reply(update, "Please include your address, like this:\n<code>/link 0x1234...abcd</code>")
        return
    try:
        address = validate_address(context.args[0])
    except InvalidAddress as exc:
        await reply(update, f"⚠️ {html.escape(str(exc))}")
        return
    group_id = update.effective_chat.id if is_group(update) else GROUP_ID
    result = store.link(user.id, user.username, address, group_id)
    if result == "taken":
        await reply(update, "⚠️ This address is already linked to another member. "
                            "Please link your own address.")
        return
    verb = "updated" if result == "updated" else "linked"
    await reply(update,
                f"✅ {display_name({'username': user.username, 'telegram_id': user.id}, address)}"
                f"'s address is now {verb}!\n<code>{html.escape(address)}</code>\n\n"
                f"Use <code>/balance</code> to check your balance. Whenever a "
                f"transaction happens on this address, a notification will "
                f"appear in the group. 🔔"
                + ("" if group_id else
                   "\n\n⚠️ You linked in a private chat and GROUP_ID is not "
                   "set — to get notifications, run /link in the group or "
                   "set GROUP_ID in .env."))


async def cmd_unlink(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if store.unlink(update.effective_user.id):
        await reply(update, "🗑️ Address unlinked. Tracking stopped.")
    else:
        await reply(update, "You don't have any address linked.")


async def cmd_balance(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    store.touch_username(user.id, user.username)
    if on_cooldown(user.id):
        await reply(update, "⏳ Please wait a few seconds and try again — "
                            "fetching the balance takes a moment.")
        return
    row, error = resolve_balance_target(update, context)
    if error:
        await reply(update, error)
        return
    await show_balance(update, row)


async def cmd_housebalance(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_group(update):
        await reply(update, "🏠 <code>/housebalance</code> works in a group.")
        return
    if on_cooldown(update.effective_user.id, seconds=5):
        await reply(update, "⏳ Please wait a few seconds and try again — "
                            "fetching the house balance takes a moment.")
        return
    users = store.users_in_group(update.effective_chat.id)
    if not users:
        await reply(update, "🏠 Nobody in this group has linked an address yet. "
                            "Start with <code>/link 0x...</code>.")
        return
    placeholder = await reply(update, "⏳ Fetching house balance…")
    semaphore = asyncio.Semaphore(5)

    async def fetch(row):
        async with semaphore:
            return await rpc.balances(row["address"])

    try:
        all_balances = await asyncio.gather(*(fetch(u) for u in users))
    except RpcError:
        await edit_or_reply(update, placeholder,
                            "⚠️ The BSC network is not responding right now. "
                            "Please try again in a minute.")
        return
    except Exception:
        log.exception("house balance laane me unexpected error")
        await edit_or_reply(update, placeholder,
                            "⚠️ Something went wrong. "
                            "Please try again in a little while.")
        return
    totals = {name: sum(b[name] for b in all_balances)
              for name in ["BNB"] + list(TOKENS)}
    lines = [f"🏠 <b>House Balance</b> ({len(users)} linked)"]
    lines.append(
        f"BNB: {html.escape(format_amount(totals['BNB'], NATIVE_DECIMALS))}")
    for symbol, token in TOKENS.items():
        lines.append(
            f"{html.escape(symbol)}: "
            f"{html.escape(format_amount(totals[symbol], token['decimals']))}")
    await edit_or_reply(update, placeholder, "\n".join(lines))


# ------------------------------------------------------- previous transactions

def tx_history_text(user_row: dict, page: int) -> tuple[str, InlineKeyboardMarkup]:
    address = user_row["address"]
    total = store.tx_count_for_address(address)
    pages_total = max(1, (total + TX_PAGE_SIZE - 1) // TX_PAGE_SIZE)
    page = min(max(0, page), pages_total - 1)
    rows = store.txs_for_address(address, TX_PAGE_SIZE, page * TX_PAGE_SIZE)
    title = f"🧾 <b>Previous Transactions — {display_name(user_row, address)}</b>"
    if total == 0:
        text = f"{title}\nNo transactions yet."
    else:
        # Notification jaisa hi simple format, ek line per transaction:
        # @abc sent 50 USDT to @def / ... to Anonymous Wallet
        lines = [title]
        for tx in rows:
            decimals = NATIVE_DECIMALS if tx["kind"] == "native" \
                else TOKENS[tx["token_symbol"]]["decimals"]
            amount = format_amount(int(tx["amount_wei"]), decimals)
            sender_row = (user_row if tx["from_addr"] == address
                          else store.get_by_address(tx["from_addr"]))
            receiver_row = (user_row if tx["to_addr"] == address
                            else store.get_by_address(tx["to_addr"]))
            lines.append(
                f"{party_name(sender_row)} sent "
                f"{html.escape(amount)} {html.escape(tx['token_symbol'])} "
                f"to {party_name(receiver_row)}")
        pages = (total + TX_PAGE_SIZE - 1) // TX_PAGE_SIZE
        lines.append(f"Page {page + 1}/{pages}")
        text = "\n".join(lines)

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(
            "⬅️ Prev", callback_data=f"tx:{address}:{page - 1}"))
    if (page + 1) * TX_PAGE_SIZE < total:
        nav.append(InlineKeyboardButton(
            "Next ➡️", callback_data=f"tx:{address}:{page + 1}"))
    keyboard_rows = ([nav] if nav else []) + [[
        InlineKeyboardButton("🔎 Full history on BscScan",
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
            await query.edit_message_text("This address is no longer linked.")
            return
    text, keyboard = tx_history_text(row, page)
    try:
        await query.edit_message_text(
            text, parse_mode=ParseMode.HTML, reply_markup=keyboard,
            disable_web_page_preview=True)
    except BadRequest as exc:
        if _is_parse_error(exc):
            log.warning("HTML parse error, plain text edit: %s", exc)
            await query.edit_message_text(
                plain_text(text), reply_markup=keyboard,
                disable_web_page_preview=True)
        elif "not modified" not in str(exc).lower():
            raise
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
    async def send(group_id: int, text: str, tx_hash: str = None) -> None:
        # Message bas ek line; BscScan chhote button me.
        keyboard = None
        if tx_hash:
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    "View Transaction",
                    url=BSCSCAN_TX.format(tx_hash=tx_hash))]])
        try:
            await application.bot.send_message(
                group_id, text, parse_mode=ParseMode.HTML,
                reply_markup=keyboard, disable_web_page_preview=True)
        except BadRequest as exc:
            if not _is_parse_error(exc):
                raise
            log.warning("HTML parse error, plain text notification: %s", exc)
            await application.bot.send_message(
                group_id, plain_text(text), reply_markup=keyboard,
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
