"""Block polling + transfer matching + notification formatting.

Watches every linked address:
  * native BNB transfers (from full block transactions)
  * BEP20 USDT / USDC Transfer logs (eth_getLogs)

A transfer between two linked addresses is announced with both usernames,
e.g. "@abc sent 50 USDT to @def".
"""
from __future__ import annotations

import html
import logging
from typing import Optional

from bsc import (
    NATIVE_DECIMALS,
    NATIVE_SYMBOL,
    TOKENS,
    BscRpc,
    RpcError,
    format_amount,
    meets_min_tx_amount,
    parse_hex_int,
    short_address,
    to_checksum_address,
    topic_to_address,
)
from store import Store

log = logging.getLogger("tracker")

LAST_BLOCK_KEY = "last_processed_block"
MAX_BLOCKS_PER_POLL = 60      # catch-up chunk; next poll continues
LOG_CHUNK_BLOCKS = 20         # eth_getLogs range per call (public RPC friendly)


def display_name(user: Optional[dict], address: str) -> str:
    """Naam hamesha bold; address code me (tap karke copy ho jaye).
    Caller iske upar alag <b> na lagaye — nested bold/code se bacho."""
    if user and user.get("username"):
        return "<b>@" + html.escape(user["username"]) + "</b>"
    if user:
        return f"<b>User {user['telegram_id']}</b>"
    return f"<code>{html.escape(short_address(address))}</code>"


def party_name(user: Optional[dict]) -> str:
    """Ek taraf ka naam: linked hai to @username, nahi to Anonymous Wallet."""
    if user and user.get("username"):
        return "@" + html.escape(user["username"])
    if user:  # linked hai par public username nahi hai
        return f"User {user['telegram_id']}"
    return "Anonymous Wallet"


def build_notification(tx: dict, users_by_address: dict[str, dict]) -> str:
    """Group message text (HTML) for one observed transfer.

    Raj ka simple format — bas ek line:
      @abc sent 50 USDT to @def
      @abc sent 50 USDT to Anonymous Wallet
      Anonymous Wallet sent 50 USDT to @abc
    BscScan link message me nahi, "View Transaction" button me jata hai.
    """
    sender = users_by_address.get(tx["from_addr"])
    receiver = users_by_address.get(tx["to_addr"])
    decimals = NATIVE_DECIMALS if tx["kind"] == "native" else TOKENS[tx["token_symbol"]]["decimals"]
    amount = format_amount(int(tx["amount_wei"]), decimals)
    # Dust amount "<0.000001" escape bina HTML parse tod deta hai.
    money = f"{html.escape(amount)} {html.escape(tx['token_symbol'])}"
    # Raj (27 Dec): poori ek line bold, group me turant dikhe.
    return f"<b>{party_name(sender)} sent {money} to {party_name(receiver)}</b>"


def native_transfers(block: dict, linked: set[str]) -> list[dict]:
    out = []
    number = parse_hex_int(block["number"])
    for tx in block.get("transactions") or []:
        if not tx.get("to"):  # contract creation
            continue
        value = parse_hex_int(tx.get("value", "0x0"))
        if value <= 0:
            continue
        from_addr = to_checksum_address(tx["from"])
        to_addr = to_checksum_address(tx["to"])
        if from_addr not in linked and to_addr not in linked:
            continue
        out.append({
            "tx_hash": tx["hash"],
            "log_index": -1,
            "kind": "native",
            "token_symbol": NATIVE_SYMBOL,
            "from_addr": from_addr,
            "to_addr": to_addr,
            "amount_wei": value,
            "block_number": number,
        })
    return out


TRANSFER_SELECTOR = "0xa9059cbb"       # transfer(address,uint256)
TRANSFER_FROM_SELECTOR = "0x23b872dd"  # transferFrom(address,address,uint256)
_TOKEN_BY_ADDRESS = {t["address"].lower(): sym for sym, t in TOKENS.items()}


def token_transfers_from_block(block: dict, linked: set[str]) -> list[dict]:
    """BEP20 transfers seedha block transactions ke input se padho.

    Public RPC par eth_getLogs USDT jaise busy token par "limit exceeded"
    deta hai (live test), lekin full block hamesha milta hai. Direct
    wallet-to-wallet transfer()/transferFrom() calls isse pakde jate hain;
    router/swap ke andar wale transfers logs se aayenge jab RPC de.
    """
    out = []
    number = parse_hex_int(block["number"])
    for tx in block.get("transactions") or []:
        symbol = _TOKEN_BY_ADDRESS.get((tx.get("to") or "").lower())
        if not symbol:
            continue
        data = (tx.get("input") or "0x").lower()
        try:
            if data.startswith(TRANSFER_SELECTOR) and len(data) >= 138:
                from_addr = to_checksum_address(tx["from"])
                to_addr = to_checksum_address("0x" + data[34:74])
                amount = int(data[74:138], 16)
            elif data.startswith(TRANSFER_FROM_SELECTOR) and len(data) >= 202:
                from_addr = to_checksum_address("0x" + data[34:74])
                to_addr = to_checksum_address("0x" + data[98:138])
                amount = int(data[138:202], 16)
            else:
                continue
        except (ValueError, KeyError):
            continue
        if amount <= 0 or (from_addr not in linked and to_addr not in linked):
            continue
        out.append({
            "tx_hash": tx["hash"], "log_index": -2, "kind": "token",
            "token_symbol": symbol, "from_addr": from_addr,
            "to_addr": to_addr, "amount_wei": amount,
            "block_number": number,
        })
    return out


def parse_transfer_log(log_entry: dict, token_symbol: str, linked: set[str]) -> Optional[dict]:
    topics = log_entry.get("topics") or []
    if len(topics) < 3:
        return None
    from_addr = topic_to_address(topics[1])
    to_addr = topic_to_address(topics[2])
    if from_addr not in linked and to_addr not in linked:
        return None
    amount = parse_hex_int(log_entry.get("data", "0x0"))
    if amount <= 0:
        return None
    return {
        "tx_hash": log_entry["transactionHash"],
        "log_index": parse_hex_int(log_entry.get("logIndex", "0x0")),
        "kind": "token",
        "token_symbol": token_symbol,
        "from_addr": from_addr,
        "to_addr": to_addr,
        "amount_wei": amount,
        "block_number": parse_hex_int(log_entry["blockNumber"]),
    }


class Tracker:
    def __init__(self, rpc: BscRpc, store: Store, confirmations: int = 2,
                 default_group_id: Optional[int] = None) -> None:
        self.rpc = rpc
        self.store = store
        self.confirmations = confirmations
        self.default_group_id = default_group_id

    async def poll_once(self) -> list[tuple[list[int], str, str]]:
        """Process new blocks once.

        Returns [(group_ids, message_html, tx_hash), ...] for the bot to
        send (tx_hash "View Transaction" button ke liye hai).
        Only brand-new transfers are returned (dedup lives in the DB), so a
        restart never re-announces an old transaction.
        """
        users = self.store.all_users()
        if not users:
            # Still advance the cursor so we do not replay ancient history
            # when the first user links later.
            latest = await self.rpc.block_number()
            self.store.set_state(LAST_BLOCK_KEY, str(latest))
            return []

        latest = await self.rpc.block_number()
        target = latest - self.confirmations
        saved = self.store.get_state(LAST_BLOCK_KEY)
        if saved is None:
            # First run: start from now, do not announce history.
            self.store.set_state(LAST_BLOCK_KEY, str(target))
            return []
        start = int(saved) + 1
        if start > target:
            return []
        end = min(target, start + MAX_BLOCKS_PER_POLL - 1)

        users_by_address = {u["address"]: u for u in users}
        linked = set(users_by_address)
        found: list[dict] = []

        # Native BNB: full blocks, thoda parallel taaki catch-up tez ho.
        import asyncio

        semaphore = asyncio.Semaphore(10)

        async def fetch_block(number):
            async with semaphore:
                return await self.rpc.get_block(number)

        blocks = await asyncio.gather(
            *(fetch_block(n) for n in range(start, end + 1)))
        native = []
        for block in blocks:
            if block:
                native.extend(native_transfers(block, linked))
                native.extend(token_transfers_from_block(block, linked))
        # Failed (reverted) transaction me value transfer nahi hota —
        # receipt status check karke hi announce karo, warna jhoothi
        # notification jayegi.
        for tx in native:
            receipt = await self.rpc.get_receipt(tx["tx_hash"])
            if receipt is not None and parse_hex_int(receipt.get("status", "0x1")) == 1:
                found.append(tx)

        # BEP20 tokens: Transfer logs, linked addresses par filtered,
        # chhote ranges me; limit error aaye to range aadha karke retry.
        async def logs_range(token_addr, lo, hi):
            try:
                return await self.rpc.get_transfer_logs(
                    token_addr, lo, hi, addresses=sorted(linked))
            except RpcError:
                if lo >= hi:
                    raise
                mid = (lo + hi) // 2
                return (await logs_range(token_addr, lo, mid)
                        + await logs_range(token_addr, mid + 1, hi))

        # Logs best-effort hain: public RPC limit de to poll fail nahi
        # hoga, block-input se pakde gaye transfers phir bhi announce
        # honge. Dono jagah se aaya ek hi transfer ek baar hi jayega.
        seen = {(t["tx_hash"], t["token_symbol"], t["from_addr"],
                 t["to_addr"], t["amount_wei"]) for t in found}
        for symbol, token in TOKENS.items():
            chunk_start = start
            while chunk_start <= end:
                chunk_end = min(end, chunk_start + LOG_CHUNK_BLOCKS - 1)
                try:
                    entries = await logs_range(
                        token["address"], chunk_start, chunk_end)
                except RpcError as exc:
                    log.warning("getLogs fail (%s %s-%s), block-input "
                                "transfers par bharosa: %s",
                                symbol, chunk_start, chunk_end, exc)
                    entries = []
                for entry in entries:
                    parsed = parse_transfer_log(entry, symbol, linked)
                    if not parsed:
                        continue
                    key = (parsed["tx_hash"], parsed["token_symbol"],
                           parsed["from_addr"], parsed["to_addr"],
                           parsed["amount_wei"])
                    if key in seen:
                        continue
                    seen.add(key)
                    found.append(parsed)
                chunk_start = chunk_end + 1

        notifications: list[tuple[list[int], str, str]] = []
        for tx in sorted(found, key=lambda t: (t["block_number"], t["log_index"])):
            if not self.store.insert_observed(tx):
                continue  # already announced before a restart
            if not meets_min_tx_amount(tx["amount_wei"],
                                       symbol=tx["token_symbol"]):
                # 0.01 se kam: DB me save ho gayi (dedupe ke liye), lekin
                # group notification nahi jayegi aur list/total me bhi
                # nahi dikhegi (filter store me hai).
                continue
            group_ids = set()
            for addr in (tx["from_addr"], tx["to_addr"]):
                user = users_by_address.get(addr)
                if user and user.get("group_id"):
                    group_ids.add(user["group_id"])
            if not group_ids and self.default_group_id:
                group_ids.add(self.default_group_id)
            if group_ids:
                notifications.append(
                    (sorted(group_ids),
                     build_notification(tx, users_by_address),
                     tx["tx_hash"]))

        self.store.set_state(LAST_BLOCK_KEY, str(end))
        return notifications

    async def run_forever(self, send, poll_seconds: float = 4.0) -> None:
        """Background loop.

        `send(group_id, html_text, tx_hash)` is an async callable.
        """
        import asyncio

        while True:
            try:
                for group_ids, text, tx_hash in await self.poll_once():
                    for group_id in group_ids:
                        try:
                            await send(group_id, text, tx_hash)
                        except Exception:
                            log.exception("notification bhejne me error (group %s)", group_id)
            except RpcError as exc:
                log.warning("RPC error, agle poll me phir try hoga: %s", exc)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("tracker poll me unexpected error")
            await asyncio.sleep(poll_seconds)
