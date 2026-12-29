"""Block polling + transfer matching + notification formatting.

Watches every linked address:
  * native BNB transfers (from full block transactions)
  * BEP20 USDT / USDC Transfer logs (eth_getLogs)

A transfer between two linked addresses is announced with both usernames,
e.g. "@abc sent 50 USDT to @def".

Saath me ek permanent watch wallet bhi track hota hai
(bsc.PERMANENT_WATCH_ADDRESS, code me pakka): us par fund AANE par
group me warning jati hai. Wo linked list se alag hai — uska paisa
kisi hisaab me nahi gina jata, aur outgoing par kuch nahi jata.
"""
from __future__ import annotations

import asyncio
import html
import logging
import time
from typing import Optional

from bsc import (
    NATIVE_DECIMALS,
    NATIVE_SYMBOL,
    PERMANENT_WATCH_ADDRESS,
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
# Isse bada antar (block me) ho jaye — tracker fail raha, Render soya,
# redeploy hua — to block-by-block RPC scan ke bajaye BNBScan se
# backfill hota hai, taaki miss hui transaction bhi aa jaye aur
# public RPC par hazaaro full-block ki baadh bhi na aaye.
BACKFILL_GAP_BLOCKS = 240
# BNBScan index chain tip se kuch block peeche rehta hai, isliye
# backfill aakhri itne block chhod deta hai; wo agle aam poll me
# RPC se scan hote hain, kuch miss nahi hota.
BACKFILL_TAIL_BLOCKS = 60
# Transfer-log scan kitni der me ek baar: direct transfer block
# input se turant pakda jata hai, logs sirf router/swap ke andar
# wale transfer ke liye hain. Har poll logs mangne se public RPC
# par bojh chaar guna ho gaya tha (27 Dec rate-limit), isliye logs
# ab jama karke itni der me ek baar aate hain.
LOGS_INTERVAL_SECONDS = 20.0
# Permanent watch wallet (bsc.PERMANENT_WATCH_ADDRESS): update deploy
# hote hi uski LAST incoming transaction ki warning ek baar group me
# jati hai, phir sirf nayi aane wali par. Ye state key us ek-baar
# wali check ka nishan hai — DB me rehta hai, isliye redeploy par
# wahi purani warning dobara nahi jati.
WATCH_INITIALIZED_KEY = \
    "permanent_watch_initialized:" + PERMANENT_WATCH_ADDRESS.lower()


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
    # Dust amount "<0.01" escape bina HTML parse tod deta hai.
    money = f"{html.escape(amount)} {html.escape(tx['token_symbol'])}"
    # Raj (27 Dec): poori ek line bold, group me turant dikhe.
    return f"<b>{party_name(sender)} sent {money} to {party_name(receiver)}</b>"


def build_watch_warning(tx: dict) -> str:
    """Permanent watch wallet par fund aane ki warning (HTML).

    Raj ki di hui line, amount badal ke, warning emoji ke saath:
      ⚠️ rusty bhadwe ne stake me 10$ dale ⚠️
    USDT/USDC par $ wala roop, BNB aaye to amount ke saath BNB.
    Amount 2 decimal tak (format_amount kaat ke deta hai)."""
    decimals = NATIVE_DECIMALS if tx["kind"] == "native" \
        else TOKENS[tx["token_symbol"]]["decimals"]
    amount = html.escape(format_amount(int(tx["amount_wei"]), decimals))
    if tx["token_symbol"] == NATIVE_SYMBOL:
        money = f"{amount} BNB"
    else:
        money = f"{amount}$"
    return f"⚠️ <b>rusty bhadwe ne stake me {money} dale</b> ⚠️"


def native_transfers(block: dict, linked: set[str]) -> list[dict]:
    out = []
    number = parse_hex_int(block["number"])
    # Speed: pehle lowercase se milao, checksum (pure-Python keccak,
    # ~0.7 ms har address) sirf linked match par karo. Pehle har
    # block ki har transaction par 2 checksum hote the — 450 tx ke
    # block par ~550 ms CPU, event loop atka rehta tha.
    linked_lower = {a.lower() for a in linked}
    for tx in block.get("transactions") or []:
        if not tx.get("to"):  # contract creation
            continue
        value = parse_hex_int(tx.get("value", "0x0"))
        if value <= 0:
            continue
        if (tx["from"].lower() not in linked_lower
                and tx["to"].lower() not in linked_lower):
            continue
        from_addr = to_checksum_address(tx["from"])
        to_addr = to_checksum_address(tx["to"])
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
    linked_lower = {a.lower() for a in linked}
    for tx in block.get("transactions") or []:
        symbol = _TOKEN_BY_ADDRESS.get((tx.get("to") or "").lower())
        if not symbol:
            continue
        data = (tx.get("input") or "0x").lower()
        try:
            if data.startswith(TRANSFER_SELECTOR) and len(data) >= 138:
                from_lower = tx["from"].lower()
                to_lower = "0x" + data[34:74]
                amount = int(data[74:138], 16)
            elif data.startswith(TRANSFER_FROM_SELECTOR) and len(data) >= 202:
                from_lower = "0x" + data[34:74]
                to_lower = "0x" + data[98:138]
                amount = int(data[138:202], 16)
            else:
                continue
        except (ValueError, KeyError):
            continue
        # Checksum sirf linked match par (upar native wala kaaran).
        if amount <= 0 or (from_lower not in linked_lower
                           and to_lower not in linked_lower):
            continue
        from_addr = to_checksum_address(from_lower)
        to_addr = to_checksum_address(to_lower)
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
    linked_lower = {a.lower() for a in linked}
    if ("0x" + topics[1][-40:].lower() not in linked_lower
            and "0x" + topics[2][-40:].lower() not in linked_lower):
        return None
    from_addr = topic_to_address(topics[1])
    to_addr = topic_to_address(topics[2])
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
    # confirmations=1: bot 4-6 dosto ke liye hai, notification turant
    # chahiye. BSC par 1 block ke baad reorg na ke barabar hota hai.
    def __init__(self, rpc: BscRpc, store: Store, confirmations: int = 1,
                 default_group_id: Optional[int] = None,
                 history=None,
                 logs_interval: float = LOGS_INTERVAL_SECONDS,
                 backfill_gap_blocks: int = BACKFILL_GAP_BLOCKS) -> None:
        self.rpc = rpc
        self.store = store
        self.confirmations = confirmations
        self.default_group_id = default_group_id
        # BNBScan history client (bot.py se wahi jo /today use karta
        # hai): bada antar padne par miss hui transaction backfill
        # karne ke liye. None ho to sirf RPC chunk catch-up chalta hai.
        self.history = history
        self.logs_interval = logs_interval
        self.backfill_gap_blocks = backfill_gap_blocks
        self._last_logs_at = 0.0
        self._pending_logs_from: Optional[int] = None
        # Deploy-wali last-transaction warning ki koshish kab dobara
        # ho: BNBScan fail ho to har poll (3 sec) par phir mangne se
        # 503 aur gehra hoga, isliye fail par ek minute rukte hain.
        self._watch_init_next_at = 0.0

    def _watch_group_ids(self, users) -> list[int]:
        """Warning kis group me jaye: wahi group jahan baaki
        transaction notification jati hain — linked dosto ke group,
        warna GROUP_ID wala default group."""
        group_ids = {u["group_id"] for u in users if u.get("group_id")}
        if not group_ids and self.default_group_id:
            group_ids.add(self.default_group_id)
        return sorted(group_ids)

    def _notifications(self, found: list[dict],
                       users_by_address: dict) -> list[tuple[list[int], str, str]]:
        """Mile hue transfer DB me dalo, naye walon ki notification
        purani-se-nayi kram me banao. Dedupe hash+token+address+amount
        par hai (store.has_observed), isliye backfill se aaya wahi
        transfer jo pehle bhej diya gaya tha dobara nahi jayega."""
        notifications: list[tuple[list[int], str, str]] = []
        for tx in sorted(found, key=lambda t: (t["block_number"],
                                               t["log_index"])):
            if PERMANENT_WATCH_ADDRESS in (tx["from_addr"],
                                           tx["to_addr"]):
                # Permanent watch wallet: hisaab me kabhi nahi gina
                # jata, isliye observed_txs me dala hi nahi jata.
                # Sirf fund AANE par warning, outgoing/dust par chup.
                # Nishan DB me hai (claim_watch_warning), isliye
                # dohri warning kabhi nahi — chahe wahi transfer
                # block-scan, log, backfill ya deploy-wali
                # last-transaction check se aaye.
                if (tx["to_addr"] == PERMANENT_WATCH_ADDRESS
                        and tx["from_addr"] != PERMANENT_WATCH_ADDRESS
                        and meets_min_tx_amount(
                            tx["amount_wei"], symbol=tx["token_symbol"])):
                    group_ids = self._watch_group_ids(
                        users_by_address.values())
                    if group_ids and self.store.claim_watch_warning(tx):
                        notifications.append(
                            (group_ids, build_watch_warning(tx),
                             tx["tx_hash"]))
                continue
            if self.store.has_observed(tx):
                continue  # pehle bhej di gayi hai, dohri nahi
            if not self.store.insert_observed(tx):
                continue
            if not meets_min_tx_amount(tx["amount_wei"],
                                       symbol=tx["token_symbol"]):
                # 0.01 se kam: DB me save ho gayi (dedupe ke liye),
                # lekin group notification nahi jayegi.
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
        return notifications

    async def _backfill(self, start: int, target: int,
                        users: list[dict]) -> Optional[list]:
        """Bada antar: miss hui transaction BNBScan se le aao.

        Cursor yahin se aage badhta hai aur sirf safal backfill ke
        baad — fail ho to None, cursor wahi rehta hai aur aam RPC
        chunk catch-up usi antar ko tukdo me scan karta hai, kuch
        miss nahi hota. Aakhri BACKFILL_TAIL_BLOCKS chhod diye jate
        hain kyunki BNBScan index tip se peeche rehta hai; wo agle
        poll me RPC se aate hain.
        """
        if self.history is None:
            return None
        end = target - BACKFILL_TAIL_BLOCKS
        if end < start:
            return None
        # Shuru ka samay andaze se: BSC block ~0.45 sec ka hai, 1 sec
        # per block ka andaza seema ko purana rakhta hai, aur asal
        # katai block number se hoti hai isliye zyada purana lene se
        # galat transfer nahi aata, sirf kuch extra row aati hai.
        since_epoch = int(time.time()) - (target - start + 120)
        users_by_address = {u["address"]: u for u in users}
        found: dict[tuple, dict] = {}
        try:
            # Ek-ek karke, halki der ke saath: 6 dosto ke 18 feed ek
            # saath mangne par BNBScan 503 deta hai. Permanent watch
            # wallet bhi isi list me hai taaki band rehne ke dauran
            # aaya fund bhi warning ke saath backfill ho jaye.
            addresses = [u["address"] for u in users]
            if PERMANENT_WATCH_ADDRESS not in addresses:
                addresses.append(PERMANENT_WATCH_ADDRESS)
            for address in addresses:
                transfers = await self.history.fetch_transfers(
                    address, since_epoch, timeout=45.0)
                for tx in transfers:
                    if not (start <= tx.get("block_number", 0) <= end):
                        continue
                    if (tx["from_addr"] not in users_by_address
                            and tx["to_addr"] not in users_by_address
                            and PERMANENT_WATCH_ADDRESS not in
                            (tx["from_addr"], tx["to_addr"])):
                        continue
                    key = (tx["tx_hash"], tx["token_symbol"],
                           tx["from_addr"], tx["to_addr"],
                           tx["amount_wei"])
                    found[key] = tx
                await asyncio.sleep(0.3)
        except Exception as exc:
            log.warning("BNBScan backfill fail (%s), RPC chunk "
                        "catch-up chalega, cursor wahi hai: %s",
                        type(exc).__name__, exc)
            return None
        notifications = self._notifications(list(found.values()),
                                            users_by_address)
        # Backfill safal: cursor pakka save karo (commit ke saath),
        # taaki restart par yahi antar dobara na scan ho.
        self.store.set_state(LAST_BLOCK_KEY, str(end), commit=True)
        if self._pending_logs_from is not None \
                and self._pending_logs_from <= end:
            self._pending_logs_from = end + 1
        log.info("Backfill ho gaya: block %s-%s, %s miss notification.",
                 start, end, len(notifications))
        return notifications

    async def _initial_watch_warning(self) -> list:
        """Update deploy hote hi permanent watch wallet ki LAST
        incoming transaction ki warning ek baar group me bhejo.

        Nishan DB me hai (WATCH_INITIALIZED_KEY + claim_watch_warning),
        isliye redeploy dobara ho to wahi purani warning phir se
        nahi jati. BNBScan fail ho to nishan nahi lagta aur ek
        minute ruk ke dobara koshish hoti hai — warning miss nahi
        hoti, server par baadh bhi nahi aati. Group hi pata na ho
        to bhi nishan nahi lagta; group milte hi warning jayegi."""
        if self.history is None or not hasattr(
                self.history, "fetch_latest_incoming"):
            return []
        if self.store.get_state(WATCH_INITIALIZED_KEY):
            return []
        if time.monotonic() < self._watch_init_next_at:
            return []
        group_ids = self._watch_group_ids(self.store.all_users())
        if not group_ids:
            return []
        try:
            tx = await self.history.fetch_latest_incoming(
                PERMANENT_WATCH_ADDRESS, timeout=25.0)
        except Exception as exc:
            self._watch_init_next_at = time.monotonic() + 60.0
            log.warning(
                "Permanent watch ki last transaction nahi mili (%s), "
                "ek minute ruk ke phir koshish hogi: %s",
                type(exc).__name__, exc)
            return []
        # Check ho gaya: nishan pakka lagao, chahe warning gayi ho,
        # pehle ja chuki ho, ya incoming kabhi hui hi na ho.
        self.store.set_state(
            WATCH_INITIALIZED_KEY,
            tx["tx_hash"] if tx else "none", commit=True)
        if tx is None or not self.store.claim_watch_warning(tx):
            return []
        log.info("Permanent watch: last transaction ki warning "
                 "group me ja rahi hai (%s %s).",
                 tx["amount_wei"], tx["token_symbol"])
        return [(group_ids, build_watch_warning(tx), tx["tx_hash"])]

    async def poll_once(self) -> list[tuple[list[int], str, str]]:
        """Ek poll: naye block ki notification + (sirf pehle deploy
        par) permanent watch wallet ki last transaction ki warning.

        Aam poll pehle chalta hai: usi dauran aayi nayi incoming
        transaction ki warning wahi se claim ho jati hai, isliye
        last-transaction check use dobara nahi bhejti. Aam poll
        fail ho to warning ki koshish hi nahi hoti, agle poll me
        phir hogi — kuch miss nahi hota."""
        notifications = await self._poll_once()
        notifications.extend(await self._initial_watch_warning())
        return notifications

    async def _poll_once(self) -> list[tuple[list[int], str, str]]:
        """Process new blocks once.

        Returns [(group_ids, message_html, tx_hash), ...] for the bot to
        send (tx_hash "View Transaction" button ke liye hai).
        Only brand-new transfers are returned (dedup lives in the DB), so a
        restart never re-announces an old transaction.
        """
        users = self.store.all_users()
        # Koi linked dost na ho tab bhi permanent watch wallet track
        # hota rehta hai — wo kisi ke /link par nirbhar nahi hai.

        # timeout 3 sec, endpoint ki koi hadd nahi: mare endpoint
        # cooldown me side rehte hain, baaki list se jawab aata hai.
        # Pehle max_endpoints=3 tha — pehle 3 mare to tracker hamesha
        # ke liye band, baaki endpoint kabhi try hi nahi hue.
        # Fail ho to cursor aage NAHI badhta, isliye theek hote hi
        # beech ke saare block scan hokar miss notification aati hai.
        latest = await self.rpc.block_number(timeout=3.0)
        target = latest - self.confirmations
        saved = self.store.get_state(LAST_BLOCK_KEY)
        if saved is None:
            # First run: start from now, do not announce history.
            self.store.set_state(LAST_BLOCK_KEY, str(target), commit=False)
            return []
        start = int(saved) + 1
        if start > target:
            return []
        if target - start + 1 > self.backfill_gap_blocks:
            backfilled = await self._backfill(start, target, users)
            if backfilled is not None:
                return backfilled
            # Backfill na ho paya to neeche wala RPC chunk catch-up
            # usi antar ko 60-60 block karke scan karega.
        end = min(target, start + MAX_BLOCKS_PER_POLL - 1)

        users_by_address = {u["address"]: u for u in users}
        # Scan linked dosto ke saath permanent watch wallet ka bhi:
        # ek address aur judne se RPC bojh na ke barabar badhta hai
        # (wahi block, wahi log call, bas topic filter me ek aur).
        linked = set(users_by_address) | {PERMANENT_WATCH_ADDRESS}
        found: list[dict] = []

        # Native BNB: full blocks, halka parallel. Semaphore 4 hai,
        # 10 nahi: har full block ~250 KB ka hota hai aur 10 ek saath
        # mangne se public RPC rate-limit mar deta hai (27 Dec).
        semaphore = asyncio.Semaphore(4)

        async def fetch_block(number):
            async with semaphore:
                return await self.rpc.get_block(number, timeout=3.0)

        blocks = await asyncio.gather(
            *(fetch_block(n) for n in range(start, end + 1)))
        native = []
        for block in blocks:
            if block:
                native.extend(native_transfers(block, linked))
                native.extend(token_transfers_from_block(block, linked))
        # Failed (reverted) transaction me value transfer nahi hota —
        # receipt status check karke hi announce karo, warna jhoothi
        # notification jayegi. Receipts parallel, ek ke baad ek nahi.
        if native:
            receipts = await asyncio.gather(*(
                self.rpc.get_receipt(tx["tx_hash"], timeout=3.0)
                for tx in native))
            for tx, receipt in zip(native, receipts):
                if receipt is not None and parse_hex_int(
                        receipt.get("status", "0x1")) == 1:
                    found.append(tx)

        # BEP20 tokens: Transfer logs, linked addresses par filtered,
        # chhote ranges me; limit error aaye to range aadha karke retry.
        async def logs_range(token_addr, lo, hi):
            try:
                return await self.rpc.get_transfer_logs(
                    token_addr, lo, hi, addresses=sorted(linked),
                    timeout=3.0)
            except RpcError as exc:
                # Range aadha sirf tab karo jab dikkat range ki ho.
                # "limit exceeded" par aadha karne se call dugni hoti
                # jati thi aur rate-limit aur gehra hota tha.
                msg = str(exc).lower()
                if lo >= hi or not any(k in msg for k in
                                       ("range", "too many", "size")):
                    raise
                mid = (lo + hi) // 2
                left, right = await asyncio.gather(
                    logs_range(token_addr, lo, mid),
                    logs_range(token_addr, mid + 1, hi))
                return left + right

        # Logs best-effort hain: public RPC limit de to poll fail nahi
        # hoga, block-input se pakde gaye transfers phir bhi announce
        # honge. Dono jagah se aaya ek hi transfer ek baar hi jayega.
        seen = {(t["tx_hash"], t["token_symbol"], t["from_addr"],
                 t["to_addr"], t["amount_wei"]) for t in found}
        # Logs jama karke logs_interval me ek baar: direct transfer
        # block input se isi poll me aa gaya hai, logs sirf andar
        # wale (router/swap) transfer ke liye hain. Pending range
        # yaad rehta hai, isliye koi block log-scan se chhootta nahi.
        if self._pending_logs_from is None:
            self._pending_logs_from = start
        log_jobs = []
        now = time.monotonic()
        if now - self._last_logs_at >= self.logs_interval:
            self._last_logs_at = now
            logs_from = min(self._pending_logs_from, start)
            for symbol, token in TOKENS.items():
                chunk_start = logs_from
                while chunk_start <= end:
                    chunk_end = min(end, chunk_start + LOG_CHUNK_BLOCKS - 1)
                    log_jobs.append((symbol, token["address"],
                                     chunk_start, chunk_end))
                    chunk_start = chunk_end + 1
        async def run_log_job(symbol, token_addr, lo, hi):
            try:
                return symbol, await logs_range(token_addr, lo, hi), True
            except RpcError as exc:
                log.warning("getLogs fail (%s %s-%s), block-input "
                            "transfers par bharosa: %s",
                            symbol, lo, hi, exc)
                return symbol, [], False

        log_results = await asyncio.gather(
            *(run_log_job(*job) for job in log_jobs))
        if log_jobs:
            if all(ok for _, _, ok in log_results):
                self._pending_logs_from = end + 1
            else:
                # Fail wala hissa agle logs round me phir try hoga,
                # lekin range bina hadd nahi badhegi (dedupe dohri
                # notification rokta hai).
                self._pending_logs_from = max(
                    min(self._pending_logs_from, start), end - 199)
        for symbol, entries, _ok in log_results:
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

        notifications = self._notifications(found, users_by_address)

        # Cursor commit ke bina: crash ho to block dobara process
        # hoga, lekin dedupe DB me hai isliye notification dobara
        # nahi jayegi. Har poll par Postgres commit ka round-trip bacha.
        self.store.set_state(LAST_BLOCK_KEY, str(end), commit=False)
        return notifications

    @staticmethod
    def _backoff_seconds(poll_seconds: float, failures: int) -> float:
        """Lagatar fail par ruk-ruk ke try: 3, 6, 12, 24, 48, phir
        60 sec par ruk jao. Turant phir try karne se rate-limit aur
        gehra hota hai; cursor fail par aage nahi badhta, isliye
        der se try karne par bhi koi transaction miss nahi hoti."""
        return min(60.0, poll_seconds * (2 ** max(0, failures - 1)))

    async def run_forever(self, send, poll_seconds: float = 3.0) -> None:
        """Background loop.

        `send(group_id, html_text, tx_hash)` is an async callable.
        Poll 3 sec ka hai: notification kuch second me aa jati hai
        aur public RPC par bojh bhi halka rehta hai (1.5 sec wale
        poll + har poll logs ne 27 Dec ko rate-limit mar diya tha).
        Fail hone par backoff lagta hai. Miss hui notification
        purani-se-nayi kram me aati hain; bahut saari hon to halki
        der ke saath ek-ek karke, group me baadh nahi aati.
        """
        failures = 0
        while True:
            started = time.monotonic()
            try:
                notifications = await self.poll_once()
                failures = 0
                sends = [(group_id, text, tx_hash)
                         for group_ids, text, tx_hash in notifications
                         for group_id in group_ids]
                if len(sends) > 5:
                    for group_id, text, tx_hash in sends:
                        try:
                            await send(group_id, text, tx_hash)
                        except Exception:
                            log.exception(
                                "notification bhejne me error")
                        await asyncio.sleep(0.35)
                elif sends:
                    results = await asyncio.gather(
                        *(send(g, t, h) for g, t, h in sends),
                        return_exceptions=True)
                    for result in results:
                        if isinstance(result, Exception):
                            log.exception(
                                "notification bhejne me error",
                                exc_info=result)
            except RpcError as exc:
                failures += 1
                wait = self._backoff_seconds(poll_seconds, failures)
                log.warning(
                    "RPC error (lagatar %s baar), %.0f sec ruk ke phir "
                    "try hoga, cursor wahi hai isliye kuch miss nahi "
                    "hoga: %s", failures, wait, exc)
                await asyncio.sleep(wait)
                continue
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("tracker poll me unexpected error")
            elapsed = time.monotonic() - started
            await asyncio.sleep(max(0.3, poll_seconds - elapsed))
