"""BSC (BEP20) helpers + a small JSON-RPC client.

No web3.py, no paid API keys: plain JSON-RPC over HTTPS to public BSC
endpoints, with automatic fallback to the next endpoint on failure.
"""
from __future__ import annotations

import asyncio
import functools
import itertools
import re
import time
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, localcontext
from typing import Any, Awaitable, Callable, Optional

# ---------------------------------------------------------------- constants

DEFAULT_RPC_URLS = [
    "https://bsc-dataseed.binance.org",
    # bsc-rpc.publicnode aur 1rpc eth_getLogs par bhi kaam karte hain;
    # dataseed/defibit/ninicoin par USDT jaise busy token ke logs
    # "limit exceeded" dete hain (live test 26-27 Dec 2026), isliye
    # fallback me ye zaroori hain. Ankr ab API key mangta hai, isliye
    # list se hataya. 27 Dec ko tracker ke pehle 3 endpoint Render par
    # ek saath timeout ho gaye aur baaki list kabhi try hi nahi hui
    # (max_endpoints=3), isliye list lambi hai aur mare endpoint ko
    # cooldown me side karke baaki se kaam chalta hai (BscRpc dekho).
    "https://bsc-rpc.publicnode.com",
    "https://bsc-dataseed1.binance.org",
    "https://1rpc.io/bnb",
    "https://bsc-dataseed2.binance.org",
    "https://bsc-dataseed1.defibit.io",
    "https://bsc-dataseed1.ninicoin.io",
    "https://bsc.meowrpc.com",
    "https://bsc.publicnode.com",
]

# BEP20 tokens shown by the bot. All use 18 decimals on BSC.
TOKENS = {
    "USDT": {"address": "0x55d398326f99059fF775485246999027B3197955", "decimals": 18},
    "USDC": {"address": "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d", "decimals": 18},
}
NATIVE_SYMBOL = "BNB"
NATIVE_DECIMALS = 18

# Isse kam amount ki transaction bot me kahin show nahi hoti — na group
# notification, na /history, na /calculate, na Previous Transactions.
# Balance par iska koi asar nahi, wo hamesha poora (dust samet) dikhta hai.
MIN_TX_AMOUNT = Decimal("0.01")

# Raj (29 Dec 2026): ye wallet permanent track hota hai — code me
# pakka likha hai, kisi ke /link par nirbhar nahi aur koi command se
# hat-ta nahi. Is par fund AANE par group me warning jati hai
# (tracker.build_watch_warning). Ye linked dosto ki list se alag hai:
# iska paisa /balance, /today, /calculate, /history ke hisaab me
# kabhi nahi gina jata, sirf warning ke liye hai.
PERMANENT_WATCH_ADDRESS = "0x1acAF8C78a55D82DCd5B503b2827F562A388a83F"

# keccak256("Transfer(address,address,uint256)")
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
BALANCE_OF_SELECTOR = "0x70a08231"  # balanceOf(address)

BSCSCAN_TX = "https://bscscan.com/tx/{tx_hash}"
BSCSCAN_ADDRESS = "https://bscscan.com/address/{address}"

# /today ke liye live on-chain history ka free, keyless source.
# BNBScan (bnbscan.com, BscScan se alag service) Etherscan-compatible
# txlist/tokentx deta hai; 27 Dec 2026 live test me bina key ke
# ~0.5 sec me jawab aaya, index chain tip se sirf ~8 block peeche tha
# aur retained history 24 ghante se zyada purani thi. Public RPC par
# 24 ghante ke eth_getLogs scan ki zaroorat nahi padti.
BNBSCAN_API_URL = "https://bnbscan.com/api"

_ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")


class RpcError(Exception):
    """All configured RPC endpoints failed for a call."""


def _row_block(row: dict) -> int:
    try:
        return int(row.get("blockNumber") or 0)
    except (TypeError, ValueError):
        return 0


def describe_exc(exc: BaseException) -> str:
    """Exception ki asal wajah ek line me, log ke liye.

    httpx ke timeout exception ka str() khaali hota hai — 27 Dec ke
    Render logs me isliye har endpoint ke aage wajah blank dikhi aur
    pata hi nahi chala ki timeout hai, 429 hai ya connection toota.
    Ab type ka naam hamesha aata hai, HTTP status mile to wo bhi.
    """
    text = str(exc).strip()
    status = getattr(getattr(exc, "response", None), "status_code", None)
    label = type(exc).__name__
    if status is not None and str(status) not in text:
        label = f"{label} HTTP {status}"
    return f"{label}: {text}" if text else label


class InvalidAddress(ValueError):
    pass


class LiveHistoryError(Exception):
    """Live on-chain history source failed or cannot prove coverage."""

    def __init__(self, message: str, retryable: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable


# ------------------------------------------------------------------- keccak
# Pure-Python Keccak-256 (original Keccak padding, NOT FIPS SHA3) so we can
# do EIP-55 checksum addresses without web3.py / pycryptodome.

_RC = [
    0x0000000000000001, 0x0000000000008082, 0x800000000000808A,
    0x8000000080008000, 0x000000000000808B, 0x0000000080000001,
    0x8000000080008081, 0x8000000000008009, 0x000000000000008A,
    0x0000000000000088, 0x0000000080008009, 0x000000008000000A,
    0x000000008000808B, 0x800000000000008B, 0x8000000000008089,
    0x8000000000008003, 0x8000000000008002, 0x8000000000000080,
    0x000000000000800A, 0x800000008000000A, 0x8000000080008081,
    0x8000000000008080, 0x0000000080000001, 0x8000000080008008,
]
_RHO = [
    [0, 36, 3, 41, 18],
    [1, 44, 10, 45, 2],
    [62, 6, 43, 15, 61],
    [28, 55, 25, 21, 56],
    [27, 20, 39, 8, 14],
]
_MASK = (1 << 64) - 1


def _rotl(x: int, n: int) -> int:
    n %= 64
    return ((x << n) | (x >> (64 - n))) & _MASK if n else x & _MASK


def _keccak_f1600(state: list[int]) -> None:
    for rc in _RC:
        c = [state[x] ^ state[x + 5] ^ state[x + 10] ^ state[x + 15] ^ state[x + 20]
             for x in range(5)]
        d = [c[(x - 1) % 5] ^ _rotl(c[(x + 1) % 5], 1) for x in range(5)]
        for x in range(5):
            for y in range(5):
                state[x + 5 * y] ^= d[x]
        b = [0] * 25
        for x in range(5):
            for y in range(5):
                b[y + 5 * ((2 * x + 3 * y) % 5)] = _rotl(state[x + 5 * y], _RHO[x][y])
        for x in range(5):
            for y in range(5):
                state[x + 5 * y] = (
                    b[x + 5 * y]
                    ^ ((~b[(x + 1) % 5 + 5 * y]) & b[(x + 2) % 5 + 5 * y])
                ) & _MASK
        state[0] ^= rc


def keccak256(data: bytes) -> bytes:
    rate = 136  # bytes, for 256-bit output
    state = [0] * 25
    padded = bytearray(data)
    padded.append(0x01)
    while len(padded) % rate != rate - 1:
        padded.append(0x00)
    padded.append(0x80)
    for off in range(0, len(padded), rate):
        block = padded[off:off + rate]
        for i in range(rate // 8):
            state[i] ^= int.from_bytes(block[i * 8:(i + 1) * 8], "little")
        _keccak_f1600(state)
    out = bytearray()
    while len(out) < 32:
        for i in range(rate // 8):
            out += state[i].to_bytes(8, "little")
        if len(out) < 32:
            _keccak_f1600(state)
    return bytes(out[:32])


# ---------------------------------------------------------------- addresses

@functools.lru_cache(maxsize=8192)
def to_checksum_address(address: str) -> str:
    """Return the EIP-55 checksummed form of a 0x address.

    Cache ke saath: pure-Python keccak har baar ~0.7 ms leta hai aur
    wahi address (dost, token contract) baar-baar aata hai — cache se
    dusri baar muft padta hai."""
    if not _ADDRESS_RE.match(address or ""):
        raise InvalidAddress("The address must be 0x followed by 40 hex characters.")
    lower = address[2:].lower()
    digest = keccak256(lower.encode("ascii")).hex()
    out = ["0x"]
    for ch, h in zip(lower, digest):
        out.append(ch.upper() if ch in "abcdef" and int(h, 16) >= 8 else ch)
    return "".join(out)


def validate_address(address: str) -> str:
    """Validate a BEP20 address and return its checksummed form.

    All-lowercase / all-uppercase addresses are accepted and normalised.
    Mixed-case addresses must carry a valid EIP-55 checksum.
    """
    address = (address or "").strip()
    if not _ADDRESS_RE.match(address):
        raise InvalidAddress(
            "Invalid address. A valid BEP20 address looks like this: "
            "0x followed by 40 characters (0-9, a-f)."
        )
    checksummed = to_checksum_address(address)
    body = address[2:]
    if body != body.lower() and body != body.upper() and address != checksummed:
        raise InvalidAddress(
            "The address checksum does not match — even one wrong "
            "character can send funds to the wrong place. Please copy "
            "the address again and resend it."
        )
    return checksummed


def short_address(address: str) -> str:
    return f"{address[:6]}…{address[-4:]}" if len(address) > 12 else address


def topic_to_address(topic: str) -> str:
    """Indexed address topic (32 bytes) -> checksummed address."""
    return to_checksum_address("0x" + topic[-40:])


# ------------------------------------------------------------------- amounts

def min_tx_amount_raw(decimals: int = 18) -> int:
    """MIN_TX_AMOUNT raw integer units me (jaise 18 decimals par 10**16).

    Decimal se exact hisaab hai, float ki gadbad nahi. Decimals 2 se kam
    hon to ceiling, taaki threshold se chhoti amount kabhi pass na ho.
    """
    scaled = MIN_TX_AMOUNT * (Decimal(10) ** decimals)
    return int(scaled.to_integral_value(rounding=ROUND_CEILING))


def meets_min_tx_amount(amount_raw: int, symbol: Optional[str] = None,
                        decimals: Optional[int] = None) -> bool:
    """True agar transaction dikhane layak hai (>= MIN_TX_AMOUNT)."""
    if decimals is None:
        if symbol == NATIVE_SYMBOL:
            decimals = NATIVE_DECIMALS
        elif symbol in TOKENS:
            decimals = TOKENS[symbol]["decimals"]
        else:
            decimals = 18
    return int(amount_raw) >= min_tx_amount_raw(decimals)


def format_amount(raw: int, decimals: int = 18, max_dp: int = 2) -> str:
    """Format a raw integer amount for display, max 2 decimal places.

    Amount hamesha truncate hoti hai (round-up kabhi nahi), taaki
    balance asal se zyada na dikhe. 0.01 se kam positive amount
    "<0.01" dikhti hai — 0.0000001 jaisi lambi decimal kabhi nahi.
    Ye sirf dikhane ka format hai; andar ka hisaab asal raw amount
    par hi chalta hai.

    >>> format_amount(1500000000000000000)
    '1.5'
    >>> format_amount(502567 * 10 ** 14)
    '50.25'
    >>> format_amount(10 ** 11)
    '<0.01'
    >>> format_amount(0)
    '0'
    """
    if raw == 0:
        return "0"
    # Display par 2 decimal se zyada kabhi nahi, caller kuch bhi mange.
    max_dp = max(0, min(int(max_dp), 2))
    quantum = Decimal(1).scaleb(-max_dp)
    with localcontext() as ctx:
        # Bahut badi amount par default 28-digit precision quantize ko
        # InvalidOperation se gira deti thi.
        ctx.prec = max(50, len(str(abs(raw))) + max_dp + 2)
        value = Decimal(raw) / (Decimal(10) ** decimals)
        truncated = value.quantize(quantum, rounding=ROUND_DOWN)
    if truncated == 0:
        return f"<{quantum.normalize():f}" if raw > 0 else f">-{quantum.normalize():f}"
    text = f"{truncated:,.{max_dp}f}"
    return text.rstrip("0").rstrip(".") if "." in text else text


def parse_hex_int(value: Any) -> int:
    if isinstance(value, int):
        return value
    if value in (None, "", "0x"):
        if value == "0x":
            return 0
        raise RpcError(f"Empty response from RPC: {value!r}")
    return int(value, 16)


# ---------------------------------------------------------------- RPC client

# A transport posts one JSON-RPC payload (dict, or list for a batch
# request) to a URL and returns the decoded JSON.
Transport = Callable[[str, Any], Awaitable[Any]]


class BscRpc:
    """Minimal async BSC JSON-RPC client with endpoint fallback."""

    def __init__(
        self,
        urls: Optional[list[str]] = None,
        transport: Optional[Transport] = None,
        request_timeout: float = 8.0,
    ) -> None:
        self.urls = urls or list(DEFAULT_RPC_URLS)
        self._transport = transport  # None = shared httpx client (neeche)
        self.request_timeout = request_timeout
        self._ids = itertools.count(1)
        self._preferred = 0  # index of last endpoint that worked
        self._client = None  # shared httpx.AsyncClient, lazily created
        # Endpoint cooldown: jo endpoint timeout/429/5xx de, use kuch
        # der side kar do (15 sec, har lagatar fail par dugna, zyada
        # se zyada 120 sec) aur baaki se kaam chalao. Pehle har poll
        # wahi mare 3 endpoint 4-4 sec try karta tha — 12 sec ka poll,
        # notification band, aur rate-limit aur gehra. JSON-RPC error
        # (jaise getLogs "limit exceeded") par cooldown nahi lagta,
        # wo method ki hadd hai, endpoint mara nahi hai.
        self._down_until: dict[int, float] = {}
        self._fail_streak: dict[int, int] = {}
        # Balance ka bahut chhota cache (4 sec): bot sirf 4-6 dosto
        # ke liye hai, isliye /balance ke turant baad /profile ya
        # /housebalance aaye to wahi jawab muft mil jata hai. Purana
        # balance dikhne ka khatra nahi rakha: transaction
        # notification aate hi bot clear_balance_cache() kar deta
        # hai, aur 4 sec se purana cache waise bhi nahi chalta.
        self._balance_cache: dict[str, tuple[float, dict[str, int]]] = {}
        self.balance_cache_ttl = 4.0

    def clear_balance_cache(self) -> None:
        self._balance_cache.clear()

    def _cached_balance(self, address: str) -> Optional[dict[str, int]]:
        hit = self._balance_cache.get(address.lower())
        if hit and time.monotonic() - hit[0] < self.balance_cache_ttl:
            return dict(hit[1])
        return None

    def _store_balance(self, address: str,
                       balances: dict[str, int]) -> dict[str, int]:
        self._balance_cache[address.lower()] = (
            time.monotonic(), dict(balances))
        return balances

    async def _default_transport(self, url: str, payload: Any) -> Any:
        import httpx  # lazy: core logic/tests do not need httpx installed

        if self._client is None:
            # Ek hi client reuse karo: har call par naya TLS handshake
            # balance ko slow karta tha. trust_env=False: a stray
            # HTTP_PROXY in the host env must not break RPC.
            self._client = httpx.AsyncClient(
                timeout=8.0, trust_env=False,
                # keepalive_expiry default sirf 5 sec hai — dost kabhi-
                # kabhi command bhejte hain, tab tak pool thanda ho jata
                # aur har baar naya TLS handshake lagta. 120 sec garam
                # rakho; server band kare to httpx khud naya khol leta hai.
                limits=httpx.Limits(max_connections=20,
                                    max_keepalive_connections=20,
                                    keepalive_expiry=120.0))
        resp = await self._client.post(url, json=payload)
        resp.raise_for_status()
        return resp.json()

    def _send(self, url: str, payload: Any) -> Awaitable[Any]:
        if self._transport is not None:
            return self._transport(url, payload)
        return self._default_transport(url, payload)

    def _mark_down(self, idx: int) -> None:
        streak = self._fail_streak.get(idx, 0) + 1
        self._fail_streak[idx] = streak
        cooldown = min(120.0, 15.0 * (2 ** (streak - 1)))
        self._down_until[idx] = time.monotonic() + cooldown

    def _mark_up(self, idx: int) -> None:
        self._fail_streak.pop(idx, None)
        self._down_until.pop(idx, None)
        self._preferred = idx

    def _endpoint_order(self, max_endpoints: Optional[int]) -> list[int]:
        order = (list(range(self._preferred, len(self.urls)))
                 + list(range(self._preferred)))
        now = time.monotonic()
        healthy = [i for i in order if self._down_until.get(i, 0) <= now]
        if not healthy:
            # Sab cooldown me hain: sirf sabse pehle theek hone wale
            # ko ek probe call karo, saaro ko 3-3 sec mat ghumao.
            return [min(order, key=lambda i: self._down_until.get(i, 0))]
        if max_endpoints is not None:
            healthy = healthy[:max_endpoints]
        return healthy

    async def call(self, method: str, params: list,
                   timeout: Optional[float] = None,
                   max_endpoints: Optional[int] = None) -> Any:
        payload = {
            "jsonrpc": "2.0",
            "id": next(self._ids),
            "method": method,
            "params": params,
        }
        per_endpoint = timeout if timeout is not None else self.request_timeout
        errors: list[str] = []
        for idx in self._endpoint_order(max_endpoints):
            url = self.urls[idx]
            try:
                # wait_for: custom transport bhi hang ho to yahin ruk jaye,
                # har endpoint par zyada se zyada per_endpoint seconds.
                data = await asyncio.wait_for(
                    self._send(url, payload), timeout=per_endpoint)
            except Exception as exc:  # network error, timeout, HTTP error
                # Wajah hamesha likho (timeout ka str khaali hota hai),
                # aur endpoint ko cooldown me dalo taaki agla poll
                # wahi mare endpoint phir na ghumaye.
                errors.append(f"{url}: {describe_exc(exc)}")
                self._mark_down(idx)
                continue
            if not isinstance(data, dict):
                errors.append(f"{url}: bad response {type(data).__name__}")
                self._mark_down(idx)
                continue
            if data.get("error"):
                err = data["error"]
                msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
                # A JSON-RPC error (e.g. log range too large) will fail on
                # every endpoint the same way; still try the next one, then
                # surface the message. Endpoint zinda hai, cooldown nahi.
                errors.append(f"{url}: {msg}")
                continue
            self._mark_up(idx)
            return data.get("result")
        raise RpcError("All BSC RPC endpoints failed. " + " | ".join(errors[-3:]))

    async def warm_up(self) -> None:
        """Pool garam karo (bot shuru hote hi, peeche-peeche): pehle
        command par TLS handshake ka samay na lage. Fail ho to chup —
        asli call par fallback hai hi."""
        try:
            await self.call("eth_blockNumber", [], timeout=3.0,
                            max_endpoints=1)
        except Exception:
            pass

    async def block_number(self, **kw) -> int:
        return parse_hex_int(await self.call("eth_blockNumber", [], **kw))

    async def get_balance(self, address: str, **kw) -> int:
        """Native BNB balance in wei."""
        return parse_hex_int(
            await self.call("eth_getBalance", [address, "latest"], **kw))

    async def token_balance(self, token_address: str, owner: str, **kw) -> int:
        data = BALANCE_OF_SELECTOR + owner[2:].lower().rjust(64, "0")
        result = await self.call(
            "eth_call", [{"to": token_address, "data": data}, "latest"], **kw
        )
        return parse_hex_int(result) if result and result != "0x" else 0

    async def _batch_call(self, requests: list[tuple[str, list]],
                          timeout: float = 3.0,
                          max_endpoints: int = 2,
                          hedge_after: float = 0.8) -> list:
        """Kai JSON-RPC calls ek hi HTTP request (batch) me bhejo.

        Teeno balance ek round-trip me aa jate hain — sabse tez rasta.
        Pehla endpoint atka ho to poora timeout (3 sec) intezaar nahi:
        hedge_after (0.8 sec) par dusra endpoint bhi saath shuru ho
        jata hai, jo pehle sahi jawab de wahi jeet-ta hai, baaki
        cancel. Endpoint turant fail ho to agla usi pal shuru.
        Sab fail hon to RpcError, caller parallel individual calls
        par gir jata hai.
        """
        ids = [next(self._ids) for _ in requests]
        payload = [{"jsonrpc": "2.0", "id": req_id, "method": method,
                    "params": params}
                   for req_id, (method, params) in zip(ids, requests)]
        order = self._endpoint_order(max_endpoints)
        errors: list[str] = []

        async def attempt(idx: int) -> list:
            url = self.urls[idx]
            data = await asyncio.wait_for(
                self._send(url, payload), timeout=timeout)
            if not isinstance(data, list):
                raise RpcError(f"{url}: batch not supported")
            by_id = {item.get("id"): item for item in data
                     if isinstance(item, dict)}
            results = []
            for req_id in ids:
                item = by_id.get(req_id)
                if item is None or item.get("error"):
                    err = (item or {}).get("error")
                    msg = (err.get("message", str(err))
                           if isinstance(err, dict) else str(err))
                    raise RpcError(f"{url}: {msg}")
                results.append(item.get("result"))
            return results

        pending: dict[asyncio.Task, int] = {}
        next_pos = 0

        def start_next() -> None:
            nonlocal next_pos
            if next_pos < len(order):
                idx = order[next_pos]
                next_pos += 1
                pending[asyncio.ensure_future(attempt(idx))] = idx

        start_next()
        try:
            while pending:
                wait = hedge_after if next_pos < len(order) else None
                done, _ = await asyncio.wait(
                    pending, timeout=wait,
                    return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    # Pehla atka hai — dusra endpoint saath lagao.
                    start_next()
                    continue
                for task in done:
                    idx = pending.pop(task)
                    if task.cancelled():
                        continue
                    exc = task.exception()
                    if exc is None:
                        self._mark_up(idx)
                        return task.result()
                    errors.append(describe_exc(exc))
                    if not isinstance(exc, RpcError):
                        # Transport fail (timeout/429): cooldown.
                        # RpcError matlab endpoint zinda hai, batch
                        # ya method ki dikkat hai — side mat karo.
                        self._mark_down(idx)
                if not pending:
                    start_next()
        finally:
            for task in pending:
                task.cancel()
        raise RpcError("Batch RPC failed. " + " | ".join(errors[-3:]))

    @staticmethod
    def _balance_requests(address: str) -> list[tuple[str, list]]:
        requests: list[tuple[str, list]] = [
            ("eth_getBalance", [address, "latest"])]
        for token in TOKENS.values():
            data = BALANCE_OF_SELECTOR + address[2:].lower().rjust(64, "0")
            requests.append(("eth_call",
                             [{"to": token["address"], "data": data},
                              "latest"]))
        return requests

    @staticmethod
    def _parse_balances(results: list) -> dict[str, int]:
        names = [NATIVE_SYMBOL] + list(TOKENS)
        values = [parse_hex_int(results[0])] + [
            parse_hex_int(r) if r and r != "0x" else 0
            for r in results[1:]]
        return dict(zip(names, values))

    async def balances(self, address: str) -> dict[str, int]:
        """BNB + every configured token, as fast as possible.

        Pehle ek batch request (ek round-trip, 3 sec timeout, atke
        endpoint par 0.8 sec me dusra endpoint saath). Batch fail ho
        to teeno calls parallel individual requests me. 4 sec ke
        andar dobara manga jaye to cache se turant.
        """
        cached = self._cached_balance(address)
        if cached is not None:
            return cached
        try:
            results = await self._batch_call(
                self._balance_requests(address))
            return self._store_balance(
                address, self._parse_balances(results))
        except RpcError:
            pass  # neeche parallel individual calls
        kw = {"timeout": 3.0, "max_endpoints": 2}
        coros = [self.get_balance(address, **kw)] + [
            self.token_balance(t["address"], address, **kw)
            for t in TOKENS.values()
        ]
        values = await asyncio.gather(*coros)
        names = [NATIVE_SYMBOL] + list(TOKENS)
        return self._store_balance(address, dict(zip(names, values)))

    async def balances_many(self, addresses: list[str],
                            ) -> list[dict[str, int]]:
        """Kai wallet ke balance EK hi batch request me.

        /housebalance ke liye: 5 dost = 15 calls, lekin HTTP request
        sirf ek — ek round-trip, endpoint par bojh bhi kam. Batch
        fail ho to har wallet ki balances() parallel chalti hai.
        """
        if not addresses:
            return []
        # Cache me jo hai wo muft, baaki ek batch me.
        out: list[Optional[dict[str, int]]] = [
            self._cached_balance(a) for a in addresses]
        missing = [i for i, hit in enumerate(out) if hit is None]
        if not missing:
            return out  # type: ignore[return-value]
        per_wallet = 1 + len(TOKENS)
        requests: list[tuple[str, list]] = []
        for i in missing:
            requests.extend(self._balance_requests(addresses[i]))
        try:
            results = await self._batch_call(requests)
            for pos, i in enumerate(missing):
                out[i] = self._store_balance(
                    addresses[i],
                    self._parse_balances(
                        results[pos * per_wallet:(pos + 1) * per_wallet]))
        except RpcError:
            fetched = await asyncio.gather(
                *(self.balances(addresses[i]) for i in missing))
            for i, balances in zip(missing, fetched):
                out[i] = balances
        return out  # type: ignore[return-value]

    async def get_block(self, number: int, **kw) -> Optional[dict]:
        return await self.call("eth_getBlockByNumber", [hex(number), True],
                               **kw)

    async def get_transfer_logs(
        self, token_address: str, from_block: int, to_block: int,
        addresses: Optional[list[str]] = None, **kw,
    ) -> list[dict]:
        """Transfer logs, linked addresses par topic-filter karke.

        Bina filter ke USDT jaise busy token par public RPC turant
        "limit exceeded" de deta hai (live test me 1 block par bhi).
        Isliye from-topic aur to-topic dono par linked addresses ka
        OR-filter lagta hai, phir dono result merge + dedupe hote hain.
        """
        if addresses is not None and not addresses:
            return []
        queries = []
        if addresses:
            topics = ["0x" + "0" * 24 + a[2:].lower() for a in addresses]
            for i in range(0, len(topics), 50):
                batch = topics[i:i + 50]
                queries.append([TRANSFER_TOPIC, batch])
                queries.append([TRANSFER_TOPIC, None, batch])
        else:
            queries.append([TRANSFER_TOPIC])
        merged: dict[tuple, dict] = {}
        for topics in queries:
            logs = await self.call(
                "eth_getLogs",
                [{
                    "address": token_address,
                    "topics": topics,
                    "fromBlock": hex(from_block),
                    "toBlock": hex(to_block),
                }],
                **kw,
            ) or []
            for entry in logs:
                key = (entry.get("transactionHash"), entry.get("logIndex"))
                merged[key] = entry
        return list(merged.values())

    async def get_receipt(self, tx_hash: str, **kw) -> Optional[dict]:
        return await self.call("eth_getTransactionReceipt", [tx_hash], **kw)


# ---------------------------------------------------------- live history

# Transport for the history client: (url, query params) -> decoded JSON.
HistoryTransport = Callable[[str, dict], Awaitable[Any]]


class BnbScanHistoryClient:
    """Live last-24-hours transfers from BNBScan's keyless index.

    Ye bot ke DB se bilkul nahi padhta: /today dabate hi address ki
    native BNB transactions (txlist) aur USDT/USDC token transfers
    (tokentx, contract filter ke saath) seedha on-chain index se aati
    hain. Teeno feed parallel chalti hain, har feed page-by-page
    (100/page) tab tak jaati hai jab tak 24 ghante ki seema paar na
    ho jaye. Kul wait deadline se bandha hai; API fail, rate-limit ya
    index coverage adhoori ho to LiveHistoryError — aadha hisaab
    chup-chaap kabhi nahi dikhta.
    """

    def __init__(
        self,
        base_url: str = BNBSCAN_API_URL,
        transport: Optional[HistoryTransport] = None,
        request_timeout: float = 8.0,
        # 1000/page live test me chala (27 Dec 2026): busy wallet par
        # page kam lagte hain, aam dost ke wallet par wahi ek page
        # aata hai, payload utna hi rehta hai.
        page_size: int = 1000,
        max_pages: int = 20,
    ) -> None:
        self.base_url = (base_url or BNBSCAN_API_URL).rstrip("/")
        self._transport = transport
        self.request_timeout = request_timeout
        self.page_size = max(1, int(page_size))
        self.max_pages = max(1, int(max_pages))
        self._client = None  # shared httpx.AsyncClient, lazily created
        # Coverage (index ke sabse purane block ka samay) cache:
        # /end par 5 dosto ka scan parallel chalta hai aur sab ek hi
        # block ka samay mangte the — ab ek request, baaki cache se.
        self._coverage_cache: dict[int, tuple[float, int]] = {}
        self._coverage_lock = asyncio.Lock()
        # Ek samay par zyada se zyada 4 BNBScan call: /end par 6 dosto
        # ke scan parallel chalte hain aur har scan 3 feed mangta hai
        # — 18 call ek saath jaane par 503 aaya (27 Dec). Hadd bandhne
        # se call kataar me chalti hain, jawab phir bhi tez aata hai.
        self._send_semaphore = asyncio.Semaphore(4)

    async def _default_transport(self, url: str, params: dict) -> Any:
        import httpx  # lazy, BscRpc ki tarah

        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self.request_timeout, trust_env=False,
                headers={"User-Agent": "telegram-balance-bot/1.0",
                         "Accept": "application/json"},
                limits=httpx.Limits(max_connections=20,
                                    max_keepalive_connections=20,
                                    keepalive_expiry=120.0))
        resp = await self._client.get(url, params=params)
        if resp.status_code == 429 or resp.status_code >= 500:
            raise LiveHistoryError(
                f"BNBScan HTTP {resp.status_code}", retryable=True)
        resp.raise_for_status()
        return resp.json()

    def _send(self, url: str, params: dict) -> Awaitable[Any]:
        if self._transport is not None:
            return self._transport(url, params)
        return self._default_transport(url, params)

    async def _get(self, url: str, params: dict, deadline: float) -> dict:
        """Ek GET, do retry ke saath (network/429/5xx par), deadline
        ke andar. Retry ke beech backoff (0.5 sec, phir 1.5 sec) taaki
        503 dene wale server par turant phir bojh na pade. Jawab
        hamesha dict; warna LiveHistoryError asal wajah ke saath."""
        last_error: Optional[Exception] = None
        for attempt in range(3):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise LiveHistoryError("live history lookup timed out",
                                       retryable=True)
            try:
                async with self._send_semaphore:
                    data = await asyncio.wait_for(
                        self._send(url, params),
                        timeout=min(self.request_timeout, remaining))
            except LiveHistoryError as exc:
                last_error = exc
                if not exc.retryable:
                    raise
            except Exception as exc:  # network, timeout, HTTP, bad JSON
                last_error = LiveHistoryError(describe_exc(exc),
                                              retryable=True)
            else:
                if isinstance(data, dict):
                    return data
                last_error = LiveHistoryError("bad response from BNBScan",
                                              retryable=True)
            if attempt < 2:
                backoff = 0.5 if attempt == 0 else 1.5
                await asyncio.sleep(min(backoff, max(
                    0.0, deadline - time.monotonic())))
        raise last_error or LiveHistoryError("live history lookup failed",
                                             retryable=True)

    @staticmethod
    def _row_timestamp(row: dict) -> int:
        try:
            return int(row.get("timeStamp") or 0)
        except (TypeError, ValueError):
            return 0

    async def _fetch_feed(self, action: str, address: str, since_epoch: int,
                          deadline: float,
                          contract_address: Optional[str] = None,
                          ) -> tuple[list[dict], Optional[int]]:
        """Ek feed (txlist ya tokentx) ke 24h ke andar wale rows.

        Return (rows, indexed_from_block). Page tab tak badhta hai jab
        tak koi row seema se purani na mil jaye ya feed khatam na ho.
        Hadd se zyada page lagein to adhoora hisaab dene ke bajaye
        error — 4-5 dosto ke wallet par itni bheed hoti nahi.
        """
        rows: list[dict] = []
        indexed_from: Optional[int] = None
        for page in range(1, self.max_pages + 1):
            params = {
                "module": "account",
                "action": action,
                "address": address,
                "startblock": 0,
                "endblock": 999999999,
                "page": page,
                "offset": self.page_size,
                "sort": "desc",
            }
            if contract_address:
                params["contractaddress"] = contract_address
            data = await self._get(self.base_url, params, deadline)
            raw_indexed = data.get("indexedFromBlock")
            if isinstance(raw_indexed, int):
                indexed_from = raw_indexed
            result = data.get("result")
            if str(data.get("status")) != "1":
                message = str(data.get("message") or result or "")
                if isinstance(result, list) and not result:
                    return rows, indexed_from  # sach me koi transaction nahi
                retryable = "rate" in message.lower() or \
                    "limit" in message.lower()
                raise LiveHistoryError(
                    f"BNBScan {action} failed: {message or 'unknown error'}",
                    retryable=retryable)
            if not isinstance(result, list):
                raise LiveHistoryError(f"BNBScan {action} bad result",
                                       retryable=True)
            crossed_boundary = False
            for row in result:
                if not isinstance(row, dict):
                    continue
                if self._row_timestamp(row) >= since_epoch:
                    rows.append(row)
                else:
                    crossed_boundary = True
            if crossed_boundary or len(result) < self.page_size:
                return rows, indexed_from
        raise LiveHistoryError(
            "too many transactions in the last 24 hours to settle safely")

    async def warm_up(self) -> None:
        """Pool garam karo bot shuru hote hi — pehle /today par TLS
        handshake na lage. Fail ho to chup."""
        try:
            await asyncio.wait_for(self._send(self.base_url, {}),
                                   timeout=3.0)
        except Exception:
            pass

    async def _indexed_from_epoch(self, block_number: int,
                                  deadline: float) -> int:
        """Index ke sabse purane block ka samay — coverage ka saboot.
        Cache (10 min) + lock ke saath: /end ke parallel scan ek hi
        request karte hain, paanch nahi."""
        cached = self._coverage_cache.get(block_number)
        if cached and time.monotonic() - cached[0] < 600:
            return cached[1]
        async with self._coverage_lock:
            cached = self._coverage_cache.get(block_number)
            if cached and time.monotonic() - cached[0] < 600:
                return cached[1]
            epoch = await self._indexed_from_epoch_live(
                block_number, deadline)
            self._coverage_cache[block_number] = (time.monotonic(), epoch)
            return epoch

    async def _indexed_from_epoch_live(self, block_number: int,
                                       deadline: float) -> int:
        origin = self.base_url[:-len("/api")] \
            if self.base_url.endswith("/api") else self.base_url
        data = await self._get(
            f"{origin}/api/v1/blocks/{block_number}", {}, deadline)
        stamp = ((data.get("block") or {}).get("timestamp") or "")
        try:
            parsed = datetime.fromisoformat(
                str(stamp).replace("Z", "+00:00"))
        except ValueError as exc:
            raise LiveHistoryError(
                "could not verify live history coverage",
                retryable=True) from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp())

    @staticmethod
    def _checksum_or_none(value: Any) -> Optional[str]:
        try:
            return validate_address(str(value or ""))
        except InvalidAddress:
            return None

    async def fetch_transfers(self, address: str, since_epoch: int,
                              timeout: float = 25.0) -> list[dict]:
        """Pichhle 24 ghante ke direct BNB + USDT/USDC transfers, live.

        Har transfer: {tx_hash, token_symbol, from_addr, to_addr,
        amount_wei, timestamp}. 0.01 se kam aur failed native
        transaction ginna nahi. Index 24 ghante cover na kare to
        error, taaki galat net kabhi na dikhe.
        """
        address = validate_address(address)
        deadline = time.monotonic() + max(1.0, float(timeout))
        feeds = await asyncio.gather(
            self._fetch_feed("txlist", address, since_epoch, deadline),
            *(self._fetch_feed("tokentx", address, since_epoch, deadline,
                               contract_address=token["address"])
              for token in TOKENS.values()),
        )
        indexed_blocks = [block for _, block in feeds if block is not None]
        if not indexed_blocks:
            raise LiveHistoryError(
                "could not verify live history coverage", retryable=True)
        indexed_from_epoch = await self._indexed_from_epoch(
            min(indexed_blocks), deadline)
        if indexed_from_epoch > since_epoch:
            raise LiveHistoryError(
                "live history source does not cover the full 24 hours yet",
                retryable=True)

        transfers: list[dict] = []
        native_rows = feeds[0][0]
        for row in native_rows:
            # Failed native transaction ka paisa gaya hi nahi.
            if str(row.get("isError") or "0") == "1" or \
                    str(row.get("txreceipt_status") or "") == "0":
                continue
            from_addr = self._checksum_or_none(row.get("from"))
            to_addr = self._checksum_or_none(row.get("to"))
            try:
                amount = int(row.get("value") or 0)
            except (TypeError, ValueError):
                continue
            if not from_addr or not to_addr or \
                    not meets_min_tx_amount(amount, symbol=NATIVE_SYMBOL):
                continue
            transfers.append({
                "tx_hash": row.get("hash") or "",
                # Tracker backfill ke liye: block/kind/log_index
                # block-scan wale record jaisi hi rakhi hai taaki
                # dedupe dono raste par ek jaisa lage.
                "log_index": -1,
                "kind": "native",
                "block_number": _row_block(row),
                "token_symbol": NATIVE_SYMBOL,
                "from_addr": from_addr,
                "to_addr": to_addr,
                "amount_wei": amount,
                "timestamp": self._row_timestamp(row),
            })
        for (symbol, token), (rows, _) in zip(TOKENS.items(), feeds[1:]):
            for row in rows:
                contract = str(row.get("contractAddress") or "").lower()
                if contract != token["address"].lower():
                    continue  # filter ke bawjood dusra token aa jaye to nahi
                from_addr = self._checksum_or_none(row.get("from"))
                to_addr = self._checksum_or_none(row.get("to"))
                try:
                    amount = int(row.get("value") or 0)
                except (TypeError, ValueError):
                    continue
                if not from_addr or not to_addr or \
                        not meets_min_tx_amount(amount, symbol=symbol):
                    continue
                transfers.append({
                    "tx_hash": row.get("hash") or "",
                    "log_index": -2,
                    "kind": "token",
                    "block_number": _row_block(row),
                    "token_symbol": symbol,
                    "from_addr": from_addr,
                    "to_addr": to_addr,
                    "amount_wei": amount,
                    "timestamp": self._row_timestamp(row),
                })
        transfers.sort(key=lambda tx: tx["timestamp"])
        return transfers

    async def _latest_incoming_feed(
            self, action: str, address: str, deadline: float,
            symbol: str, contract_address: Optional[str] = None,
    ) -> Optional[dict]:
        """Ek feed ki sabse haal ki incoming (>= 0.01) transaction.

        Page nayi-se-purani kram me aate hain, isliye pehli milne
        wali incoming hi us feed ki sabse haal ki hai. Outgoing ya
        dust wali row par aage badho; feed khatam ho jaye to None.
        """
        for page in range(1, self.max_pages + 1):
            params = {
                "module": "account",
                "action": action,
                "address": address,
                "startblock": 0,
                "endblock": 999999999,
                "page": page,
                "offset": self.page_size,
                "sort": "desc",
            }
            if contract_address:
                params["contractaddress"] = contract_address
            data = await self._get(self.base_url, params, deadline)
            result = data.get("result")
            if str(data.get("status")) != "1":
                message = str(data.get("message") or result or "")
                if isinstance(result, list) and not result:
                    return None  # sach me koi transaction nahi
                retryable = "rate" in message.lower() or \
                    "limit" in message.lower()
                raise LiveHistoryError(
                    f"BNBScan {action} failed: {message or 'unknown error'}",
                    retryable=retryable)
            if not isinstance(result, list):
                raise LiveHistoryError(f"BNBScan {action} bad result",
                                       retryable=True)
            for row in result:
                if not isinstance(row, dict):
                    continue
                if contract_address:
                    contract = str(
                        row.get("contractAddress") or "").lower()
                    if contract != contract_address.lower():
                        continue
                if action == "txlist" and (
                        str(row.get("isError") or "0") == "1"
                        or str(row.get("txreceipt_status") or "") == "0"):
                    continue  # failed: paisa aaya hi nahi
                from_addr = self._checksum_or_none(row.get("from"))
                to_addr = self._checksum_or_none(row.get("to"))
                try:
                    amount = int(row.get("value") or 0)
                except (TypeError, ValueError):
                    continue
                if (not from_addr or to_addr != address
                        or from_addr == address
                        or not meets_min_tx_amount(amount, symbol=symbol)):
                    continue  # outgoing / dust / khud ko bheji — nahi
                return {
                    "tx_hash": row.get("hash") or "",
                    "log_index": -1 if action == "txlist" else -2,
                    "kind": "native" if action == "txlist" else "token",
                    "block_number": _row_block(row),
                    "token_symbol": symbol,
                    "from_addr": from_addr,
                    "to_addr": to_addr,
                    "amount_wei": amount,
                    "timestamp": self._row_timestamp(row),
                }
            if len(result) < self.page_size:
                return None  # feed khatam, incoming mili hi nahi
        return None

    async def fetch_latest_incoming(
            self, address: str, timeout: float = 25.0) -> Optional[dict]:
        """Wallet ki sabse haal ki incoming BNB/USDT/USDC transaction
        (>= 0.01), seedha on-chain index se — chahe kitni bhi purani
        ho. Permanent watch wallet ke liye hai: update deploy hote
        hi last transaction ki warning ek baar jati hai, phir sirf
        nayi aane wali par. Koi incoming kabhi hui hi na ho to None.
        Teeno feed parallel; API fail ho to LiveHistoryError, taaki
        bulane wala dobara try kare, chup-chaap chhod na de."""
        address = validate_address(address)
        deadline = time.monotonic() + max(1.0, float(timeout))
        candidates = await asyncio.gather(
            self._latest_incoming_feed(
                "txlist", address, deadline, NATIVE_SYMBOL),
            *(self._latest_incoming_feed(
                "tokentx", address, deadline, symbol,
                contract_address=token["address"])
              for symbol, token in TOKENS.items()),
        )
        found = [tx for tx in candidates if tx is not None]
        if not found:
            return None
        return max(found, key=lambda tx: (tx["timestamp"],
                                          tx["block_number"]))
