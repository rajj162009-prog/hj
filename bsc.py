"""BSC (BEP20) helpers + a small JSON-RPC client.

No web3.py, no paid API keys: plain JSON-RPC over HTTPS to public BSC
endpoints, with automatic fallback to the next endpoint on failure.
"""
from __future__ import annotations

import asyncio
import itertools
import re
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, localcontext
from typing import Any, Awaitable, Callable, Optional

# ---------------------------------------------------------------- constants

DEFAULT_RPC_URLS = [
    "https://bsc-dataseed.binance.org",
    # 1rpc eth_getLogs par kaam karta hai; dataseed/defibit/ninicoin par
    # USDT jaise busy token ke logs "limit exceeded" dete hain (live test
    # 26 Dec 2026), isliye fallback me ye zaroori hai. Ankr ab API key
    # mangta hai, isliye list se hataya.
    "https://1rpc.io/bnb",
    "https://bsc-dataseed1.defibit.io",
    "https://bsc-dataseed1.ninicoin.io",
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

# keccak256("Transfer(address,address,uint256)")
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
BALANCE_OF_SELECTOR = "0x70a08231"  # balanceOf(address)

BSCSCAN_TX = "https://bscscan.com/tx/{tx_hash}"
BSCSCAN_ADDRESS = "https://bscscan.com/address/{address}"

_ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")


class RpcError(Exception):
    """All configured RPC endpoints failed for a call."""


class InvalidAddress(ValueError):
    pass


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

def to_checksum_address(address: str) -> str:
    """Return the EIP-55 checksummed form of a 0x address."""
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

    async def _default_transport(self, url: str, payload: Any) -> Any:
        import httpx  # lazy: core logic/tests do not need httpx installed

        if self._client is None:
            # Ek hi client reuse karo: har call par naya TLS handshake
            # balance ko slow karta tha. trust_env=False: a stray
            # HTTP_PROXY in the host env must not break RPC.
            self._client = httpx.AsyncClient(
                timeout=8.0, trust_env=False,
                limits=httpx.Limits(max_connections=20,
                                    max_keepalive_connections=10))
        resp = await self._client.post(url, json=payload)
        resp.raise_for_status()
        return resp.json()

    def _send(self, url: str, payload: Any) -> Awaitable[Any]:
        if self._transport is not None:
            return self._transport(url, payload)
        return self._default_transport(url, payload)

    def _endpoint_order(self, max_endpoints: Optional[int]) -> list[int]:
        order = (list(range(self._preferred, len(self.urls)))
                 + list(range(self._preferred)))
        if max_endpoints is not None:
            order = order[:max_endpoints]
        return order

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
                errors.append(f"{url}: {exc}")
                continue
            if not isinstance(data, dict):
                errors.append(f"{url}: bad response")
                continue
            if data.get("error"):
                err = data["error"]
                msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
                # A JSON-RPC error (e.g. log range too large) will fail on
                # every endpoint the same way; still try the next one, then
                # surface the message.
                errors.append(f"{url}: {msg}")
                continue
            self._preferred = idx
            return data.get("result")
        raise RpcError("All BSC RPC endpoints failed. " + " | ".join(errors[-3:]))

    async def block_number(self) -> int:
        return parse_hex_int(await self.call("eth_blockNumber", []))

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
                          max_endpoints: int = 2) -> list:
        """Kai JSON-RPC calls ek hi HTTP request (batch) me bhejo.

        Teeno balance ek round-trip me aa jate hain — sabse tez rasta.
        Endpoint batch support na kare ya fail ho to RpcError, caller
        parallel individual calls par gir jata hai.
        """
        ids = [next(self._ids) for _ in requests]
        payload = [{"jsonrpc": "2.0", "id": req_id, "method": method,
                    "params": params}
                   for req_id, (method, params) in zip(ids, requests)]
        errors: list[str] = []
        for idx in self._endpoint_order(max_endpoints):
            url = self.urls[idx]
            try:
                data = await asyncio.wait_for(
                    self._send(url, payload), timeout=timeout)
            except Exception as exc:  # network error, timeout, HTTP error
                errors.append(f"{url}: {exc}")
                continue
            if not isinstance(data, list):
                errors.append(f"{url}: batch not supported")
                continue
            by_id = {item.get("id"): item for item in data
                     if isinstance(item, dict)}
            results = []
            for req_id in ids:
                item = by_id.get(req_id)
                if item is None or item.get("error"):
                    err = (item or {}).get("error")
                    msg = (err.get("message", str(err))
                           if isinstance(err, dict) else str(err))
                    errors.append(f"{url}: {msg}")
                    results = None
                    break
                results.append(item.get("result"))
            if results is not None:
                self._preferred = idx
                return results
        raise RpcError("Batch RPC failed. " + " | ".join(errors[-3:]))

    async def balances(self, address: str) -> dict[str, int]:
        """BNB + every configured token, as fast as possible.

        Pehle ek batch request (ek round-trip, 3 sec timeout, zyada se
        zyada 2 endpoints). Batch fail ho to teeno calls parallel
        individual requests me. Aam haal me balance 1-2 sec me aa jata
        hai; sab kuch hang ho tab bhi ~12 sec me saaf RpcError.
        """
        names = [NATIVE_SYMBOL] + list(TOKENS)
        requests: list[tuple[str, list]] = [
            ("eth_getBalance", [address, "latest"])]
        for token in TOKENS.values():
            data = BALANCE_OF_SELECTOR + address[2:].lower().rjust(64, "0")
            requests.append(("eth_call",
                             [{"to": token["address"], "data": data},
                              "latest"]))
        try:
            results = await self._batch_call(requests)
            values = [parse_hex_int(results[0])] + [
                parse_hex_int(r) if r and r != "0x" else 0
                for r in results[1:]]
            return dict(zip(names, values))
        except RpcError:
            pass  # neeche parallel individual calls
        kw = {"timeout": 3.0, "max_endpoints": 2}
        coros = [self.get_balance(address, **kw)] + [
            self.token_balance(t["address"], address, **kw)
            for t in TOKENS.values()
        ]
        values = await asyncio.gather(*coros)
        return dict(zip(names, values))

    async def get_block(self, number: int) -> Optional[dict]:
        return await self.call("eth_getBlockByNumber", [hex(number), True])

    async def get_transfer_logs(
        self, token_address: str, from_block: int, to_block: int,
        addresses: Optional[list[str]] = None,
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
            ) or []
            for entry in logs:
                key = (entry.get("transactionHash"), entry.get("logIndex"))
                merged[key] = entry
        return list(merged.values())

    async def get_receipt(self, tx_hash: str) -> Optional[dict]:
        return await self.call("eth_getTransactionReceipt", [tx_hash])
