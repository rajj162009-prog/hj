"""Storage for linked users, observed transactions and tracker state.

Do backend, ek hi interface:
  * DATABASE_URL set hai to Postgres (Supabase free tier ke saath chalta
    hai) — data Render ke bahar rehta hai, isliye code edit / redeploy /
    restart par /link aur history kabhi nahi udti.
  * DATABASE_URL nahi hai to purani SQLite file (bot.db) — local/VPS ke
    liye theek, lekin Render free par redeploy me ud sakti hai.

Bot aur tracker ko farak nahi padta backend kaunsa hai; dono Store ke
wahi methods use karte hain. Table pehli baar me apne aap ban jati hain.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Callable, Optional

from bsc import PERMANENT_WATCH_ADDRESS, meets_min_tx_amount

_SQLITE_SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS users (
        telegram_id   INTEGER PRIMARY KEY,
        username      TEXT,
        username_lower TEXT,
        address       TEXT NOT NULL UNIQUE,
        group_id      INTEGER,
        linked_at     INTEGER NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_users_username ON users(username_lower)",
    """
    CREATE TABLE IF NOT EXISTS observed_txs (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        tx_hash      TEXT NOT NULL,
        log_index    INTEGER NOT NULL,
        kind         TEXT NOT NULL,
        token_symbol TEXT NOT NULL,
        from_addr    TEXT NOT NULL,
        to_addr      TEXT NOT NULL,
        amount_wei   TEXT NOT NULL,
        block_number INTEGER NOT NULL,
        seen_at      INTEGER NOT NULL,
        UNIQUE(tx_hash, log_index, kind)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_txs_from ON observed_txs(from_addr, block_number DESC)",
    "CREATE INDEX IF NOT EXISTS idx_txs_to ON observed_txs(to_addr, block_number DESC)",
    "CREATE INDEX IF NOT EXISTS idx_txs_seen ON observed_txs(seen_at)",
    """
    CREATE TABLE IF NOT EXISTS state (
        key   TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    # Permanent watch wallet ki warning ka nishan: kaunsi transaction
    # ki warning group me ja chuki hai. tx_key hash+token+dono
    # address+amount hai, isliye ek hi transfer chahe block-scan,
    # log, backfill ya deploy-wali last-transaction check se aaye,
    # warning ek hi baar jati hai — redeploy par dohri kabhi nahi.
    """
    CREATE TABLE IF NOT EXISTS watch_warnings (
        tx_key    TEXT PRIMARY KEY,
        warned_at INTEGER NOT NULL
    )
    """,
]

_POSTGRES_SCHEMA = [
    """
    CREATE TABLE IF NOT EXISTS users (
        telegram_id   BIGINT PRIMARY KEY,
        username      TEXT,
        username_lower TEXT,
        address       TEXT NOT NULL UNIQUE,
        group_id      BIGINT,
        linked_at     BIGINT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_users_username ON users(username_lower)",
    """
    CREATE TABLE IF NOT EXISTS observed_txs (
        id           BIGSERIAL PRIMARY KEY,
        tx_hash      TEXT NOT NULL,
        log_index    INTEGER NOT NULL,
        kind         TEXT NOT NULL,
        token_symbol TEXT NOT NULL,
        from_addr    TEXT NOT NULL,
        to_addr      TEXT NOT NULL,
        amount_wei   TEXT NOT NULL,
        block_number BIGINT NOT NULL,
        seen_at      BIGINT NOT NULL,
        UNIQUE(tx_hash, log_index, kind)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_txs_from ON observed_txs(from_addr, block_number DESC)",
    "CREATE INDEX IF NOT EXISTS idx_txs_to ON observed_txs(to_addr, block_number DESC)",
    "CREATE INDEX IF NOT EXISTS idx_txs_seen ON observed_txs(seen_at)",
    """
    CREATE TABLE IF NOT EXISTS state (
        key   TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS watch_warnings (
        tx_key    TEXT PRIMARY KEY,
        warned_at BIGINT NOT NULL
    )
    """,
]


def normalize_database_url(url: str) -> str:
    """Supabase/Heroku style connection string ko psycopg ke hisaab se
    theek karo: postgres:// -> postgresql://, aur Supabase par sslmode
    na diya ho to sslmode=require jod do (bina SSL ke Supabase mana
    kar deta hai)."""
    url = url.strip()
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    if "supabase" in url and "sslmode=" not in url:
        url += ("&" if "?" in url else "?") + "sslmode=require"
    return url


def _is_unique_violation(exc: Exception) -> bool:
    if isinstance(exc, sqlite3.IntegrityError):
        return True
    if getattr(exc, "sqlstate", None) == "23505":  # Postgres unique_violation
        return True
    return type(exc).__name__ == "UniqueViolation"


def _is_connection_error(exc: Exception) -> bool:
    return type(exc).__name__ in ("OperationalError", "InterfaceError")


class Store:
    def __init__(self, path: str = "bot.db",
                 database_url: Optional[str] = None,
                 pg_connect: Optional[Callable] = None) -> None:
        self._lock = threading.Lock()
        self._pg_connect = pg_connect
        # Speed cache: bot 4-6 dosto ka hai aur ek hi process likhta
        # hai, isliye users aur state memory me rakho — har command/
        # poll par Supabase ka round-trip (50-300 ms, event loop
        # block karke) nahi lagega. Link/unlink/touch/session par
        # cache saath-saath update hota hai, purana data kabhi nahi.
        self._users_cache: Optional[list[dict]] = None
        self._state_cache: dict[str, Optional[str]] = {}
        self._database_url = normalize_database_url(database_url) \
            if database_url and database_url.strip() else None
        self.backend = "postgres" if self._database_url else "sqlite"
        if self._database_url:
            self._conn = self._connect_postgres()
            schema = _POSTGRES_SCHEMA
        else:
            self._conn = sqlite3.connect(path, check_same_thread=False)
            self._conn.row_factory = sqlite3.Row
            schema = _SQLITE_SCHEMA
        with self._lock:
            for statement in schema:
                self._execute(statement)
            self._conn.commit()

    # ------------------------------------------------------------- plumbing

    def _connect_postgres(self):
        if self._pg_connect is not None:  # tests ke liye fake connection
            return self._pg_connect(self._database_url)
        import psycopg
        from psycopg.rows import dict_row

        # prepare_threshold=None: Supabase ke pooler (PgBouncer transaction
        # mode) ke saath prepared statements atak sakte hain, isliye band.
        return psycopg.connect(
            self._database_url, row_factory=dict_row,
            prepare_threshold=None, connect_timeout=10)

    def _execute(self, sql: str, params: tuple = ()):
        """Ek query chalao. SQL hamesha '?' placeholder me likha hai;
        Postgres ke liye '%s' me badal jata hai. Connection gir gaya ho
        (Supabase/Render restart) to ek baar reconnect karke retry."""
        if self.backend == "postgres":
            sql = sql.replace("?", "%s")
        try:
            return self._conn.execute(sql, params)
        except Exception as exc:
            if self.backend != "postgres" or not _is_connection_error(exc):
                raise
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = self._connect_postgres()
            return self._conn.execute(sql, params)

    @staticmethod
    def _dict(row) -> Optional[dict]:
        return dict(row) if row is not None else None

    # ---------------------------------------------------------------- users

    def _users_locked(self) -> list[dict]:
        """Users cache se, pehli baar DB se. Caller lock rakhe."""
        if self._users_cache is None:
            rows = self._execute("SELECT * FROM users").fetchall()
            self._users_cache = [dict(r) for r in rows]
        return self._users_cache

    def link(self, telegram_id: int, username: Optional[str],
             address: str, group_id: Optional[int]) -> str:
        """Link (or re-link) an address. Returns 'linked' | 'updated' | 'taken'."""
        with self._lock:
            owner = self._execute(
                "SELECT telegram_id FROM users WHERE address = ?", (address,)
            ).fetchone()
            if owner and owner["telegram_id"] != telegram_id:
                return "taken"
            existing = self._execute(
                "SELECT telegram_id FROM users WHERE telegram_id = ?", (telegram_id,)
            ).fetchone()
            self._execute(
                """
                INSERT INTO users (telegram_id, username, username_lower, address, group_id, linked_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(telegram_id) DO UPDATE SET
                    username = excluded.username,
                    username_lower = excluded.username_lower,
                    address = excluded.address,
                    group_id = COALESCE(excluded.group_id, users.group_id)
                """,
                (telegram_id, username, username.lower() if username else None,
                 address, group_id, int(time.time())),
            )
            self._conn.commit()
            self._users_cache = None  # agla read DB se taaza layega
            return "updated" if existing else "linked"

    def unlink(self, telegram_id: int) -> bool:
        with self._lock:
            cur = self._execute(
                "DELETE FROM users WHERE telegram_id = ?", (telegram_id,))
            # Session pure GROUP ka hai, bande ka nahi — ek dost ke
            # unlink se group ka chalu hisaab band nahi hona chahiye.
            self._conn.commit()
            self._users_cache = None
            return cur.rowcount > 0

    def touch_username(self, telegram_id: int, username: Optional[str]) -> None:
        """Keep the stored @username fresh (users rename themselves).

        Speed: username wahi purana ho to DB ko haath hi mat lagao —
        pehle har command par UPDATE + commit ka Supabase round-trip
        placeholder se pehle lagta tha."""
        if not username:
            return
        with self._lock:
            if self._users_cache is not None:
                for user in self._users_cache:
                    if user["telegram_id"] == telegram_id:
                        if user.get("username") == username:
                            return  # kuch badla hi nahi
                        break
            self._execute(
                "UPDATE users SET username = ?, username_lower = ? WHERE telegram_id = ?",
                (username, username.lower(), telegram_id),
            )
            self._conn.commit()
            if self._users_cache is not None:
                for user in self._users_cache:
                    if user["telegram_id"] == telegram_id:
                        user["username"] = username
                        user["username_lower"] = username.lower()

    def get_by_id(self, telegram_id: int) -> Optional[dict]:
        with self._lock:
            for user in self._users_locked():
                if user["telegram_id"] == telegram_id:
                    return dict(user)
            return None

    def get_by_username(self, username: str) -> Optional[dict]:
        wanted = username.lstrip("@").lower()
        with self._lock:
            for user in self._users_locked():
                if (user.get("username_lower") or "") == wanted:
                    return dict(user)
            return None

    def get_by_address(self, address: str) -> Optional[dict]:
        with self._lock:
            for user in self._users_locked():
                if user["address"] == address:
                    return dict(user)
            return None

    def all_users(self) -> list[dict]:
        with self._lock:
            return [dict(u) for u in self._users_locked()]

    def users_in_group(self, group_id: int) -> list[dict]:
        with self._lock:
            return [dict(u) for u in self._users_locked()
                    if u.get("group_id") == group_id]

    # --------------------------------------------------------- transactions

    def has_observed(self, tx: dict) -> bool:
        """Ye transfer pehle se recorded hai kya — kisi bhi raste se.

        Ek hi transfer teen raste se aa sakta hai: block input
        (log_index -2/-1), Transfer log (asli log_index) aur BNBScan
        backfill (-2/-1). Sirf (tx_hash, log_index) wali unique hadd
        se log wala record backfill ko nahi rokta tha, isliye hash +
        token + dono address + amount milakar dekho. Asli log_index
        wale do alag transfer (batch) phir bhi alag rahenge, kyunki
        unke log_index alag hain aur dono >= 0 hain.
        """
        with self._lock:
            row = self._execute(
                """
                SELECT 1 FROM observed_txs
                WHERE tx_hash = ? AND token_symbol = ?
                  AND from_addr = ? AND to_addr = ?
                  AND amount_wei = ?
                  AND (log_index = ? OR log_index < 0 OR ? < 0)
                LIMIT 1
                """,
                (tx["tx_hash"], tx["token_symbol"], tx["from_addr"],
                 tx["to_addr"], str(tx["amount_wei"]),
                 tx["log_index"], tx["log_index"]),
            ).fetchone()
            return row is not None

    def insert_observed(self, tx: dict) -> bool:
        """Insert an observed transfer. False if it was already recorded
        (this is what stops duplicate group notifications after a restart)."""
        with self._lock:
            try:
                self._execute(
                    """
                    INSERT INTO observed_txs
                        (tx_hash, log_index, kind, token_symbol, from_addr,
                         to_addr, amount_wei, block_number, seen_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (tx["tx_hash"], tx["log_index"], tx["kind"], tx["token_symbol"],
                     tx["from_addr"], tx["to_addr"], str(tx["amount_wei"]),
                     tx["block_number"],
                     int(tx.get("seen_at") or time.time())),
                )
                self._conn.commit()
                return True
            except Exception as exc:
                if not _is_unique_violation(exc):
                    raise
                self._conn.rollback()
                return False

    @staticmethod
    def _visible_tx(row) -> bool:
        """MIN_TX_AMOUNT (0.01) se kam wali transaction kahin show nahi
        hoti. Filter dikhate waqt lagta hai, isliye DB me pehle se saved
        purani chhoti transactions bhi list/total me nahi aati. Nayi
        chhoti transaction DB me save rehti hai (dedupe aur baad me
        threshold badle to kaam aayegi), bas dikhti nahi.
        Permanent watch wallet wali transaction bhi kabhi show nahi
        hoti: wo sirf warning ke liye hai, /history, /calculate aur
        profile stats ke hisaab me uska paisa nahi gina jata (purana
        record pada ho tab bhi nahi)."""
        try:
            parties = (row["from_addr"], row["to_addr"])
        except (KeyError, IndexError):
            parties = ()  # halki query me address aaya hi nahi
        if PERMANENT_WATCH_ADDRESS in parties:
            return False
        return meets_min_tx_amount(int(row["amount_wei"]),
                                   symbol=row["token_symbol"])

    def txs_for_address(self, address: str, limit: int = 5, offset: int = 0) -> list[dict]:
        with self._lock:
            rows = self._execute(
                """
                SELECT * FROM observed_txs
                WHERE from_addr = ? OR to_addr = ?
                ORDER BY block_number DESC, id DESC
                """,
                (address, address),
            ).fetchall()
        visible = [dict(r) for r in rows if self._visible_tx(r)]
        return visible[offset:offset + limit]

    def tx_count_for_address(self, address: str) -> int:
        with self._lock:
            rows = self._execute(
                "SELECT token_symbol, amount_wei FROM observed_txs "
                "WHERE from_addr = ? OR to_addr = ?",
                (address, address),
            ).fetchall()
        return sum(1 for r in rows if self._visible_tx(r))

    def tx_page_and_count(self, address: str, limit: int = 5,
                          offset: int = 0) -> tuple[list[dict], int]:
        """Previous Transactions ka page + kul count, EK query me
        (pehle count aur page ke liye poori list do baar aati thi)."""
        with self._lock:
            rows = self._execute(
                """
                SELECT * FROM observed_txs
                WHERE from_addr = ? OR to_addr = ?
                ORDER BY block_number DESC, id DESC
                """,
                (address, address),
            ).fetchall()
        visible = [dict(r) for r in rows if self._visible_tx(r)]
        return visible[offset:offset + limit], len(visible)

    def transfer_totals(self, since_epoch: Optional[int] = None) -> list[dict]:
        """/calculate ke liye: har (sender, receiver, token) jodi ka kul
        amount. Amount text me hai aur int64 se bada ho sakta hai, isliye
        jod Python me hota hai, SQL SUM me nahi. since_epoch diya ho to
        sirf uske baad dekhi gayi transactions (Today ke liye IST
        aadhi-raat ka epoch bot bhejta hai). 0.01 se kam wali
        transactions total me nahi ginti."""
        with self._lock:
            if since_epoch is None:
                rows = self._execute(
                    "SELECT from_addr, to_addr, token_symbol, amount_wei "
                    "FROM observed_txs").fetchall()
            else:
                rows = self._execute(
                    "SELECT from_addr, to_addr, token_symbol, amount_wei "
                    "FROM observed_txs WHERE seen_at >= ?",
                    (int(since_epoch),)).fetchall()
        totals: dict[tuple, dict] = {}
        for row in rows:
            if not self._visible_tx(row):
                continue
            key = (row["from_addr"], row["to_addr"], row["token_symbol"])
            entry = totals.get(key)
            if entry is None:
                entry = totals[key] = {
                    "from_addr": row["from_addr"],
                    "to_addr": row["to_addr"],
                    "token_symbol": row["token_symbol"],
                    "amount_wei": 0,
                    "tx_count": 0,
                }
            entry["amount_wei"] += int(row["amount_wei"])
            entry["tx_count"] += 1
        return list(totals.values())

    def _history_rows(self, since_epoch: Optional[int]) -> list[dict]:
        """Saari visible (0.01+) history rows, sabse nayi upar."""
        with self._lock:
            if since_epoch is None:
                rows = self._execute(
                    """
                    SELECT * FROM observed_txs
                    ORDER BY seen_at DESC, block_number DESC, id DESC
                    """).fetchall()
            else:
                rows = self._execute(
                    """
                    SELECT * FROM observed_txs
                    WHERE seen_at >= ?
                    ORDER BY seen_at DESC, block_number DESC, id DESC
                    """,
                    (int(since_epoch),)).fetchall()
        return [dict(r) for r in rows if self._visible_tx(r)]

    def history_count(self, since_epoch: Optional[int] = None) -> int:
        """/history me kul kitni visible transactions hain (pagination
        ke liye). since_epoch diya ho to sirf uske baad ki (Today)."""
        return len(self._history_rows(since_epoch))

    def history_page(self, since_epoch: Optional[int] = None,
                     limit: int = 20, offset: int = 0) -> list[dict]:
        """/history: har visible transaction alag row, sabse nayi upar.
        since_epoch diya ho to sirf uske baad ki (Today ke liye IST
        aadhi-raat ka epoch bot bhejta hai)."""
        return self._history_rows(since_epoch)[offset:offset + limit]

    def history_page_and_count(self, since_epoch: Optional[int] = None,
                               limit: int = 20, offset: int = 0,
                               ) -> tuple[list[dict], int]:
        """/history ka page + kul count EK query me (pehle do baar
        poori list aati thi — count ke liye alag, page ke liye alag)."""
        rows = self._history_rows(since_epoch)
        return rows[offset:offset + limit], len(rows)

    def profile_stats(self, address: str) -> dict:
        """/profile card ke stats: visible (0.01+) transactions ka
        count, token-wise total volume (raw), aur sabse badi
        transaction. Highest normalized amount par chuni jati hai
        (decimals hata kar), taaki alag token bhi sahi tulna ho.
        Koi transaction na ho to highest None."""
        from decimal import Decimal

        with self._lock:
            rows = self._execute(
                "SELECT * FROM observed_txs "
                "WHERE from_addr = ? OR to_addr = ?",
                (address, address)).fetchall()
        visible = [dict(r) for r in rows if self._visible_tx(r)]
        volume: dict[str, int] = {}
        highest = None
        highest_value = None
        for tx in visible:
            symbol = tx["token_symbol"]
            amount = int(tx["amount_wei"])
            volume[symbol] = volume.get(symbol, 0) + amount
            decimals = 18
            try:
                from bsc import NATIVE_DECIMALS, TOKENS
                decimals = NATIVE_DECIMALS if symbol == "BNB" \
                    else TOKENS[symbol]["decimals"]
            except Exception:
                pass
            value = Decimal(amount) / (Decimal(10) ** decimals)
            if highest_value is None or value > highest_value:
                highest_value = value
                highest = tx
        return {"tx_count": len(visible), "volume_by_token": volume,
                "highest": highest}

    # ------------------------------------------------- permanent watch

    @staticmethod
    def _watch_tx_key(tx: dict) -> str:
        return "|".join([
            str(tx["tx_hash"]).lower(), str(tx["token_symbol"]),
            str(tx["from_addr"]).lower(), str(tx["to_addr"]).lower(),
            str(tx["amount_wei"]),
        ])

    def claim_watch_warning(self, tx: dict) -> bool:
        """Permanent watch wallet ki is transaction ki warning ka
        nishan DB me lagao. True matlab warning pehli baar ja rahi
        hai; False matlab pehle ja chuki hai, dohri mat bhejo.
        INSERT ... ON CONFLICT DO NOTHING: DB khud purana nishan
        bachata hai, chahe redeploy ho ya do raste ek saath aayein."""
        with self._lock:
            cur = self._execute(
                "INSERT INTO watch_warnings (tx_key, warned_at) "
                "VALUES (?, ?) ON CONFLICT(tx_key) DO NOTHING",
                (self._watch_tx_key(tx), int(time.time())),
            )
            self._conn.commit()
            return cur.rowcount > 0

    # ---------------------------------------------------------------- state

    def _get_state_locked(self, key: str) -> Optional[str]:
        if key in self._state_cache:
            return self._state_cache[key]
        row = self._execute(
            "SELECT value FROM state WHERE key = ?", (key,)).fetchone()
        value = row["value"] if row else None
        self._state_cache[key] = value
        return value

    def _set_state_locked(self, key: str, value: str,
                          commit: bool = True) -> None:
        self._execute(
            "INSERT INTO state (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
        if commit:
            self._conn.commit()
        self._state_cache[key] = value

    def get_state(self, key: str) -> Optional[str]:
        with self._lock:
            return self._get_state_locked(key)

    def set_state(self, key: str, value: str,
                  commit: bool = True) -> None:
        """commit=False tracker cursor ke liye: har poll par Postgres
        commit ka round-trip bachta hai; crash par block dobara
        process hoga lekin dedupe notification dobara nahi bhejega.
        Agli commit wali query ke saath ye bhi save ho jata hai."""
        with self._lock:
            self._set_state_locked(key, value, commit=commit)

    # ------------------------------------------------------- hisaab session
    # /start se /end tak ka session PURE GROUP ka hai, ek bande ka
    # nahi (Raj ki safaai 27 Dec): group me koi bhi /start dabaye to
    # poore group ka hisaab shuru, koi bhi /end dabaye to band.
    # Ek group ka ek hi session, chat_id ke hisaab se state table me
    # save — DATABASE_URL (Postgres) par redeploy/restart ke baad bhi
    # session nahi udta, aur dobara /start par reset kabhi nahi hota.
    # Value JSON hai: shuru ka samay + kisne shuru kiya.
    #
    # Purana per-user session ("session:<telegram_id>") agar DB me
    # pada ho aur wo banda isi group ka linked member ho, to pehli
    # baar padhte hi wo group session me badal jata hai (sabse purana
    # wala, usi bande ke naam ke saath) aur purani keys saaf ho jati
    # hain — hisaab ka samay wahi purana rehta hai, kuch reset nahi.

    @staticmethod
    def _group_session_key(chat_id: int) -> str:
        return f"group_session:{int(chat_id)}"

    @staticmethod
    def _legacy_session_key(telegram_id: int) -> str:
        return f"session:{int(telegram_id)}"

    @staticmethod
    def _parse_group_session(value: Optional[str]) -> Optional[dict]:
        if not value:
            return None
        try:
            data = json.loads(value)
            return {
                "started_at": int(data["started_at"]),
                "started_by_id": data.get("started_by_id"),
                "started_by_username": data.get("started_by_username"),
                "started_by_name": data.get("started_by_name"),
            }
        except (TypeError, ValueError, KeyError):
            return None

    def _read_group_session_locked(self, chat_id: int) -> Optional[dict]:
        """Group session hamesha seedha DB se padho, cache se kabhi
        nahi (27 Dec wala reset bug: khaali cache ke bharose purana
        samay naye se badal jata tha). DB hi asal sach hai."""
        key = self._group_session_key(chat_id)
        row = self._execute(
            "SELECT value FROM state WHERE key = ?", (key,)).fetchone()
        value = row["value"] if row else None
        self._state_cache[key] = value
        return self._parse_group_session(value)

    def _migrate_legacy_sessions_locked(
            self, chat_id: int) -> Optional[dict]:
        """Purane per-user session ko group session me badlo.

        Isi group ke linked members ke purane session dekho; sabse
        purana wala group session ban jata hai, baaki purani keys
        saaf. Group session pehle se ho to sirf purani keys saaf
        hoti hain. Caller lock rakhe."""
        members = [u for u in self._users_locked()
                   if u.get("group_id") == chat_id]
        legacy = []
        for user in members:
            key = self._legacy_session_key(user["telegram_id"])
            row = self._execute(
                "SELECT value FROM state WHERE key = ?",
                (key,)).fetchone()
            if row is None:
                continue
            try:
                started_at = int(row["value"])
            except (TypeError, ValueError):
                started_at = None
            legacy.append((key, user, started_at))
        if not legacy:
            return self._read_group_session_locked(chat_id)
        existing = self._read_group_session_locked(chat_id)
        valid = [(started_at, user) for _, user, started_at in legacy
                 if started_at is not None]
        session = existing
        if existing is None and valid:
            started_at, user = min(valid, key=lambda item: item[0])
            session = {
                "started_at": started_at,
                "started_by_id": user["telegram_id"],
                "started_by_username": user.get("username"),
                "started_by_name": None,
            }
            cur = self._execute(
                "INSERT INTO state (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO NOTHING",
                (self._group_session_key(chat_id),
                 json.dumps(session)),
            )
            if cur.rowcount == 0:
                # Kisi aur ne beech me group session bana diya —
                # wahi asal hai, use hi padho.
                session = self._read_group_session_locked(chat_id)
        for key, _, _ in legacy:
            self._execute("DELETE FROM state WHERE key = ?", (key,))
            self._state_cache[key] = None
        self._conn.commit()
        if session is not None:
            self._state_cache[self._group_session_key(chat_id)] = \
                json.dumps(session)
        return session

    def get_group_session(self, chat_id: int) -> Optional[dict]:
        """Group ke chalu session ki jaankari, ya None. DB se fresh;
        purana per-user session pada ho to pehle migrate hota hai."""
        with self._lock:
            return self._migrate_legacy_sessions_locked(int(chat_id))

    def start_group_session(
            self, chat_id: int, started_by_id: int,
            started_by_username: Optional[str] = None,
            started_by_name: Optional[str] = None,
            now_epoch: Optional[int] = None) -> tuple[dict, bool]:
        """Pure group ka session shuru karo. Pehle se chalu ho to
        purana samay aur shuru karne wala hi rehta hai — koi bhi
        dobara /start dabaye, RESET BILKUL NAHI.

        INSERT ... ON CONFLICT DO NOTHING: DB khud purani value
        bachata hai, chahe cache khaali/purana ho ya do bande ek
        saath /start dabayein. Purana per-user session pada ho to
        wahi group session ban ke laut-ta hai (created=False).
        Returns (session_dict, naya_bana_ya_nahi)."""
        chat_id = int(chat_id)
        started = int(now_epoch if now_epoch is not None
                      else time.time())
        session = {
            "started_at": started,
            "started_by_id": int(started_by_id),
            "started_by_username": started_by_username,
            "started_by_name": started_by_name,
        }
        with self._lock:
            existing = self._migrate_legacy_sessions_locked(chat_id)
            if existing is not None:
                return existing, False
            cur = self._execute(
                "INSERT INTO state (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO NOTHING",
                (self._group_session_key(chat_id),
                 json.dumps(session)),
            )
            self._conn.commit()
            created = cur.rowcount > 0
            saved = self._read_group_session_locked(chat_id)
            if saved is not None:
                return saved, created
            # Kharab purani value padi thi — nayi likh do.
            self._set_state_locked(self._group_session_key(chat_id),
                                   json.dumps(session))
            return session, True

    def end_group_session(self, chat_id: int) -> Optional[dict]:
        """Group session band karo; session ki jaankari lautao,
        session na ho to None."""
        chat_id = int(chat_id)
        with self._lock:
            session = self._migrate_legacy_sessions_locked(chat_id)
            if session is None:
                return None
            self._execute(
                "DELETE FROM state WHERE key = ?",
                (self._group_session_key(chat_id),))
            self._conn.commit()
            self._state_cache[self._group_session_key(chat_id)] = None
            return session

    # ---------------------------------------------------------- AI mode
    # /startai se /close tak bot group ke har aam message ka AI se
    # jawab deta hai (Raj, 31 Dec). Haal har group ka alag, chat_id
    # ke hisaab se state table me save — DATABASE_URL (Postgres) par
    # redeploy/restart ke baad mode waisa hi rehta hai jaisa tha:
    # chalu tha to chalu, band tha to band. Band = key hi nahi hai.

    @staticmethod
    def _ai_mode_key(chat_id: int) -> str:
        return f"ai_mode:{int(chat_id)}"

    @staticmethod
    def _parse_ai_mode(value: Optional[str]) -> Optional[dict]:
        if not value:
            return None
        try:
            data = json.loads(value)
            if not data.get("enabled"):
                return None
            return {
                "enabled": True,
                "started_at": int(data.get("started_at") or 0),
                "started_by_id": data.get("started_by_id"),
                "started_by_username":
                    data.get("started_by_username"),
                "started_by_name": data.get("started_by_name"),
            }
        except (TypeError, ValueError, AttributeError):
            return None

    def _read_ai_mode_locked(self, chat_id: int) -> Optional[dict]:
        """AI mode hamesha seedha DB se padho, cache se kabhi nahi —
        restart/redeploy ke baad asal haal DB me hi hai."""
        key = self._ai_mode_key(chat_id)
        row = self._execute(
            "SELECT value FROM state WHERE key = ?", (key,)).fetchone()
        value = row["value"] if row else None
        self._state_cache[key] = value
        return self._parse_ai_mode(value)

    def get_ai_mode(self, chat_id: int) -> Optional[dict]:
        """Is group me AI mode chalu hai to uski jaankari, warna
        None. DB se fresh padhta hai."""
        with self._lock:
            return self._read_ai_mode_locked(int(chat_id))

    def start_ai_mode(
            self, chat_id: int, started_by_id: int,
            started_by_username: Optional[str] = None,
            started_by_name: Optional[str] = None,
            now_epoch: Optional[int] = None) -> tuple[dict, bool]:
        """Is group ka AI mode chalu karo. Pehle se chalu ho to
        purani jaankari hi rehti hai — dobara /startai par reset
        nahi. Returns (mode_dict, naya_chalu_hua_ya_nahi)."""
        chat_id = int(chat_id)
        mode = {
            "enabled": True,
            "started_at": int(now_epoch if now_epoch is not None
                              else time.time()),
            "started_by_id": int(started_by_id),
            "started_by_username": started_by_username,
            "started_by_name": started_by_name,
        }
        with self._lock:
            existing = self._read_ai_mode_locked(chat_id)
            if existing is not None:
                return existing, False
            cur = self._execute(
                "INSERT INTO state (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO NOTHING",
                (self._ai_mode_key(chat_id), json.dumps(mode)),
            )
            self._conn.commit()
            created = cur.rowcount > 0
            saved = self._read_ai_mode_locked(chat_id)
            if saved is not None:
                return saved, created
            # Kharab/band purani value padi thi — nayi likh do.
            self._set_state_locked(self._ai_mode_key(chat_id),
                                   json.dumps(mode))
            return mode, True

    def close_ai_mode(self, chat_id: int) -> bool:
        """Is group ka AI mode band karo. Chalu tha to True,
        pehle se band tha to False."""
        chat_id = int(chat_id)
        with self._lock:
            was_on = self._read_ai_mode_locked(chat_id) is not None
            self._execute(
                "DELETE FROM state WHERE key = ?",
                (self._ai_mode_key(chat_id),))
            self._conn.commit()
            self._state_cache[self._ai_mode_key(chat_id)] = None
            return was_on
