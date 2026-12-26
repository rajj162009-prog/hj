"""SQLite storage for linked users, observed transactions and tracker state."""
from __future__ import annotations

import sqlite3
import threading
import time
from typing import Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    telegram_id   INTEGER PRIMARY KEY,
    username      TEXT,
    username_lower TEXT,
    address       TEXT NOT NULL UNIQUE,
    group_id      INTEGER,
    linked_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_users_username ON users(username_lower);

CREATE TABLE IF NOT EXISTS observed_txs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    tx_hash      TEXT NOT NULL,
    log_index    INTEGER NOT NULL,
    kind         TEXT NOT NULL,          -- 'native' | 'token'
    token_symbol TEXT NOT NULL,          -- BNB | USDT | USDC
    from_addr    TEXT NOT NULL,
    to_addr      TEXT NOT NULL,
    amount_wei   TEXT NOT NULL,          -- integer as text (can exceed int64)
    block_number INTEGER NOT NULL,
    seen_at      INTEGER NOT NULL,
    UNIQUE(tx_hash, log_index, kind)
);
CREATE INDEX IF NOT EXISTS idx_txs_from ON observed_txs(from_addr, block_number DESC);
CREATE INDEX IF NOT EXISTS idx_txs_to   ON observed_txs(to_addr, block_number DESC);

CREATE TABLE IF NOT EXISTS state (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class Store:
    def __init__(self, path: str = "bot.db") -> None:
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._conn.executescript(SCHEMA)
            self._conn.commit()

    # ---------------------------------------------------------------- users

    def link(self, telegram_id: int, username: Optional[str],
             address: str, group_id: Optional[int]) -> str:
        """Link (or re-link) an address. Returns 'linked' | 'updated' | 'taken'."""
        with self._lock:
            owner = self._conn.execute(
                "SELECT telegram_id FROM users WHERE address = ?", (address,)
            ).fetchone()
            if owner and owner["telegram_id"] != telegram_id:
                return "taken"
            existing = self._conn.execute(
                "SELECT telegram_id FROM users WHERE telegram_id = ?", (telegram_id,)
            ).fetchone()
            self._conn.execute(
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
            return "updated" if existing else "linked"

    def unlink(self, telegram_id: int) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM users WHERE telegram_id = ?", (telegram_id,))
            self._conn.commit()
            return cur.rowcount > 0

    def touch_username(self, telegram_id: int, username: Optional[str]) -> None:
        """Keep the stored @username fresh (users rename themselves)."""
        if not username:
            return
        with self._lock:
            self._conn.execute(
                "UPDATE users SET username = ?, username_lower = ? WHERE telegram_id = ?",
                (username, username.lower(), telegram_id),
            )
            self._conn.commit()

    def get_by_id(self, telegram_id: int) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM users WHERE telegram_id = ?", (telegram_id,)).fetchone()
            return dict(row) if row else None

    def get_by_username(self, username: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM users WHERE username_lower = ?",
                (username.lstrip("@").lower(),)).fetchone()
            return dict(row) if row else None

    def get_by_address(self, address: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM users WHERE address = ?", (address,)).fetchone()
            return dict(row) if row else None

    def all_users(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM users").fetchall()
            return [dict(r) for r in rows]

    def users_in_group(self, group_id: int) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM users WHERE group_id = ?", (group_id,)).fetchall()
            return [dict(r) for r in rows]

    # --------------------------------------------------------- transactions

    def insert_observed(self, tx: dict) -> bool:
        """Insert an observed transfer. False if it was already recorded
        (this is what stops duplicate group notifications after a restart)."""
        with self._lock:
            try:
                self._conn.execute(
                    """
                    INSERT INTO observed_txs
                        (tx_hash, log_index, kind, token_symbol, from_addr,
                         to_addr, amount_wei, block_number, seen_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (tx["tx_hash"], tx["log_index"], tx["kind"], tx["token_symbol"],
                     tx["from_addr"], tx["to_addr"], str(tx["amount_wei"]),
                     tx["block_number"], int(time.time())),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                self._conn.rollback()
                return False

    def txs_for_address(self, address: str, limit: int = 5, offset: int = 0) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM observed_txs
                WHERE from_addr = ? OR to_addr = ?
                ORDER BY block_number DESC, id DESC
                LIMIT ? OFFSET ?
                """,
                (address, address, limit, offset),
            ).fetchall()
            return [dict(r) for r in rows]

    def tx_count_for_address(self, address: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS c FROM observed_txs WHERE from_addr = ? OR to_addr = ?",
                (address, address),
            ).fetchone()
            return int(row["c"])

    # ---------------------------------------------------------------- state

    def get_state(self, key: str) -> Optional[str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM state WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else None

    def set_state(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO state (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )
            self._conn.commit()
