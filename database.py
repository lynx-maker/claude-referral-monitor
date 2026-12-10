"""Persistent asynchronous SQLite storage for discovered referrals and monitor state."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import aiosqlite


def utc_now_iso() -> str:
    """Return the current UTC timestamp as an ISO-8601 string with Z suffix."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


@dataclass
class ReferralRecord:
    """Represents a discovered Claude referral link and its metadata."""

    normalized_url: str
    referral_url: str
    referral_code: str | None
    post_id: str | None
    post_url: str
    author_username: str
    post_text: str
    published_at: str
    discovered_at: str
    verification_status: str
    verification_detail: str
    offer_label: str
    matches_trial_keywords: bool
    notified: bool = False
    notified_at: str | None = None
    source: str = "x_api"
    id: int | None = None


class ReferralDatabase:
    """Async SQLite repository with deduplication and persistent monitor state."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    async def initialize(self) -> None:
        """Open the SQLite connection, apply pragmas, and ensure tables/indexes exist."""
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row

        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA foreign_keys=ON;")
        await self._conn.execute("PRAGMA busy_timeout=5000;")

        await self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS referrals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                normalized_url TEXT NOT NULL UNIQUE,
                referral_url TEXT NOT NULL,
                referral_code TEXT,
                post_id TEXT,
                post_url TEXT NOT NULL,
                author_username TEXT NOT NULL,
                post_text TEXT NOT NULL,
                published_at TEXT NOT NULL,
                discovered_at TEXT NOT NULL,
                verification_status TEXT NOT NULL,
                verification_detail TEXT NOT NULL,
                offer_label TEXT NOT NULL,
                matches_trial_keywords INTEGER NOT NULL DEFAULT 0,
                notified INTEGER NOT NULL DEFAULT 0,
                notified_at TEXT,
                source TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_referrals_code
                ON referrals (referral_code)
                WHERE referral_code IS NOT NULL;

            CREATE INDEX IF NOT EXISTS idx_referrals_published
                ON referrals (published_at DESC, id DESC);

            CREATE INDEX IF NOT EXISTS idx_referrals_discovered
                ON referrals (discovered_at DESC);

            CREATE TABLE IF NOT EXISTS monitor_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        await self._conn.commit()

    def _require_conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("ReferralDatabase is not initialized. Call initialize() first.")
        return self._conn

    @staticmethod
    def _row_to_record(row: aiosqlite.Row) -> ReferralRecord:
        return ReferralRecord(
            id=int(row["id"]),
            normalized_url=str(row["normalized_url"]),
            referral_url=str(row["referral_url"]),
            referral_code=row["referral_code"],
            post_id=row["post_id"],
            post_url=str(row["post_url"]),
            author_username=str(row["author_username"]),
            post_text=str(row["post_text"]),
            published_at=str(row["published_at"]),
            discovered_at=str(row["discovered_at"]),
            verification_status=str(row["verification_status"]),
            verification_detail=str(row["verification_detail"]),
            offer_label=str(row["offer_label"]),
            matches_trial_keywords=bool(row["matches_trial_keywords"]),
            notified=bool(row["notified"]),
            notified_at=row["notified_at"],
            source=str(row["source"]),
        )

    async def is_duplicate(self, normalized_url: str, referral_code: str | None = None) -> bool:
        """Return True if the normalized URL or referral code already exists in storage."""
        conn = self._require_conn()
        if referral_code:
            query = "SELECT 1 FROM referrals WHERE normalized_url = ? OR referral_code = ? LIMIT 1"
            params: tuple[Any, ...] = (normalized_url, referral_code)
        else:
            query = "SELECT 1 FROM referrals WHERE normalized_url = ? LIMIT 1"
            params = (normalized_url,)
        async with conn.execute(query, params) as cursor:
            row = await cursor.fetchone()
            return row is not None

    async def save_referral(self, record: ReferralRecord) -> tuple[bool, int | None]:
        """Insert a new referral if not already stored. Returns (inserted, row_id)."""
        conn = self._require_conn()
        async with self._write_lock:
            if await self.is_duplicate(record.normalized_url, record.referral_code):
                return False, None
            try:
                cursor = await conn.execute(
                    """
                    INSERT INTO referrals (
                        normalized_url,
                        referral_url,
                        referral_code,
                        post_id,
                        post_url,
                        author_username,
                        post_text,
                        published_at,
                        discovered_at,
                        verification_status,
                        verification_detail,
                        offer_label,
                        matches_trial_keywords,
                        notified,
                        notified_at,
                        source
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record.normalized_url,
                        record.referral_url,
                        record.referral_code,
                        record.post_id,
                        record.post_url,
                        record.author_username,
                        record.post_text,
                        record.published_at,
                        record.discovered_at,
                        record.verification_status,
                        record.verification_detail,
                        record.offer_label,
                        1 if record.matches_trial_keywords else 0,
                        1 if record.notified else 0,
                        record.notified_at,
                        record.source,
                    ),
                )
                await conn.commit()
                return True, cursor.lastrowid
            except aiosqlite.IntegrityError:
                await conn.rollback()
                return False, None

    async def mark_notified(self, row_id: int) -> None:
        """Mark a stored referral as having been sent to Telegram."""
        conn = self._require_conn()
        now = utc_now_iso()
        async with self._write_lock:
            await conn.execute(
                "UPDATE referrals SET notified = 1, notified_at = ? WHERE id = ?",
                (now, row_id),
            )
            await conn.commit()

    async def get_unnotified_referrals(self, limit: int = 10) -> list[ReferralRecord]:
        """Return non-expired referrals that have not yet been sent to Telegram."""
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT * FROM referrals
            WHERE notified = 0 AND verification_status != 'Expired/Invalid'
            ORDER BY published_at DESC, id DESC
            LIMIT ?
            """,
            (limit,),
        ) as cursor:
            rows = await cursor.fetchall()
            return [self._row_to_record(row) for row in rows]

    async def get_latest_referrals(self, limit: int = 5) -> list[ReferralRecord]:
        """Return the newest discovered referrals ordered by publication time descending."""
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT * FROM referrals
            ORDER BY published_at DESC, id DESC
            LIMIT ?
            """,
            (limit,),
        ) as cursor:
            rows = await cursor.fetchall()
            return [self._row_to_record(row) for row in rows]

    async def get_stats(self) -> dict[str, Any]:
        """Return aggregate counts and monitor telemetry."""
        conn = self._require_conn()
        cutoff_24h = (
            (datetime.now(timezone.utc) - timedelta(hours=24))
            .replace(microsecond=0)
            .isoformat()
            .replace("+00:00", "Z")
        )

        async with conn.execute(
            """
            SELECT
                COUNT(*) AS total,
                SUM(CASE WHEN verification_status = 'Verified' THEN 1 ELSE 0 END) AS verified,
                SUM(CASE WHEN verification_status = 'Unverified' THEN 1 ELSE 0 END) AS unverified,
                SUM(CASE WHEN verification_status = 'Expired/Invalid' THEN 1 ELSE 0 END) AS expired_invalid,
                SUM(CASE WHEN notified = 1 THEN 1 ELSE 0 END) AS notified,
                SUM(CASE WHEN discovered_at >= ? THEN 1 ELSE 0 END) AS last_24h
            FROM referrals
            """,
            (cutoff_24h,),
        ) as cursor:
            row = await cursor.fetchone()

        total_checks = int(await self.get_state("total_checks", "0") or 0)
        total_errors = int(await self.get_state("total_errors", "0") or 0)
        last_check_at = await self.get_state("last_check_at")

        return {
            "total": int(row["total"] or 0),
            "verified": int(row["verified"] or 0),
            "unverified": int(row["unverified"] or 0),
            "expired_invalid": int(row["expired_invalid"] or 0),
            "notified": int(row["notified"] or 0),
            "last_24h": int(row["last_24h"] or 0),
            "total_checks": total_checks,
            "total_errors": total_errors,
            "last_check_at": last_check_at,
        }

    async def get_state(self, key: str, default: str | None = None) -> str | None:
        """Read a persisted key-value monitor state entry."""
        conn = self._require_conn()
        async with conn.execute("SELECT value FROM monitor_state WHERE key = ?", (key,)) as cursor:
            row = await cursor.fetchone()
            return str(row["value"]) if row is not None else default

    async def set_state(self, key: str, value: str) -> None:
        """Upsert a persisted key-value monitor state entry."""
        conn = self._require_conn()
        now = utc_now_iso()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO monitor_state (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    updated_at = excluded.updated_at
                """,
                (key, value, now),
            )
            await conn.commit()

    async def increment_state_int(self, key: str, delta: int = 1) -> int:
        """Atomically increment an integer state counter and return the new value."""
        conn = self._require_conn()
        now = utc_now_iso()
        async with self._write_lock:
            async with conn.execute("SELECT value FROM monitor_state WHERE key = ?", (key,)) as cursor:
                row = await cursor.fetchone()
                current = int(row["value"]) if row is not None else 0
            new_value = current + delta
            await conn.execute(
                """
                INSERT INTO monitor_state (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    updated_at = excluded.updated_at
                """,
                (key, str(new_value), now),
            )
            await conn.commit()
            return new_value

    async def close(self) -> None:
        """Close the SQLite database connection."""
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
