"""Application entrypoint and 24/7 asynchronous monitoring orchestrator."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from config import ConfigError, Settings, configure_logging, load_settings
from database import ReferralDatabase, ReferralRecord, utc_now_iso
from telegram_bot import ClaudeTelegramBot
from x_monitor import (
    AuthenticationError,
    MonitorError,
    RateLimitError,
    TemporaryNetworkError,
    XMonitor,
)

logger = logging.getLogger(__name__)

_SIX_DAYS_SECONDS = 6 * 86400


@dataclass
class CheckSummary:
    """Result summary returned for both scheduled and manual /check polls."""

    posts_scanned: int
    referrals_found: int
    new_sent: int
    duplicates_skipped: int
    expired_skipped: int
    source: str
    newest_post_id: str | None


class MonitorService:
    """Coordinates SQLite persistence, X monitoring, backoff recovery, and Telegram alerts."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.db = ReferralDatabase(settings.database_path)
        self.x_monitor = XMonitor(settings)
        self.bot = ClaudeTelegramBot(settings, self)

        self._started_monotonic = time.monotonic()
        self._paused = False
        self._last_check_at: str | None = None
        self._consecutive_errors = 0
        self._current_backoff_seconds = 0
        self._last_error: str | None = None
        self._last_error_alert_monotonic: float | None = None
        self._error_alert_active = False
        self._rate_limit_remaining: int | None = None
        self._rate_limit_reset: int | None = None

        self._check_lock = asyncio.Lock()
        self._wake_event = asyncio.Event()
        self._stop_event = asyncio.Event()

    async def initialize(self) -> None:
        """Initialize database state before starting Telegram polling or monitoring."""
        await self.db.initialize()
        paused_raw = await self.db.get_state("paused", "0")
        self._paused = paused_raw == "1"
        self._last_check_at = await self.db.get_state("last_check_at")

    @property
    def is_paused(self) -> bool:
        """Return whether monitoring is currently paused."""
        return self._paused

    async def _get_valid_since_id(self) -> str | None:
        """Return persisted since_id if it is newer than 6 days (X recent search window is 7 days)."""
        since_id = await self.db.get_state("last_since_id")
        since_ts_raw = await self.db.get_state("last_since_id_ts")
        if not since_id or not since_ts_raw:
            return None
        try:
            ts = datetime.fromisoformat(since_ts_raw[:-1] + "+00:00" if since_ts_raw.endswith("Z") else since_ts_raw)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if datetime.now(timezone.utc) - ts > timedelta(seconds=_SIX_DAYS_SECONDS):
                return None
        except ValueError:
            return None
        return since_id

    async def run_check_once(self, *, trigger: str = "scheduled") -> CheckSummary:
        """Execute a single poll, persist discoveries, and notify Telegram for new non-expired links."""
        async with self._check_lock:
            since_id = await self._get_valid_since_id()
            poll = await self.x_monitor.fetch_latest_referrals(since_id=since_id)

            now_iso = utc_now_iso()
            self._last_check_at = now_iso
            await self.db.set_state("last_check_at", now_iso)
            await self.db.increment_state_int("total_checks", 1)

            if poll.rate_limit_remaining is not None:
                self._rate_limit_remaining = poll.rate_limit_remaining
            if poll.rate_limit_reset is not None:
                self._rate_limit_reset = poll.rate_limit_reset

            if poll.newest_post_id:
                await self.db.set_state("last_since_id", poll.newest_post_id)
                await self.db.set_state("last_since_id_ts", now_iso)

            seed_mode = False
            if self.settings.seed_on_empty_db and trigger == "scheduled":
                stats = await self.db.get_stats()
                seed_mode = stats["total"] == 0

            new_sent = 0
            duplicates_skipped = 0
            expired_skipped = 0
            seeded_count = 0

            for item in poll.referrals:
                record = ReferralRecord(
                    normalized_url=item.normalized_url,
                    referral_url=item.referral_url,
                    referral_code=item.referral_code,
                    post_id=item.post_id,
                    post_url=item.post_url,
                    author_username=item.author_username,
                    post_text=item.post_text,
                    published_at=item.published_at,
                    discovered_at=now_iso,
                    verification_status=item.verification_status,
                    verification_detail=item.verification_detail,
                    offer_label=item.offer_label,
                    matches_trial_keywords=item.matches_trial_keywords,
                    notified=seed_mode,
                    notified_at=now_iso if seed_mode else None,
                    source=item.source,
                )
                inserted, row_id = await self.db.save_referral(record)
                if not inserted or row_id is None:
                    duplicates_skipped += 1
                    continue

                if seed_mode:
                    seeded_count += 1
                    continue

                if record.verification_status == "Expired/Invalid":
                    expired_skipped += 1
                    logger.info(
                        "Stored expired/invalid referral without alerting: %s (%s)",
                        record.referral_url,
                        record.verification_detail,
                    )
                    continue

                record.id = row_id
                if await self.bot.send_referral_alert(record):
                    await self.db.mark_notified(row_id)
                    new_sent += 1
                    logger.info("Sent Telegram alert for new referral: %s (@%s)", record.referral_url, record.author_username)

            if seed_mode and seeded_count > 0:
                logger.info("Seeded %d existing referral(s) silently on empty database.", seeded_count)

            # Retry any previously saved non-expired records whose Telegram delivery failed transiently.
            new_sent += await self._flush_unnotified()

            logger.info(
                "Poll complete (%s, mode=%s): scanned=%d, valid=%d, new_sent=%d, duplicates=%d, expired=%d",
                trigger,
                poll.source,
                poll.posts_scanned,
                len(poll.referrals),
                new_sent,
                duplicates_skipped,
                expired_skipped,
            )

            return CheckSummary(
                posts_scanned=poll.posts_scanned,
                referrals_found=len(poll.referrals),
                new_sent=new_sent,
                duplicates_skipped=duplicates_skipped,
                expired_skipped=expired_skipped,
                source=poll.source,
                newest_post_id=poll.newest_post_id,
            )

    async def _flush_unnotified(self) -> int:
        sent = 0
        pending = await self.db.get_unnotified_referrals(limit=10)
        for record in pending:
            if record.id is None:
                continue
            if await self.bot.send_referral_alert(record):
                await self.db.mark_notified(record.id)
                sent += 1
        return sent

    async def _handle_poll_failure(self, exc: Exception) -> int:
        self._consecutive_errors += 1
        self._last_error = f"{type(exc).__name__}: {exc}"
        await self.db.increment_state_int("total_errors", 1)

        if isinstance(exc, RateLimitError):
            if exc.retry_after is not None and exc.retry_after > 0:
                delay = min(self.settings.max_backoff_seconds, exc.retry_after + 2)
            else:
                delay = self._exponential_backoff(self._consecutive_errors)
            logger.warning("Rate limit encountered; backing off for %ds (%s)", delay, exc)
        elif isinstance(exc, AuthenticationError):
            delay = self.settings.max_backoff_seconds
            logger.error("Authentication error; waiting %ds before retry: %s", delay, exc)
        else:
            delay = self._exponential_backoff(self._consecutive_errors)
            logger.warning("Monitoring error (attempt #%d); backing off for %ds: %s", self._consecutive_errors, delay, exc)

        self._current_backoff_seconds = delay
        await self._maybe_notify_persistent_error(exc, delay)
        return delay

    def _exponential_backoff(self, error_count: int) -> int:
        base = max(self.settings.poll_interval_seconds, 30)
        raw_delay = min(self.settings.max_backoff_seconds, base * (2 ** max(0, error_count - 1)))
        jitter = random.uniform(0, min(10.0, raw_delay * 0.1))
        return int(raw_delay + jitter)

    async def _maybe_notify_persistent_error(self, exc: Exception, delay: int) -> None:
        immediate = isinstance(exc, AuthenticationError)
        threshold_reached = self._consecutive_errors >= self.settings.persistent_error_threshold
        if not immediate and not threshold_reached:
            return

        now = time.monotonic()
        if (
            self._last_error_alert_monotonic is not None
            and (now - self._last_error_alert_monotonic) < self.settings.error_alert_cooldown_seconds
        ):
            return

        title = "X Authentication Error" if immediate else "Persistent Monitoring Error"
        detail = (
            f"Consecutive failures: {self._consecutive_errors}\n"
            f"Next retry in: {delay}s\n"
            f"Error: {exc}"
        )
        if await self.bot.send_error_alert(title, detail):
            self._last_error_alert_monotonic = now
            self._error_alert_active = True

    async def _monitor_loop(self) -> None:
        logger.info(
            "Background monitor loop started (mode=%s, interval=%ds, paused=%s).",
            self.settings.resolved_mode,
            self.settings.poll_interval_seconds,
            self._paused,
        )
        while not self._stop_event.is_set():
            self._wake_event.clear()

            if self._paused:
                await self._wait_for_wake_or_stop(timeout=None)
                continue

            try:
                await self.run_check_once(trigger="scheduled")
                if self._error_alert_active:
                    await self.bot.send_info_message(
                        "Monitoring Recovered",
                        f"Polling succeeded again after {self._consecutive_errors} failed attempt(s).",
                    )
                    self._error_alert_active = False
                self._consecutive_errors = 0
                self._current_backoff_seconds = 0
                self._last_error = None
                sleep_seconds = self.settings.poll_interval_seconds
            except (RateLimitError, TemporaryNetworkError, MonitorError, AuthenticationError) as exc:
                sleep_seconds = await self._handle_poll_failure(exc)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Unexpected error in monitor loop")
                sleep_seconds = await self._handle_poll_failure(exc)

            await self._wait_for_wake_or_stop(timeout=sleep_seconds)

    async def _wait_for_wake_or_stop(self, timeout: float | None) -> None:
        stop_task = asyncio.create_task(self._stop_event.wait())
        wake_task = asyncio.create_task(self._wake_event.wait())
        try:
            done, pending = await asyncio.wait(
                {stop_task, wake_task},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
        except asyncio.CancelledError:
            stop_task.cancel()
            wake_task.cancel()
            raise

    async def get_status_snapshot(self) -> dict[str, Any]:
        """Return live monitor status for /start and /status commands."""
        uptime_secs = int(time.monotonic() - self._started_monotonic)
        hours, rem = divmod(uptime_secs, 3600)
        minutes, seconds = divmod(rem, 60)
        uptime_str = f"{hours}h {minutes}m {seconds}s"
        return {
            "paused": self._paused,
            "mode": self.settings.resolved_mode,
            "poll_interval_seconds": self.settings.poll_interval_seconds,
            "uptime": uptime_str,
            "last_check_at": self._last_check_at,
            "consecutive_errors": self._consecutive_errors,
            "current_backoff_seconds": self._current_backoff_seconds,
            "rate_limit_remaining": self._rate_limit_remaining,
            "rate_limit_reset": self._rate_limit_reset,
            "last_error": self._last_error,
        }

    async def get_latest_referrals(self, limit: int = 5) -> list[ReferralRecord]:
        return await self.db.get_latest_referrals(limit=limit)

    async def get_stats(self) -> dict[str, Any]:
        return await self.db.get_stats()

    async def pause_monitoring(self) -> bool:
        if self._paused:
            return False
        self._paused = True
        await self.db.set_state("paused", "1")
        self._wake_event.set()
        logger.info("Monitoring paused by user command.")
        return True

    async def resume_monitoring(self) -> bool:
        if not self._paused:
            return False
        self._paused = False
        await self.db.set_state("paused", "0")
        self._wake_event.set()
        logger.info("Monitoring resumed by user command.")
        return True

    def request_stop(self) -> None:
        """Signal the monitor loop and application lifecycle to shut down."""
        self._stop_event.set()
        self._wake_event.set()

    async def start_health_server(self, host: str = "0.0.0.0", port: int | None = None) -> asyncio.Server:
        """Start a lightweight HTTP health server for Render/cloud keep-alive probes."""
        bind_port = self.settings.health_port if port is None else port
        if bind_port is None:
            raise ValueError("Health server port is not configured.")

        async def _handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                raw_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
                parts = raw_line.decode("ascii", errors="ignore").strip().split()
                method = parts[0].upper() if parts else ""
                path = parts[1].split("?", 1)[0] if len(parts) > 1 else "/"

                for _ in range(64):
                    hdr = await asyncio.wait_for(reader.readline(), timeout=2.0)
                    if not hdr or hdr in {b"\r\n", b"\n"}:
                        break

                if method in {"GET", "HEAD"} and path in {"/", "/health"}:
                    snap = await self.get_status_snapshot()
                    body = json.dumps(
                        {
                            "status": "ok",
                            "mode": snap["mode"],
                            "paused": snap["paused"],
                            "uptime": snap["uptime"],
                        }
                    ).encode("utf-8")
                    header = (
                        f"HTTP/1.1 200 OK\r\n"
                        f"Content-Type: application/json\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii")
                    writer.write(header if method == "HEAD" else header + body)
                else:
                    body = b"Not Found"
                    header = (
                        f"HTTP/1.1 404 Not Found\r\n"
                        f"Content-Type: text/plain\r\n"
                        f"Content-Length: {len(body)}\r\n"
                        f"Connection: close\r\n\r\n"
                    ).encode("ascii")
                    writer.write(header if method == "HEAD" else header + body)
                await writer.drain()
            except (asyncio.TimeoutError, OSError):
                pass
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass

        server = await asyncio.start_server(_handle_client, host=host, port=bind_port)
        logger.info("Health server listening on %s:%d", host, bind_port)
        return server

    async def run_forever(self) -> None:
        """Start the Telegram bot, monitor loop, and handle graceful shutdown."""
        await self.initialize()
        self._install_signal_handlers()

        health_server: asyncio.Server | None = None
        if self.settings.health_port is not None:
            health_server = await self.start_health_server(port=self.settings.health_port)

        monitor_task: asyncio.Task[None] | None = None
        async with self.bot.application:
            await self.bot.application.start()
            await self.bot.register_commands()
            if self.bot.application.updater is None:
                raise RuntimeError("Telegram Application has no Updater configured.")
            await self.bot.application.updater.start_polling(drop_pending_updates=True)

            monitor_task = asyncio.create_task(self._monitor_loop(), name="x_monitor_loop")
            logger.info("Claude Referral Monitor is running. Press Ctrl+C to stop.")

            try:
                await self._stop_event.wait()
            finally:
                logger.info("Shutting down Claude Referral Monitor...")
                if monitor_task is not None:
                    monitor_task.cancel()
                    try:
                        await monitor_task
                    except asyncio.CancelledError:
                        pass
                if health_server is not None:
                    health_server.close()
                    await health_server.wait_closed()
                if self.bot.application.updater and self.bot.application.updater.running:
                    await self.bot.application.updater.stop()
                if self.bot.application.running:
                    await self.bot.application.stop()
                await self.x_monitor.close()
                await self.db.close()
                logger.info("Shutdown complete.")

    def _install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_stop)
            except (NotImplementedError, RuntimeError):
                # Windows event loops do not implement add_signal_handler; fall back to signal.signal.
                try:
                    signal.signal(sig, lambda _s, _f: loop.call_soon_threadsafe(self.request_stop))
                except (ValueError, OSError):
                    pass


async def _async_main() -> int:
    try:
        settings = load_settings()
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 1

    configure_logging(settings)
    service = MonitorService(settings)
    await service.run_forever()
    return 0


def main() -> None:
    """CLI entrypoint."""
    try:
        exit_code = asyncio.run(_async_main())
    except KeyboardInterrupt:
        exit_code = 0
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
