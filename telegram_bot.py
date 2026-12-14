"""Telegram bot integration, command handlers, and alert formatting."""

from __future__ import annotations

import asyncio
import html
import logging
from datetime import datetime, timezone
from typing import Any, Protocol

from telegram import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    Update,
)
from telegram.constants import ParseMode
from telegram.error import NetworkError, RetryAfter, TelegramError, TimedOut
from telegram.ext import Application, ApplicationBuilder, CommandHandler, ContextTypes

from config import Settings
from database import ReferralDatabase, ReferralRecord

logger = logging.getLogger(__name__)

_LINK_PREVIEW_OFF = LinkPreviewOptions(is_disabled=True)


class MonitorServiceProtocol(Protocol):
    """Interface exposed by the monitoring orchestrator to Telegram handlers."""

    async def get_status_snapshot(self) -> dict[str, Any]: ...
    async def run_check_once(self, *, trigger: str = "manual") -> Any: ...
    async def get_latest_referrals(self, limit: int = 5) -> list[ReferralRecord]: ...
    async def get_stats(self) -> dict[str, Any]: ...
    async def pause_monitoring(self) -> bool: ...
    async def resume_monitoring(self) -> bool: ...


def format_timestamp_display(iso_ts: str) -> str:
    """Format an ISO-8601 UTC timestamp with a compact human-readable relative age."""
    if not iso_ts:
        return "Unknown"
    try:
        cleaned = iso_ts[:-1] + "+00:00" if iso_ts.endswith("Z") else iso_ts
        dt = datetime.fromisoformat(cleaned)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt_utc = dt.astimezone(timezone.utc)
        delta_seconds = max(0, int((datetime.now(timezone.utc) - dt_utc).total_seconds()))
        if delta_seconds < 60:
            ago = f"{delta_seconds}s ago"
        elif delta_seconds < 3600:
            ago = f"{delta_seconds // 60}m ago"
        elif delta_seconds < 86400:
            ago = f"{delta_seconds // 3600}h ago"
        else:
            ago = f"{delta_seconds // 86400}d ago"
        return f"{dt_utc.strftime('%Y-%m-%d %H:%M:%S UTC')} ({ago})"
    except ValueError:
        return iso_ts


def format_referral_message(record: ReferralRecord) -> str:
    """Format a newly discovered referral into the required HTML Telegram alert."""
    username = html.escape(record.author_username.lstrip("@") or "unknown")
    offer = html.escape(record.offer_label)
    published = html.escape(format_timestamp_display(record.published_at))
    status = html.escape(record.verification_status)
    referral_url = html.escape(record.referral_url)
    post_url = html.escape(record.post_url)

    return (
        "🎁 <b>NEW CLAUDE REFERRAL FOUND</b>\n\n"
        f"🎯 <b>Offer:</b> {offer}\n"
        f"👤 <b>Posted by:</b> @{username}\n"
        f"🕒 <b>Published:</b> {published}\n"
        f"🔍 <b>Status:</b> {status}\n"
        f"🔗 <b>Referral link:</b> {referral_url}\n"
        f"🐦 <b>Original X post:</b> {post_url}"
    )


def build_referral_keyboard(record: ReferralRecord) -> InlineKeyboardMarkup:
    """Build inline buttons for claiming the trial and viewing the original X post."""
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(text="Claim Free Trial", url=record.referral_url),
                InlineKeyboardButton(text="View Original Post", url=record.post_url),
            ]
        ]
    )


def _format_mode_label(mode: str) -> str:
    if mode == "api":
        return "Official X API v2"
    if mode == "yahoo_realtime":
        return "Yahoo! JAPAN Realtime Search (Live X)"
    if mode == "free":
        return "Free Public Sources (Bluesky + Yahoo X + Reddit + HN)"
    return "Compliant RSS/Atom Feed"


class ClaudeTelegramBot:
    """Async Telegram bot wrapping command handlers and alert delivery."""

    def __init__(self, settings: Settings, service: MonitorServiceProtocol) -> None:
        self.settings = settings
        self.service = service
        self.application: Application = ApplicationBuilder().token(settings.telegram_bot_token).build()
        self._register_handlers()

    def _register_handlers(self) -> None:
        self.application.add_handler(CommandHandler("start", self._cmd_start))
        self.application.add_handler(CommandHandler("status", self._cmd_status))
        self.application.add_handler(CommandHandler("check", self._cmd_check))
        self.application.add_handler(CommandHandler("latest", self._cmd_latest))
        self.application.add_handler(CommandHandler("stats", self._cmd_stats))
        self.application.add_handler(CommandHandler("pause", self._cmd_pause))
        self.application.add_handler(CommandHandler("resume", self._cmd_resume))
        self.application.add_error_handler(self._on_error)

    async def register_commands(self) -> None:
        """Publish bot command descriptions to Telegram."""
        commands = [
            BotCommand("start", "Initialize the bot and show help"),
            BotCommand("status", "Show monitoring status"),
            BotCommand("check", "Perform an immediate search"),
            BotCommand("latest", "Show the 5 newest discovered links"),
            BotCommand("stats", "Show referral discovery statistics"),
            BotCommand("pause", "Pause monitoring"),
            BotCommand("resume", "Resume monitoring"),
        ]
        try:
            await self.application.bot.set_my_commands(commands)
        except TelegramError as exc:
            logger.warning("Failed to register Telegram bot commands: %s", exc)

    def is_authorized(self, update: Update) -> bool:
        """Allow commands exclusively from the configured authorized chat ID."""
        chat = update.effective_chat
        return chat is not None and chat.id == self.settings.telegram_chat_id

    async def _ensure_authorized(self, update: Update) -> bool:
        if self.is_authorized(update):
            return True
        chat = update.effective_chat
        user = update.effective_user
        logger.warning(
            "Unauthorized bot access attempt from chat_id=%s user_id=%s username=%s",
            chat.id if chat else None,
            user.id if user else None,
            user.username if user else None,
        )
        if update.effective_message is not None:
            try:
                await update.effective_message.reply_text("⛔ Unauthorized. This bot is restricted to its owner.")
            except TelegramError:
                pass
        return False

    async def process_pending_updates(self, db: ReferralDatabase) -> int:
        """Drain and process queued Telegram commands once (for scheduled single-shot runs)."""
        last_id_raw = await db.get_state("last_telegram_update_id")
        offset = int(last_id_raw) + 1 if last_id_raw is not None else None

        updates = await self.application.bot.get_updates(offset=offset, timeout=0, limit=20)
        if not updates:
            return 0

        highest_id = max(u.update_id for u in updates)
        await db.set_state("last_telegram_update_id", str(highest_id))
        await self.application.bot.get_updates(offset=highest_id + 1, timeout=0, limit=1)

        for update in updates:
            await self.application.process_update(update)
        return len(updates)

    async def _cmd_start(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self._ensure_authorized(update):
            return
        status = await self.service.get_status_snapshot()
        mode_label = _format_mode_label(status["mode"])
        state_label = "Paused" if status["paused"] else "Active"
        message = (
            "🤖 <b>Claude Referral Monitor Initialized</b>\n\n"
            f"• <b>State:</b> {html.escape(state_label)}\n"
            f"• <b>Source:</b> {html.escape(mode_label)}\n"
            f"• <b>Interval:</b> Every {status['poll_interval_seconds']}s\n\n"
            "<b>Available Commands:</b>\n"
            "/status — Show monitoring status\n"
            "/check — Perform an immediate search\n"
            "/latest — Show the five newest discovered links\n"
            "/stats — Show discovery statistics\n"
            "/pause — Pause monitoring\n"
            "/resume — Resume monitoring"
        )
        await update.effective_message.reply_text(
            message,
            parse_mode=ParseMode.HTML,
            link_preview_options=_LINK_PREVIEW_OFF,
        )

    async def _cmd_status(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self._ensure_authorized(update):
            return
        s = await self.service.get_status_snapshot()
        state_icon = "⏸️ Paused" if s["paused"] else "🟢 Running"
        mode_label = _format_mode_label(s["mode"])
        last_check = format_timestamp_display(s["last_check_at"]) if s["last_check_at"] else "Not yet run"
        rl_rem = str(s["rate_limit_remaining"]) if s["rate_limit_remaining"] is not None else "N/A"
        backoff = f"{s['current_backoff_seconds']}s" if s["current_backoff_seconds"] > 0 else "None"
        last_err = html.escape(s["last_error"]) if s["last_error"] else "None"

        text = (
            "📊 <b>Monitor Status</b>\n\n"
            f"• <b>Status:</b> {state_icon}\n"
            f"• <b>Source Mode:</b> {html.escape(mode_label)}\n"
            f"• <b>Interval:</b> {s['poll_interval_seconds']}s\n"
            f"• <b>Uptime:</b> {html.escape(s['uptime'])}\n"
            f"• <b>Last Check:</b> {html.escape(last_check)}\n"
            f"• <b>Consecutive Errors:</b> {s['consecutive_errors']}\n"
            f"• <b>Active Backoff:</b> {html.escape(backoff)}\n"
            f"• <b>X Rate Limit Remaining:</b> {html.escape(rl_rem)}\n"
            f"• <b>Last Error:</b> {last_err}"
        )
        await update.effective_message.reply_text(
            text,
            parse_mode=ParseMode.HTML,
            link_preview_options=_LINK_PREVIEW_OFF,
        )

    async def _cmd_check(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self._ensure_authorized(update):
            return
        progress_msg = await update.effective_message.reply_text("🔍 Checking X for new Claude referral links...")
        try:
            summary = await self.service.run_check_once(trigger="manual")
            reply = (
                "✅ <b>Immediate Check Complete</b>\n\n"
                f"• <b>Posts Scanned:</b> {summary.posts_scanned}\n"
                f"• <b>Valid Referrals Found:</b> {summary.referrals_found}\n"
                f"• <b>New Alerts Sent:</b> {summary.new_sent}\n"
                f"• <b>Duplicates Skipped:</b> {summary.duplicates_skipped}\n"
                f"• <b>Expired/Invalid Skipped:</b> {summary.expired_skipped}"
            )
            await progress_msg.edit_text(
                reply,
                parse_mode=ParseMode.HTML,
                link_preview_options=_LINK_PREVIEW_OFF,
            )
        except Exception as exc:
            logger.exception("Manual /check command failed")
            await progress_msg.edit_text(
                f"⚠️ <b>Check failed:</b> {html.escape(str(exc))}",
                parse_mode=ParseMode.HTML,
                link_preview_options=_LINK_PREVIEW_OFF,
            )

    async def _cmd_latest(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self._ensure_authorized(update):
            return
        records = await self.service.get_latest_referrals(limit=5)
        if not records:
            await update.effective_message.reply_text("No Claude referral links have been discovered yet.")
            return

        lines = ["🕒 <b>Latest 5 Discovered Referral Links</b>\n"]
        for idx, rec in enumerate(records, start=1):
            user = html.escape(rec.author_username.lstrip("@") or "unknown")
            pub = html.escape(format_timestamp_display(rec.published_at))
            status = html.escape(rec.verification_status)
            ref_url = html.escape(rec.referral_url)
            post_url = html.escape(rec.post_url)
            lines.append(
                f"<b>{idx}.</b> @{user} • <b>{status}</b>\n"
                f"   🕒 {pub}\n"
                f"   🔗 <a href=\"{ref_url}\">Referral Link</a> | <a href=\"{post_url}\">Original Post</a>\n"
                f"   <code>{ref_url}</code>"
            )

        await update.effective_message.reply_text(
            "\n\n".join(lines),
            parse_mode=ParseMode.HTML,
            link_preview_options=_LINK_PREVIEW_OFF,
        )

    async def _cmd_stats(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self._ensure_authorized(update):
            return
        stats = await self.service.get_stats()
        last_check = format_timestamp_display(stats["last_check_at"]) if stats["last_check_at"] else "Never"
        text = (
            "📈 <b>Referral Discovery Statistics</b>\n\n"
            f"• <b>Total Discovered:</b> {stats['total']}\n"
            f"• <b>Discovered (Last 24h):</b> {stats['last_24h']}\n"
            f"• <b>Verified:</b> {stats['verified']}\n"
            f"• <b>Unverified:</b> {stats['unverified']}\n"
            f"• <b>Expired / Invalid:</b> {stats['expired_invalid']}\n"
            f"• <b>Telegram Alerts Sent:</b> {stats['notified']}\n"
            f"• <b>Total Poll Checks:</b> {stats['total_checks']}\n"
            f"• <b>Total Errors Logged:</b> {stats['total_errors']}\n"
            f"• <b>Last Check:</b> {html.escape(last_check)}"
        )
        await update.effective_message.reply_text(
            text,
            parse_mode=ParseMode.HTML,
            link_preview_options=_LINK_PREVIEW_OFF,
        )

    async def _cmd_pause(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self._ensure_authorized(update):
            return
        changed = await self.service.pause_monitoring()
        if changed:
            await update.effective_message.reply_text("⏸️ Monitoring paused. Use /resume to continue.")
        else:
            await update.effective_message.reply_text("⏸️ Monitoring is already paused.")

    async def _cmd_resume(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not await self._ensure_authorized(update):
            return
        changed = await self.service.resume_monitoring()
        if changed:
            await update.effective_message.reply_text("▶️ Monitoring resumed.")
        else:
            await update.effective_message.reply_text("▶️ Monitoring is already running.")

    async def _on_error(self, update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
        logger.error("Telegram update error: %s", context.error, exc_info=context.error)

    async def send_referral_alert(self, record: ReferralRecord) -> bool:
        """Send a referral notification with inline action buttons to the authorized chat."""
        text = format_referral_message(record)
        keyboard = build_referral_keyboard(record)
        return await self._send_html_message(text, reply_markup=keyboard)

    async def send_error_alert(self, title: str, detail: str) -> bool:
        """Send a persistent error notification to the authorized chat."""
        text = f"🚨 <b>{html.escape(title)}</b>\n\n{html.escape(detail)}"
        return await self._send_html_message(text)

    async def send_info_message(self, title: str, detail: str) -> bool:
        """Send an informational status notification to the authorized chat."""
        text = f"ℹ️ <b>{html.escape(title)}</b>\n\n{html.escape(detail)}"
        return await self._send_html_message(text)

    async def _send_html_message(
        self,
        text: str,
        *,
        reply_markup: InlineKeyboardMarkup | None = None,
        max_attempts: int = 3,
    ) -> bool:
        for attempt in range(1, max_attempts + 1):
            try:
                await self.application.bot.send_message(
                    chat_id=self.settings.telegram_chat_id,
                    text=text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=reply_markup,
                    link_preview_options=_LINK_PREVIEW_OFF,
                )
                return True
            except RetryAfter as exc:
                delay = float(exc.retry_after) + 1.0
                logger.warning("Telegram flood control hit; retrying in %.1fs", delay)
                await asyncio.sleep(delay)
            except (TimedOut, NetworkError) as exc:
                if attempt >= max_attempts:
                    logger.error("Failed to send Telegram message after %d attempts: %s", max_attempts, exc)
                    return False
                await asyncio.sleep(2.0 * attempt)
            except TelegramError as exc:
                logger.error("Telegram API error sending message: %s", exc)
                return False
        return False
