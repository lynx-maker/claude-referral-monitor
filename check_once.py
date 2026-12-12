"""Single-shot CLI runner for scheduled executions (e.g., GitHub Actions or cron)."""

from __future__ import annotations

import asyncio
import logging
import sys

from config import ConfigError, Settings, configure_logging, load_settings
from main import CheckSummary, MonitorService

logger = logging.getLogger(__name__)


async def run_single_check(settings: Settings | None = None) -> CheckSummary:
    """Process pending Telegram commands, run one check cycle, send alerts, and close cleanly."""
    active_settings = settings or load_settings()
    configure_logging(active_settings)

    service = MonitorService(active_settings)
    await service.initialize()
    try:
        async with service.bot.application:
            try:
                processed = await service.bot.process_pending_updates(service.db)
                if processed:
                    logger.info("Processed %d pending Telegram update(s).", processed)
            except Exception as exc:
                logger.warning("Failed to process pending Telegram updates: %s", exc)

            if service.is_paused:
                logger.info("Monitoring is paused; skipping scheduled poll.")
                return CheckSummary(
                    posts_scanned=0,
                    referrals_found=0,
                    new_sent=0,
                    duplicates_skipped=0,
                    expired_skipped=0,
                    source=active_settings.resolved_mode,
                    newest_post_id=None,
                )

            return await service.run_check_once(trigger="scheduled")
    finally:
        await service.x_monitor.close()
        await service.db.close()


def main() -> None:
    """CLI entrypoint for one-shot scheduled checks."""
    try:
        summary = asyncio.run(run_single_check())
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        sys.exit(1)
    except Exception:
        logger.exception("Scheduled single check failed")
        sys.exit(1)

    logger.info(
        "Single check finished: scanned=%d, valid=%d, new_sent=%d, duplicates=%d, expired=%d",
        summary.posts_scanned,
        summary.referrals_found,
        summary.new_sent,
        summary.duplicates_skipped,
        summary.expired_skipped,
    )


if __name__ == "__main__":
    main()
