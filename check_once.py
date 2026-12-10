"""Single-shot CLI runner for scheduled executions (e.g., GitHub Actions or cron)."""

from __future__ import annotations

import asyncio
import logging
import sys

from config import ConfigError, Settings, configure_logging, load_settings
from main import CheckSummary, MonitorService

logger = logging.getLogger(__name__)


async def run_single_check(settings: Settings | None = None) -> CheckSummary:
    """Run one check cycle against the configured source, send alerts, and close cleanly."""
    active_settings = settings or load_settings()
    configure_logging(active_settings)

    service = MonitorService(active_settings)
    await service.initialize()
    try:
        async with service.bot.application:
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
