"""Configuration loading and logging setup for the Claude Referral Monitor."""

from __future__ import annotations

import logging
import os
import sys
import time
from dataclasses import dataclass
from logging.handlers import RotatingFileHandler
from pathlib import Path

from dotenv import load_dotenv


class ConfigError(ValueError):
    """Raised when required environment configuration is missing or invalid."""


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or not raw.strip():
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "on", "y"}:
        return True
    if value in {"0", "false", "no", "off", "n"}:
        return False
    raise ConfigError(f"Invalid boolean value: {raw!r}")


def _parse_int(name: str, raw: str | None, default: int, *, minimum: int | None = None, maximum: int | None = None) -> int:
    if raw is None or not raw.strip():
        value = default
    else:
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ConfigError(f"{name} must be <= {maximum}, got {value}")
    return value


def _parse_float(name: str, raw: str | None, default: float, *, minimum: float | None = None) -> float:
    if raw is None or not raw.strip():
        value = default
    else:
        try:
            value = float(raw.strip())
        except ValueError as exc:
            raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def _parse_feed_urls(raw: str | None) -> tuple[str, ...]:
    if not raw or not raw.strip():
        return ()
    urls: list[str] = []
    for item in raw.split(","):
        cleaned = item.strip()
        if not cleaned:
            continue
        if not (cleaned.startswith("http://") or cleaned.startswith("https://")):
            raise ConfigError(f"X_RSS_FEED_URLS entries must start with http:// or https://, got {cleaned!r}")
        urls.append(cleaned)
    return tuple(urls)


_VALID_FREE_SOURCES = frozenset({"pullpush", "arctic_shift", "hn", "yahoo_realtime", "bluesky"})


def _parse_free_sources(raw: str | None) -> tuple[str, ...]:
    if raw is None or not raw.strip():
        return ("bluesky", "pullpush", "arctic_shift", "hn")
    sources: list[str] = []
    for item in raw.split(","):
        cleaned = item.strip().lower()
        if not cleaned:
            continue
        if cleaned not in _VALID_FREE_SOURCES:
            raise ConfigError(
                f"FREE_SOURCES entries must be in {sorted(_VALID_FREE_SOURCES)}, got {cleaned!r}"
            )
        if cleaned not in sources:
            sources.append(cleaned)
    return tuple(sources)


@dataclass(frozen=True)
class Settings:
    """Validated runtime settings loaded from environment variables."""

    telegram_bot_token: str
    telegram_chat_id: int
    x_monitor_mode: str = "auto"
    x_bearer_token: str | None = None
    x_api_base_url: str = "https://api.x.com/2"
    x_search_query: str = 'url:"claude.ai/referral" -is:retweet'
    x_max_results: int = 10
    x_rss_feed_urls: tuple[str, ...] = ()
    free_sources: tuple[str, ...] = ("bluesky", "pullpush", "arctic_shift", "hn")
    yahoo_realtime_url: str = "https://search.yahoo.co.jp/realtime/search?p=url%3Aclaude.ai%2Freferral&aq=-1&ei=UTF-8&ifr=tl_sc"
    max_post_age_days: int = 0
    poll_interval_seconds: int = 60
    verify_referral_links: bool = True
    only_trial_mentions: bool = False
    database_path: Path = Path("data/referrals.db")
    http_timeout_seconds: float = 15.0
    max_backoff_seconds: int = 900
    persistent_error_threshold: int = 3
    error_alert_cooldown_seconds: int = 1800
    log_level: str = "INFO"
    log_file: Path | None = Path("logs/monitor.log")
    user_agent: str = "ClaudeReferralMonitor/1.0"
    health_port: int | None = None
    seed_on_empty_db: bool = False

    @property
    def resolved_mode(self) -> str:
        """Resolve 'auto' mode into 'api', 'rss', 'free', or 'yahoo_realtime'."""
        if self.x_monitor_mode == "api":
            if not self.x_bearer_token:
                raise ConfigError("X_MONITOR_MODE is 'api' but X_BEARER_TOKEN is not set.")
            return "api"
        if self.x_monitor_mode == "rss":
            if not self.x_rss_feed_urls:
                raise ConfigError("X_MONITOR_MODE is 'rss' but X_RSS_FEED_URLS is empty.")
            return "rss"
        if self.x_monitor_mode == "free":
            if not self.free_sources:
                raise ConfigError("X_MONITOR_MODE is 'free' but FREE_SOURCES is empty.")
            return "free"
        if self.x_monitor_mode == "yahoo_realtime":
            return "yahoo_realtime"
        if self.x_monitor_mode == "auto":
            if self.x_bearer_token:
                return "api"
            if self.x_rss_feed_urls:
                return "rss"
            raise ConfigError(
                "No X monitoring source is configured. Set X_BEARER_TOKEN for the official X API v2, "
                "X_RSS_FEED_URLS for RSS mode, X_MONITOR_MODE=yahoo_realtime, or X_MONITOR_MODE=free."
            )
        raise ConfigError(f"Unsupported X_MONITOR_MODE: {self.x_monitor_mode!r}")


def load_settings(env_path: str | Path | None = None) -> Settings:
    """Load environment variables (optionally from a .env file) and validate them."""
    load_dotenv(dotenv_path=env_path, override=False)

    token = (os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()
    if not token or token == "your_telegram_bot_token_here":
        raise ConfigError("TELEGRAM_BOT_TOKEN is required. Create a bot via @BotFather and set it in .env.")

    raw_chat_id = (os.getenv("TELEGRAM_CHAT_ID") or "").strip()
    if not raw_chat_id or raw_chat_id == "your_telegram_chat_id_here":
        raise ConfigError("TELEGRAM_CHAT_ID is required. Set your numeric Telegram chat ID in .env.")
    try:
        chat_id = int(raw_chat_id)
    except ValueError as exc:
        raise ConfigError(f"TELEGRAM_CHAT_ID must be a numeric integer, got {raw_chat_id!r}") from exc

    mode = (os.getenv("X_MONITOR_MODE") or "auto").strip().lower()
    if mode not in {"auto", "api", "rss", "free", "yahoo_realtime"}:
        raise ConfigError(
            f"X_MONITOR_MODE must be one of 'auto', 'api', 'rss', 'free', or 'yahoo_realtime', got {mode!r}"
        )

    bearer_token = (os.getenv("X_BEARER_TOKEN") or "").strip() or None
    if bearer_token == "your_x_api_bearer_token_here":
        bearer_token = None

    api_base_url = (os.getenv("X_API_BASE_URL") or "https://api.x.com/2").strip().rstrip("/")
    if not (api_base_url.startswith("http://") or api_base_url.startswith("https://")):
        raise ConfigError(f"X_API_BASE_URL must start with http:// or https://, got {api_base_url!r}")

    search_query = (os.getenv("X_SEARCH_QUERY") or 'url:"claude.ai/referral" -is:retweet').strip()
    if not search_query:
        raise ConfigError("X_SEARCH_QUERY cannot be empty.")

    max_results = _parse_int("X_MAX_RESULTS", os.getenv("X_MAX_RESULTS"), 10, minimum=10, maximum=100)
    rss_feed_urls = _parse_feed_urls(os.getenv("X_RSS_FEED_URLS"))
    free_sources = _parse_free_sources(os.getenv("FREE_SOURCES"))
    yahoo_realtime_url = (
        os.getenv("YAHOO_REALTIME_URL")
        or "https://search.yahoo.co.jp/realtime/search?p=url%3Aclaude.ai%2Freferral&aq=-1&ei=UTF-8&ifr=tl_sc"
    ).strip()
    if not (yahoo_realtime_url.startswith("http://") or yahoo_realtime_url.startswith("https://")):
        raise ConfigError(f"YAHOO_REALTIME_URL must start with http:// or https://, got {yahoo_realtime_url!r}")
    max_post_age_days = _parse_int("MAX_POST_AGE_DAYS", os.getenv("MAX_POST_AGE_DAYS"), 0, minimum=0)
    poll_interval = _parse_int("POLL_INTERVAL_SECONDS", os.getenv("POLL_INTERVAL_SECONDS"), 60, minimum=15)
    verify_links = _parse_bool(os.getenv("VERIFY_REFERRAL_LINKS"), True)
    only_trial_mentions = _parse_bool(os.getenv("ONLY_TRIAL_MENTIONS"), False)

    db_path_raw = (os.getenv("DATABASE_PATH") or "data/referrals.db").strip()
    if not db_path_raw:
        raise ConfigError("DATABASE_PATH cannot be empty.")
    database_path = Path(db_path_raw)

    http_timeout = _parse_float("HTTP_TIMEOUT_SECONDS", os.getenv("HTTP_TIMEOUT_SECONDS"), 15.0, minimum=1.0)
    max_backoff = _parse_int("MAX_BACKOFF_SECONDS", os.getenv("MAX_BACKOFF_SECONDS"), 900, minimum=60)
    error_threshold = _parse_int("PERSISTENT_ERROR_THRESHOLD", os.getenv("PERSISTENT_ERROR_THRESHOLD"), 3, minimum=1)
    error_cooldown = _parse_int(
        "ERROR_ALERT_COOLDOWN_SECONDS", os.getenv("ERROR_ALERT_COOLDOWN_SECONDS"), 1800, minimum=60
    )

    log_level = (os.getenv("LOG_LEVEL") or "INFO").strip().upper()
    if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ConfigError(f"LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR, or CRITICAL, got {log_level!r}")

    log_file_raw = os.getenv("LOG_FILE")
    if log_file_raw is None:
        log_file: Path | None = Path("logs/monitor.log")
    else:
        stripped = log_file_raw.strip()
        log_file = Path(stripped) if stripped else None

    user_agent = (os.getenv("USER_AGENT") or "ClaudeReferralMonitor/1.0").strip() or "ClaudeReferralMonitor/1.0"

    raw_health_port = (os.getenv("PORT") or os.getenv("HEALTH_PORT") or "").strip()
    health_port = (
        _parse_int("PORT/HEALTH_PORT", raw_health_port, 10000, minimum=1, maximum=65535)
        if raw_health_port
        else None
    )
    seed_on_empty_db = _parse_bool(os.getenv("SEED_ON_EMPTY_DB"), False)

    settings = Settings(
        telegram_bot_token=token,
        telegram_chat_id=chat_id,
        x_monitor_mode=mode,
        x_bearer_token=bearer_token,
        x_api_base_url=api_base_url,
        x_search_query=search_query,
        x_max_results=max_results,
        x_rss_feed_urls=rss_feed_urls,
        free_sources=free_sources,
        yahoo_realtime_url=yahoo_realtime_url,
        max_post_age_days=max_post_age_days,
        poll_interval_seconds=poll_interval,
        verify_referral_links=verify_links,
        only_trial_mentions=only_trial_mentions,
        database_path=database_path,
        http_timeout_seconds=http_timeout,
        max_backoff_seconds=max_backoff,
        persistent_error_threshold=error_threshold,
        error_alert_cooldown_seconds=error_cooldown,
        log_level=log_level,
        log_file=log_file,
        user_agent=user_agent,
        health_port=health_port,
        seed_on_empty_db=seed_on_empty_db,
    )
    # Validate resolved mode immediately on startup.
    _ = settings.resolved_mode
    return settings


class _UTCFormatter(logging.Formatter):
    """Logging formatter emitting timestamps in UTC."""

    converter = time.gmtime


def configure_logging(settings: Settings) -> None:
    """Configure root logging with UTC timestamps to stdout and optional rotating file."""
    level = getattr(logging, settings.log_level, logging.INFO)
    formatter = _UTCFormatter(
        fmt="%(asctime)s UTC | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    root_logger = logging.getLogger()
    root_logger.setLevel(level)
    root_logger.handlers.clear()

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(level)
    stream_handler.setFormatter(formatter)
    root_logger.addHandler(stream_handler)

    if settings.log_file is not None:
        settings.log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = RotatingFileHandler(
            settings.log_file,
            maxBytes=5 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        )
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)

    # Keep noisy HTTP/Telegram transport logs quiet unless debugging.
    if level != logging.DEBUG:
        for noisy in ("httpx", "httpcore", "telegram", "apscheduler"):
            logging.getLogger(noisy).setLevel(logging.WARNING)
