"""X (Twitter) monitoring, short-URL resolution, and Claude referral filtering."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import re
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

import httpx

from config import Settings

logger = logging.getLogger(__name__)

_URL_REGEX = re.compile(r"https?://[^\s<>\"'\]\)]+", re.IGNORECASE)
_HREF_REGEX = re.compile(r"""href\s*=\s*["'](https?://[^"']+)["']""", re.IGNORECASE)
_HTML_TAG_REGEX = re.compile(r"<[^>]+>")
_TWEET_ID_REGEX = re.compile(r"/(?:status|statuses)/(\d+)")
_X_AUTHOR_REGEX = re.compile(r"https?://(?:www\.)?(?:x\.com|twitter\.com)/([A-Za-z0-9_]{1,30})/status/", re.IGNORECASE)
_NEXT_DATA_REGEX = re.compile(r'<script\s+id="__NEXT_DATA__"\s+type="application/json">(.*?)</script>', re.DOTALL)
_TRIAL_KEYWORD_REGEX = re.compile(
    r"(?:\b(?:7[\s-]?day(?:s)?|seven[\s-]?day(?:s)?|free\s+trial|free\s+week|1[\s-]?week|one[\s-]?week|claude\s+pro|guest\s+pass(?:es)?|referral\s+pass)\b|7日間|１週間|1週間|無料トライアル|無料|招待)",
    re.IGNORECASE,
)

_SHORTENER_HOSTS = frozenset(
    {
        "t.co",
        "bit.ly",
        "tinyurl.com",
        "ow.ly",
        "buff.ly",
        "is.gd",
        "rb.gy",
        "shorturl.at",
    }
)

_ALLOWED_CLAUDE_HOSTS = frozenset({"claude.ai", "www.claude.ai"})
_REFERRAL_QUERY_KEYS = frozenset({"code", "referral", "ref", "token", "invite", "pass"})
_TRACKING_QUERY_KEYS = frozenset(
    {
        "utm_source",
        "utm_medium",
        "utm_campaign",
        "utm_term",
        "utm_content",
        "utm_id",
        "fbclid",
        "gclid",
        "ref_src",
        "ref_url",
        "s",
        "t",
    }
)

_EXPIRED_BODY_PATTERNS = (
    "referral link expired",
    "link has expired",
    "this referral has expired",
    "invitation expired",
    "invite expired",
    "already been claimed",
    "already claimed",
    "max redemptions",
    "no longer valid",
    "invalid referral",
    "referral not found",
    "offer has ended",
)

_CLOUDFLARE_INDICATORS = (
    "just a moment...",
    "cf-browser-verification",
    "attention required! | cloudflare",
    "enable javascript and cookies to continue",
    "/cdn-cgi/challenge-platform",
)


class MonitorError(Exception):
    """Base exception for X monitoring errors."""


class RateLimitError(MonitorError):
    """Raised when the X API or feed host returns HTTP 429."""

    def __init__(
        self,
        message: str,
        *,
        retry_after: int | None = None,
        reset_timestamp: int | None = None,
    ) -> None:
        super().__init__(message)
        self.retry_after = retry_after
        self.reset_timestamp = reset_timestamp


class AuthenticationError(MonitorError):
    """Raised when X API credentials are invalid or unauthorized."""


class TemporaryNetworkError(MonitorError):
    """Raised for transient HTTP 5xx or transport/timeout errors."""


@dataclass
class RawPost:
    """Normalized post payload extracted from X API v2 or an RSS/Atom/JSON feed."""

    post_id: str | None
    post_url: str
    author_username: str
    text: str
    published_at: str
    candidate_urls: list[str] = field(default_factory=list)
    source: str = "x_api"


@dataclass
class DiscoveredReferral:
    """Validated referral link extracted from a post."""

    normalized_url: str
    referral_url: str
    referral_code: str | None
    post_id: str | None
    post_url: str
    author_username: str
    post_text: str
    published_at: str
    verification_status: str
    verification_detail: str
    offer_label: str
    matches_trial_keywords: bool
    source: str


@dataclass
class PollResult:
    """Summary of one monitoring poll."""

    referrals: list[DiscoveredReferral]
    posts_scanned: int
    newest_post_id: str | None
    rate_limit_remaining: int | None = None
    rate_limit_reset: int | None = None
    source: str = "x_api"


def normalize_timestamp_iso(raw: str | None) -> str:
    """Parse an ISO-8601 or RFC-2822 timestamp into UTC ISO-8601 Z format."""
    if not raw or not raw.strip():
        return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    cleaned = raw.strip()
    try:
        iso_candidate = cleaned[:-1] + "+00:00" if cleaned.endswith("Z") else cleaned
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(cleaned)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError):
        return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def extract_urls_from_text(text: str) -> list[str]:
    """Extract unique HTTP(S) URLs from post text, stripping trailing punctuation."""
    if not text:
        return []
    seen: set[str] = set()
    urls: list[str] = []
    for match in _URL_REGEX.findall(text):
        cleaned = match.rstrip(".,;:!?…\"'()[]{}")
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            urls.append(cleaned)
    return urls


def is_shortener_url(url: str) -> bool:
    """Return True if the URL uses a known URL-shortener domain."""
    try:
        host = (urlparse(url).hostname or "").lower()
    except ValueError:
        return False
    return host in _SHORTENER_HOSTS


def validate_and_normalize_claude_referral(url: str) -> tuple[str, str, str | None] | None:
    """Validate that URL is a legitimate claude.ai referral URL and normalize it.

    Returns ``(referral_url, normalized_url, referral_code)`` or ``None`` if invalid.
    Preserves referral codes and non-tracking query parameters while stripping
    known analytics parameters.
    """
    if not url:
        return None
    try:
        parsed = urlparse(url.strip())
    except ValueError:
        return None

    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        return None
    if parsed.username is not None or parsed.password is not None:
        # Reject userinfo spoofing such as https://claude.ai@evil.example/referral/abc
        return None

    host = (parsed.hostname or "").lower()
    if host not in _ALLOWED_CLAUDE_HOSTS:
        return None

    path = parsed.path or ""
    if not (path == "/referral" or path.startswith("/referral/")):
        return None

    # Extract path code segment if present: /referral/<code_or_subpath>
    subpath = path[len("/referral") :].strip("/")
    segments = [seg for seg in subpath.split("/") if seg]
    path_code: str | None = None
    if segments:
        candidate = segments[-1]
        if len(candidate) >= 4 and re.fullmatch(r"[A-Za-z0-9_-]{4,128}", candidate):
            path_code = candidate

    # Keep non-tracking query parameters in stable order
    kept_params: list[tuple[str, str]] = []
    query_code: str | None = None
    for key, val in parse_qsl(parsed.query, keep_blank_values=False):
        key_lower = key.lower()
        if key_lower in _TRACKING_QUERY_KEYS or key_lower.startswith("utm_"):
            continue
        kept_params.append((key, val))
        if query_code is None and key_lower in _REFERRAL_QUERY_KEYS and len(val) >= 4:
            query_code = val

    referral_code = path_code or query_code
    if referral_code is None:
        # Reject generic https://claude.ai/referral without an actual referral code or token
        return None

    canonical_path = "/referral/" + "/".join(segments) if segments else "/referral"
    referral_query = urlencode(kept_params, doseq=True)
    normalized_query = urlencode(sorted(kept_params, key=lambda kv: (kv[0].lower(), kv[1])), doseq=True)

    referral_url = urlunparse(("https", "claude.ai", canonical_path, "", referral_query, ""))
    normalized_url = urlunparse(("https", "claude.ai", canonical_path, "", normalized_query, ""))
    return referral_url, normalized_url, referral_code


def analyze_trial_offer(text: str) -> tuple[bool, str]:
    """Identify whether a post mentions a 7-day trial, free week, or Claude Pro."""
    if text and _TRIAL_KEYWORD_REGEX.search(text):
        return True, "Potential 7-Day Free Trial (7-Day / Claude Pro mentioned)"
    return False, "Potential 7-Day Free Trial"


async def resolve_short_url(
    client: httpx.AsyncClient,
    url: str,
    *,
    max_hops: int = 5,
) -> str:
    """Resolve shortener redirects step-by-step without sending cookies or auth."""
    current = url
    for _ in range(max_hops):
        if not is_shortener_url(current):
            # If we already reached claude.ai, no further hops are needed.
            parsed_host = (urlparse(current).hostname or "").lower()
            if parsed_host in _ALLOWED_CLAUDE_HOSTS:
                return current
        try:
            response = await client.head(current, follow_redirects=False)
            if response.status_code in {403, 405, 501}:
                async with client.stream("GET", current, follow_redirects=False) as get_resp:
                    response = get_resp
            if 300 <= response.status_code < 400:
                location = response.headers.get("location")
                if not location:
                    break
                next_url = urljoin(current, location.strip())
                if not (next_url.startswith("http://") or next_url.startswith("https://")):
                    break
                current = next_url
                continue
            break
        except httpx.HTTPError as exc:
            logger.debug("Short URL resolution failed for %s: %s", current, exc)
            break
    return current


async def verify_referral_url(client: httpx.AsyncClient, url: str) -> tuple[str, str]:
    """Perform a passive, read-only GET check on a claude.ai referral URL.

    Never submits forms, clicks claim buttons, or sends authentication cookies.
    Returns ``(status, detail)`` where status is ``Verified``, ``Unverified``,
    or ``Expired/Invalid``.
    """
    try:
        async with client.stream("GET", url, follow_redirects=True) as response:
            status_code = response.status_code
            final_url = str(response.url)
            final_host = (urlparse(final_url).hostname or "").lower()
            cf_mitigated = response.headers.get("cf-mitigated", "").lower()

            if status_code in {404, 410}:
                return "Expired/Invalid", f"HTTP {status_code} (not found or expired)"

            if status_code in {403, 429, 503} or cf_mitigated == "challenge":
                return "Unverified", f"HTTP {status_code} (protected or rate-limited; verify in browser)"

            # Read up to 16 KB to inspect title/body indicators without downloading large payloads.
            chunks: list[bytes] = []
            total_bytes = 0
            async for chunk in response.aiter_bytes():
                chunks.append(chunk)
                total_bytes += len(chunk)
                if total_bytes >= 16384:
                    break
            body_text = b"".join(chunks).decode("utf-8", errors="ignore").lower()

            if any(ind in body_text for ind in _CLOUDFLARE_INDICATORS):
                return "Unverified", "Cloudflare challenge page (verify in browser)"

            if any(pat in body_text for pat in _EXPIRED_BODY_PATTERNS):
                return "Expired/Invalid", "Page indicates referral expired or already claimed"

            if status_code == 200 and final_host in _ALLOWED_CLAUDE_HOSTS:
                if "/referral" in urlparse(final_url).path:
                    return "Verified", "HTTP 200 active referral landing page"
                return "Unverified", f"HTTP 200 redirected to {urlparse(final_url).path or '/'}"

            return "Unverified", f"HTTP {status_code}"
    except httpx.HTTPError as exc:
        logger.debug("Referral verification request failed for %s: %s", url, exc)
        return "Unverified", f"Network check inconclusive ({type(exc).__name__})"


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].lower() if "}" in tag else tag.lower()


def _parse_feed_document(payload: str, feed_url: str) -> list[RawPost]:
    """Parse RSS 2.0, Atom, or JSON Feed payloads into RawPost records."""
    stripped = payload.lstrip()
    if stripped.startswith("{"):
        return _parse_json_feed(stripped, feed_url)
    return _parse_xml_feed(stripped, feed_url)


def _parse_json_feed(payload: str, feed_url: str) -> list[RawPost]:
    try:
        data = json.loads(payload)
    except json.JSONDecodeError as exc:
        logger.warning("Invalid JSON feed from %s: %s", feed_url, exc)
        return []

    posts: list[RawPost] = []
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        post_url = str(item.get("url") or item.get("external_url") or item.get("id") or feed_url)
        raw_html = str(item.get("content_html") or "")
        raw_text = str(item.get("content_text") or item.get("title") or "")
        text = raw_text or html.unescape(_HTML_TAG_REGEX.sub(" ", raw_html)).strip()

        author_obj = item.get("author") or {}
        if not author_obj and isinstance(item.get("authors"), list) and item["authors"]:
            author_obj = item["authors"][0]
        author = _extract_username(
            str(author_obj.get("name") or "") if isinstance(author_obj, dict) else "",
            post_url,
        )
        published_at = normalize_timestamp_iso(item.get("date_published") or item.get("date_modified"))
        candidate_urls = _collect_candidate_urls(text, raw_html, item.get("external_url"))
        tweet_match = _TWEET_ID_REGEX.search(post_url)
        post_id = tweet_match.group(1) if tweet_match else None

        posts.append(
            RawPost(
                post_id=post_id,
                post_url=post_url,
                author_username=author,
                text=text,
                published_at=published_at,
                candidate_urls=candidate_urls,
                source="rss_feed",
            )
        )
    return posts


def _parse_xml_feed(payload: str, feed_url: str) -> list[RawPost]:
    try:
        root = ET.fromstring(payload)
    except ET.ParseError as exc:
        logger.warning("Invalid XML feed from %s: %s", feed_url, exc)
        return []

    root_name = _local_name(root.tag)
    posts: list[RawPost] = []

    if root_name == "rss":
        channel = next((child for child in root if _local_name(child.tag) == "channel"), None)
        if channel is None:
            return []
        for item in channel:
            if _local_name(item.tag) != "item":
                continue
            title = ""
            link = ""
            description = ""
            pub_date = ""
            creator = ""
            guid = ""
            for child in item:
                name = _local_name(child.tag)
                val = (child.text or "").strip()
                if name == "title":
                    title = val
                elif name == "link":
                    link = val
                elif name in {"description", "encoded"}:
                    if val:
                        description = val
                elif name in {"pubdate", "date", "published", "updated"}:
                    pub_date = val
                elif name in {"creator", "author"}:
                    creator = val
                elif name == "guid":
                    guid = val
            post_url = link or guid or feed_url
            plain_desc = html.unescape(_HTML_TAG_REGEX.sub(" ", description)).strip()
            text = plain_desc or title
            author = _extract_username(creator, post_url)
            tweet_match = _TWEET_ID_REGEX.search(post_url)
            post_id = tweet_match.group(1) if tweet_match else None
            candidate_urls = _collect_candidate_urls(text, description, link)
            posts.append(
                RawPost(
                    post_id=post_id,
                    post_url=post_url,
                    author_username=author,
                    text=text,
                    published_at=normalize_timestamp_iso(pub_date),
                    candidate_urls=candidate_urls,
                    source="rss_feed",
                )
            )
    elif root_name == "feed":
        for entry in root:
            if _local_name(entry.tag) != "entry":
                continue
            title = ""
            link = ""
            content = ""
            published = ""
            author_name = ""
            entry_id = ""
            for child in entry:
                name = _local_name(child.tag)
                val = (child.text or "").strip()
                if name == "title":
                    title = val
                elif name == "link":
                    href = (child.attrib.get("href") or "").strip()
                    rel = (child.attrib.get("rel") or "alternate").lower()
                    if href and (rel == "alternate" or not link):
                        link = href
                elif name in {"content", "summary"}:
                    if val:
                        content = val
                elif name in {"published", "updated"}:
                    if val and (name == "published" or not published):
                        published = val
                elif name == "author":
                    for sub in child:
                        if _local_name(sub.tag) in {"name", "uri"} and (sub.text or "").strip():
                            author_name = (sub.text or "").strip()
                            break
                elif name == "id":
                    entry_id = val
            post_url = link or entry_id or feed_url
            plain_content = html.unescape(_HTML_TAG_REGEX.sub(" ", content)).strip()
            text = plain_content or title
            author = _extract_username(author_name, post_url)
            tweet_match = _TWEET_ID_REGEX.search(post_url)
            post_id = tweet_match.group(1) if tweet_match else None
            candidate_urls = _collect_candidate_urls(text, content, link)
            posts.append(
                RawPost(
                    post_id=post_id,
                    post_url=post_url,
                    author_username=author,
                    text=text,
                    published_at=normalize_timestamp_iso(published),
                    candidate_urls=candidate_urls,
                    source="rss_feed",
                )
            )
    return posts


def _extract_username(raw_author: str, post_url: str) -> str:
    match = _X_AUTHOR_REGEX.search(post_url)
    if match:
        return match.group(1)
    cleaned = raw_author.strip().lstrip("@")
    if cleaned:
        # Handle "Display Name (@handle)" format common in RSS feeds
        paren_match = re.search(r"@([A-Za-z0-9_]{1,30})", cleaned)
        if paren_match:
            return paren_match.group(1)
        return re.sub(r"\s+", "", cleaned)[:30]
    return "unknown"


def _collect_candidate_urls(text: str, raw_html: str, extra_url: Any = None) -> list[str]:
    seen: set[str] = set()
    urls: list[str] = []
    for candidate in _HREF_REGEX.findall(html.unescape(raw_html)):
        cleaned = candidate.rstrip(".,;:!?…\"'()[]{}")
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            urls.append(cleaned)
    for candidate in extract_urls_from_text(text):
        if candidate not in seen:
            seen.add(candidate)
            urls.append(candidate)
    if isinstance(extra_url, str) and extra_url.startswith(("http://", "https://")) and extra_url not in seen:
        urls.append(extra_url)
    return urls


class XMonitor:
    """Fetches recent X posts via official X API v2 or compliant RSS feeds and extracts Claude referrals."""

    def __init__(self, settings: Settings, *, client: httpx.AsyncClient | None = None) -> None:
        self.settings = settings
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(settings.http_timeout_seconds),
            headers={"User-Agent": settings.user_agent},
            follow_redirects=False,
        )
        self._feed_cache_headers: dict[str, dict[str, str]] = {}

    async def close(self) -> None:
        """Close the underlying HTTP client if owned by this instance."""
        if self._owns_client:
            await self._client.aclose()

    async def fetch_latest_referrals(self, since_id: str | None = None) -> PollResult:
        """Poll the configured source and return validated, newest-first Claude referrals."""
        mode = self.settings.resolved_mode
        if mode == "api":
            posts, newest_id, rl_rem, rl_reset = await self._fetch_via_x_api(since_id)
            source = "x_api"
        elif mode == "yahoo_realtime":
            posts = await self._fetch_via_yahoo_realtime()
            newest_id = None
            rl_rem = None
            rl_reset = None
            source = "yahoo_realtime"
        elif mode == "free":
            posts = await self._fetch_via_free_sources()
            newest_id = None
            rl_rem = None
            rl_reset = None
            source = "free_public"
        else:
            posts = await self._fetch_via_rss_feeds()
            newest_id = None
            rl_rem = None
            rl_reset = None
            source = "rss_feed"

        cutoff_iso: str | None = None
        if self.settings.max_post_age_days > 0:
            cutoff_iso = (
                (datetime.now(timezone.utc) - timedelta(days=self.settings.max_post_age_days))
                .replace(microsecond=0)
                .isoformat()
                .replace("+00:00", "Z")
            )

        discovered: list[DiscoveredReferral] = []
        seen_normalized_in_batch: set[str] = set()
        seen_codes_in_batch: set[str] = set()

        for post in posts:
            if cutoff_iso is not None and post.published_at < cutoff_iso:
                continue
            candidates = list(post.candidate_urls) or extract_urls_from_text(post.text)
            for raw_url in candidates:
                resolved_url = raw_url
                if is_shortener_url(raw_url):
                    resolved_url = await resolve_short_url(self._client, raw_url)

                validated = validate_and_normalize_claude_referral(resolved_url)
                if validated is None:
                    continue

                referral_url, normalized_url, referral_code = validated
                if normalized_url in seen_normalized_in_batch:
                    continue
                if referral_code and referral_code in seen_codes_in_batch:
                    continue

                matches_keywords, offer_label = analyze_trial_offer(post.text)
                if self.settings.only_trial_mentions and not matches_keywords:
                    continue

                seen_normalized_in_batch.add(normalized_url)
                if referral_code:
                    seen_codes_in_batch.add(referral_code)

                if self.settings.verify_referral_links:
                    status, detail = await verify_referral_url(self._client, referral_url)
                else:
                    status, detail = "Unverified", "Passive link verification disabled"

                discovered.append(
                    DiscoveredReferral(
                        normalized_url=normalized_url,
                        referral_url=referral_url,
                        referral_code=referral_code,
                        post_id=post.post_id,
                        post_url=post.post_url,
                        author_username=post.author_username,
                        post_text=post.text,
                        published_at=post.published_at,
                        verification_status=status,
                        verification_detail=detail,
                        offer_label=offer_label,
                        matches_trial_keywords=matches_keywords,
                        source=post.source or source,
                    )
                )

        # Prioritize newest posts first, then posts explicitly mentioning 7-day/Pro trial keywords.
        discovered.sort(
            key=lambda item: (item.published_at, 1 if item.matches_trial_keywords else 0),
            reverse=True,
        )

        return PollResult(
            referrals=discovered,
            posts_scanned=len(posts),
            newest_post_id=newest_id,
            rate_limit_remaining=rl_rem,
            rate_limit_reset=rl_reset,
            source=source,
        )

    async def _fetch_via_x_api(
        self, since_id: str | None
    ) -> tuple[list[RawPost], str | None, int | None, int | None]:
        endpoint = f"{self.settings.x_api_base_url}/tweets/search/recent"
        headers = {
            "Authorization": f"Bearer {self.settings.x_bearer_token}",
            "User-Agent": self.settings.user_agent,
        }
        base_params: dict[str, Any] = {
            "query": self.settings.x_search_query,
            "sort_order": "recency",
            "max_results": self.settings.x_max_results,
            "tweet.fields": "created_at,author_id,entities,lang",
            "expansions": "author_id",
            "user.fields": "username",
        }
        if since_id:
            base_params["since_id"] = since_id

        response = await self._request_x_api(endpoint, headers=headers, params=base_params)

        # X rejects since_id older than 7 days with HTTP 400; retry once without since_id.
        if response.status_code == 400 and since_id:
            logger.warning("X API rejected since_id=%s (likely >7 days old); retrying without since_id.", since_id)
            retry_params = {k: v for k, v in base_params.items() if k != "since_id"}
            response = await self._request_x_api(endpoint, headers=headers, params=retry_params)

        rl_remaining = _parse_optional_int(response.headers.get("x-rate-limit-remaining"))
        rl_reset = _parse_optional_int(response.headers.get("x-rate-limit-reset"))

        if response.status_code == 429:
            retry_after = _parse_optional_int(response.headers.get("retry-after"))
            if retry_after is None and rl_reset is not None:
                retry_after = max(1, rl_reset - int(time.time()))
            raise RateLimitError(
                "X API rate limit exceeded (HTTP 429).",
                retry_after=retry_after,
                reset_timestamp=rl_reset,
            )

        if response.status_code in {401, 402, 403}:
            raise AuthenticationError(
                f"X API authentication/billing error (HTTP {response.status_code}): {response.text[:300]}"
            )

        if response.status_code >= 500:
            raise TemporaryNetworkError(f"X API server error HTTP {response.status_code}")

        if response.status_code >= 400:
            raise MonitorError(f"X API client error HTTP {response.status_code}: {response.text[:300]}")

        try:
            payload = response.json()
        except ValueError as exc:
            raise TemporaryNetworkError("X API returned invalid JSON payload.") from exc

        users_by_id: dict[str, str] = {}
        for user in (payload.get("includes") or {}).get("users") or []:
            if isinstance(user, dict) and user.get("id") and user.get("username"):
                users_by_id[str(user["id"])] = str(user["username"])

        posts: list[RawPost] = []
        for tweet in payload.get("data") or []:
            if not isinstance(tweet, dict):
                continue
            tweet_id = str(tweet.get("id") or "")
            if not tweet_id:
                continue
            author_id = str(tweet.get("author_id") or "")
            username = users_by_id.get(author_id, "unknown")
            post_url = f"https://x.com/{username}/status/{tweet_id}" if username != "unknown" else f"https://x.com/i/web/status/{tweet_id}"
            text = str(tweet.get("text") or "")
            published_at = normalize_timestamp_iso(tweet.get("created_at"))

            urls: list[str] = []
            seen_urls: set[str] = set()
            entities_urls = ((tweet.get("entities") or {}).get("urls")) or []
            for entity in entities_urls:
                if not isinstance(entity, dict):
                    continue
                for key in ("unwound_url", "expanded_url", "url"):
                    val = entity.get(key)
                    if isinstance(val, str) and val.startswith(("http://", "https://")) and val not in seen_urls:
                        seen_urls.add(val)
                        urls.append(val)
            for text_url in extract_urls_from_text(text):
                if text_url not in seen_urls:
                    seen_urls.add(text_url)
                    urls.append(text_url)

            posts.append(
                RawPost(
                    post_id=tweet_id,
                    post_url=post_url,
                    author_username=username,
                    text=text,
                    published_at=published_at,
                    candidate_urls=urls,
                    source="x_api",
                )
            )

        newest_id = (payload.get("meta") or {}).get("newest_id")
        if newest_id is None and posts:
            newest_id = max((p.post_id for p in posts if p.post_id and p.post_id.isdigit()), key=int, default=None)

        return posts, str(newest_id) if newest_id else None, rl_remaining, rl_reset

    async def _request_x_api(
        self,
        endpoint: str,
        *,
        headers: dict[str, str],
        params: dict[str, Any],
    ) -> httpx.Response:
        try:
            return await self._client.get(endpoint, headers=headers, params=params)
        except httpx.RequestError as exc:
            raise TemporaryNetworkError(f"X API network error: {exc}") from exc

    async def _fetch_via_rss_feeds(self) -> list[RawPost]:
        async def _poll_single_feed(feed_url: str) -> list[RawPost]:
            req_headers = {"User-Agent": self.settings.user_agent}
            cached = self._feed_cache_headers.get(feed_url, {})
            if "etag" in cached:
                req_headers["If-None-Match"] = cached["etag"]
            if "last_modified" in cached:
                req_headers["If-Modified-Since"] = cached["last_modified"]

            try:
                response = await self._client.get(feed_url, headers=req_headers, follow_redirects=True)
            except httpx.RequestError as exc:
                raise TemporaryNetworkError(f"RSS feed network error ({feed_url}): {exc}") from exc

            if response.status_code == 304:
                return []
            if response.status_code == 429:
                retry_after = _parse_optional_int(response.headers.get("retry-after"))
                raise RateLimitError(f"RSS feed rate limited ({feed_url}).", retry_after=retry_after)
            if response.status_code >= 500:
                raise TemporaryNetworkError(f"RSS feed HTTP {response.status_code} ({feed_url})")
            if response.status_code >= 400:
                raise MonitorError(f"RSS feed HTTP {response.status_code} ({feed_url})")

            new_cache: dict[str, str] = {}
            if etag := response.headers.get("etag"):
                new_cache["etag"] = etag
            if last_mod := response.headers.get("last-modified"):
                new_cache["last_modified"] = last_mod
            if new_cache:
                self._feed_cache_headers[feed_url] = new_cache

            return _parse_feed_document(response.text, feed_url)

        results = await asyncio.gather(
            *(_poll_single_feed(url) for url in self.settings.x_rss_feed_urls),
            return_exceptions=True,
        )

        posts: list[RawPost] = []
        errors: list[Exception] = []
        for res in results:
            if isinstance(res, Exception):
                errors.append(res)
            else:
                posts.extend(res)

        if errors and not posts:
            # Propagate the primary error if every configured feed failed.
            first_error = errors[0]
            if isinstance(first_error, MonitorError):
                raise first_error
            raise TemporaryNetworkError(str(first_error))

        for err in errors:
            logger.warning("Partial RSS feed error (continuing with healthy feeds): %s", err)

        return posts

    async def _fetch_via_free_sources(self) -> list[RawPost]:
        """Poll configured zero-cost public search APIs (Reddit PullPush, Arctic Shift, HN)."""
        tasks: list[Any] = []
        for source_name in self.settings.free_sources:
            if source_name == "pullpush":
                tasks.append(self._fetch_pullpush())
            elif source_name == "arctic_shift":
                tasks.append(self._fetch_arctic_shift())
            elif source_name == "hn":
                tasks.append(self._fetch_hn())
            elif source_name == "yahoo_realtime":
                tasks.append(self._fetch_via_yahoo_realtime())
            elif source_name == "bluesky":
                tasks.append(self._fetch_bluesky())

        if not tasks:
            return []

        results = await asyncio.gather(*tasks, return_exceptions=True)
        posts: list[RawPost] = []
        errors: list[Exception] = []
        success_count = 0

        for res in results:
            if isinstance(res, Exception):
                errors.append(res)
            else:
                success_count += 1
                posts.extend(res)

        if success_count == 0 and errors:
            first_error = errors[0]
            if isinstance(first_error, MonitorError):
                raise first_error
            raise TemporaryNetworkError(str(first_error))

        for err in errors:
            logger.warning("Partial free-source error (continuing with healthy sources): %s", err)

        return posts

    async def _fetch_via_yahoo_realtime(self) -> list[RawPost]:
        """Fetch live X search results from Yahoo! JAPAN Realtime Search."""
        headers = {
            "User-Agent": self.settings.user_agent,
            "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
        }
        try:
            resp = await self._client.get(
                self.settings.yahoo_realtime_url,
                headers=headers,
                follow_redirects=True,
            )
        except httpx.RequestError as exc:
            raise TemporaryNetworkError(f"Yahoo Realtime network error: {exc}") from exc

        if resp.status_code == 429:
            retry_after = _parse_optional_int(resp.headers.get("retry-after"))
            raise RateLimitError("Yahoo Realtime rate limit exceeded (HTTP 429).", retry_after=retry_after)
        if resp.status_code >= 500:
            raise TemporaryNetworkError(f"Yahoo Realtime HTTP {resp.status_code}")
        if resp.status_code >= 400:
            raise MonitorError(f"Yahoo Realtime HTTP {resp.status_code}")

        return parse_yahoo_realtime_html(resp.text)

    async def _fetch_pullpush(self) -> list[RawPost]:
        posts: list[RawPost] = []
        endpoints = (
            ("https://api.pullpush.io/reddit/search/submission/", "submission"),
            ("https://api.pullpush.io/reddit/search/comment/", "comment"),
        )
        for url, kind in endpoints:
            try:
                resp = await self._client.get(
                    url,
                    params={"q": "claude.ai/referral", "sort": "desc", "size": 25},
                )
            except httpx.RequestError as exc:
                raise TemporaryNetworkError(f"PullPush network error ({kind}): {exc}") from exc

            if resp.status_code == 429:
                raise RateLimitError("PullPush rate limit exceeded (HTTP 429).", retry_after=60)
            if resp.status_code >= 500:
                raise TemporaryNetworkError(f"PullPush HTTP {resp.status_code} ({kind})")
            if resp.status_code >= 400:
                raise MonitorError(f"PullPush HTTP {resp.status_code} ({kind})")

            try:
                items = (resp.json().get("data")) or []
            except ValueError as exc:
                raise TemporaryNetworkError(f"PullPush invalid JSON ({kind})") from exc

            for item in items:
                if not isinstance(item, dict):
                    continue
                created_utc = item.get("created_utc")
                published_at = _unix_to_iso(created_utc)
                author = str(item.get("author") or "unknown")
                permalink = str(item.get("permalink") or "")
                post_url = (
                    f"https://www.reddit.com{permalink}"
                    if permalink.startswith("/")
                    else str(item.get("full_link") or item.get("url") or "https://www.reddit.com")
                )
                if kind == "submission":
                    text = " ".join(
                        part for part in (item.get("title"), item.get("selftext"), item.get("url")) if isinstance(part, str) and part
                    )
                else:
                    text = str(item.get("body") or "")
                urls = extract_urls_from_text(text)
                if isinstance(item.get("url"), str) and item["url"].startswith(("http://", "https://")) and item["url"] not in urls:
                    urls.insert(0, item["url"])
                posts.append(
                    RawPost(
                        post_id=str(item.get("id") or "") or None,
                        post_url=post_url,
                        author_username=author,
                        text=text,
                        published_at=published_at,
                        candidate_urls=urls,
                        source="reddit_pullpush",
                    )
                )
        return posts

    async def _fetch_arctic_shift(self) -> list[RawPost]:
        posts: list[RawPost] = []
        subreddits = ("ClaudeAI", "ClaudeCode", "referralcodes")
        errors: list[Exception] = []
        success_count = 0

        for subreddit in subreddits:
            try:
                resp = await self._client.get(
                    "https://arctic-shift.photon-reddit.com/api/posts/search",
                    params={
                        "subreddit": subreddit,
                        "query": "claude.ai/referral",
                        "sort": "desc",
                        "limit": 10,
                    },
                )
            except httpx.RequestError as exc:
                errors.append(TemporaryNetworkError(f"Arctic Shift network error ({subreddit}): {exc}"))
                continue

            if resp.status_code == 429:
                errors.append(RateLimitError("Arctic Shift rate limit exceeded (HTTP 429).", retry_after=60))
                continue
            if resp.status_code >= 500 or resp.status_code == 422:
                errors.append(TemporaryNetworkError(f"Arctic Shift HTTP {resp.status_code} ({subreddit})"))
                continue
            if resp.status_code >= 400:
                errors.append(MonitorError(f"Arctic Shift HTTP {resp.status_code} ({subreddit})"))
                continue

            try:
                items = (resp.json().get("data")) or []
            except ValueError as exc:
                errors.append(TemporaryNetworkError(f"Arctic Shift invalid JSON ({subreddit}): {exc}"))
                continue

            success_count += 1
            for item in items:
                if not isinstance(item, dict):
                    continue
                published_at = _unix_to_iso(item.get("created_utc"))
                author = str(item.get("author") or "unknown")
                permalink = str(item.get("permalink") or "")
                post_url = (
                    f"https://www.reddit.com{permalink}"
                    if permalink.startswith("/")
                    else str(item.get("url") or f"https://www.reddit.com/r/{subreddit}")
                )
                text = " ".join(
                    part for part in (item.get("title"), item.get("selftext"), item.get("url")) if isinstance(part, str) and part
                )
                urls = extract_urls_from_text(text)
                if isinstance(item.get("url"), str) and item["url"].startswith(("http://", "https://")) and item["url"] not in urls:
                    urls.insert(0, item["url"])
                posts.append(
                    RawPost(
                        post_id=str(item.get("id") or "") or None,
                        post_url=post_url,
                        author_username=author,
                        text=text,
                        published_at=published_at,
                        candidate_urls=urls,
                        source="reddit_arctic",
                    )
                )

        if success_count == 0 and errors:
            raise errors[0]
        return posts

    async def _fetch_hn(self) -> list[RawPost]:
        try:
            resp = await self._client.get(
                "https://hn.algolia.com/api/v1/search_by_date",
                params={"query": '"claude.ai/referral"', "hitsPerPage": 15},
            )
        except httpx.RequestError as exc:
            raise TemporaryNetworkError(f"HN Algolia network error: {exc}") from exc

        if resp.status_code == 429:
            raise RateLimitError("HN Algolia rate limit exceeded (HTTP 429).", retry_after=60)
        if resp.status_code >= 500:
            raise TemporaryNetworkError(f"HN Algolia HTTP {resp.status_code}")
        if resp.status_code >= 400:
            raise MonitorError(f"HN Algolia HTTP {resp.status_code}")

        try:
            hits = (resp.json().get("hits")) or []
        except ValueError as exc:
            raise TemporaryNetworkError("HN Algolia returned invalid JSON.") from exc

        posts: list[RawPost] = []
        for hit in hits:
            if not isinstance(hit, dict):
                continue
            object_id = str(hit.get("objectID") or "")
            post_url = f"https://news.ycombinator.com/item?id={object_id}" if object_id else "https://news.ycombinator.com"
            author = str(hit.get("author") or "unknown")
            published_at = normalize_timestamp_iso(hit.get("created_at"))
            raw_html_text = " ".join(
                part
                for part in (hit.get("title"), hit.get("story_title"), hit.get("comment_text"), hit.get("story_text"), hit.get("url"))
                if isinstance(part, str) and part
            )
            plain_text = html.unescape(_HTML_TAG_REGEX.sub(" ", raw_html_text)).strip()
            urls = _collect_candidate_urls(plain_text, raw_html_text, hit.get("url"))
            posts.append(
                RawPost(
                    post_id=object_id or None,
                    post_url=post_url,
                    author_username=author,
                    text=plain_text,
                    published_at=published_at,
                    candidate_urls=urls,
                    source="hacker_news",
                )
            )
        return posts

    async def _fetch_bluesky(self) -> list[RawPost]:
        """Fetch latest global posts matching claude.ai/referral from Bluesky public search."""
        try:
            resp = await self._client.get(
                "https://api.bsky.app/xrpc/app.bsky.feed.searchPosts",
                params={"q": "claude.ai/referral", "sort": "latest", "limit": 20},
            )
        except httpx.RequestError as exc:
            raise TemporaryNetworkError(f"Bluesky network error: {exc}") from exc

        if resp.status_code == 429:
            retry_after = _parse_optional_int(resp.headers.get("retry-after"))
            raise RateLimitError("Bluesky rate limit exceeded (HTTP 429).", retry_after=retry_after)
        if resp.status_code >= 500:
            raise TemporaryNetworkError(f"Bluesky HTTP {resp.status_code}")
        if resp.status_code >= 400:
            raise MonitorError(f"Bluesky HTTP {resp.status_code}")

        try:
            items = (resp.json().get("posts")) or []
        except ValueError as exc:
            raise TemporaryNetworkError("Bluesky returned invalid JSON.") from exc

        posts: list[RawPost] = []
        for post in items:
            if not isinstance(post, dict):
                continue
            handle = str((post.get("author") or {}).get("handle") or "unknown").strip().lstrip("@") or "unknown"
            uri = str(post.get("uri") or "")
            rkey = uri.rsplit("/", 1)[-1] if "/app.bsky.feed.post/" in uri else ""
            post_url = (
                f"https://bsky.app/profile/{handle}/post/{rkey}"
                if rkey
                else f"https://bsky.app/profile/{handle}"
            )
            record = post.get("record") or {}
            published_at = normalize_timestamp_iso(record.get("createdAt") or post.get("indexedAt"))
            text = str(record.get("text") or "")

            urls: list[str] = []
            seen_urls: set[str] = set()
            for facet in record.get("facets") or []:
                if not isinstance(facet, dict):
                    continue
                for feat in facet.get("features") or []:
                    if not isinstance(feat, dict):
                        continue
                    f_uri = feat.get("uri")
                    if isinstance(f_uri, str) and f_uri.startswith(("http://", "https://")) and f_uri not in seen_urls:
                        seen_urls.add(f_uri)
                        urls.append(f_uri)

            for container in (record, post):
                ext = (container.get("embed") or {}).get("external") or {}
                ext_uri = ext.get("uri") if isinstance(ext, dict) else None
                if isinstance(ext_uri, str) and ext_uri.startswith(("http://", "https://")) and ext_uri not in seen_urls:
                    seen_urls.add(ext_uri)
                    urls.append(ext_uri)

            for text_url in extract_urls_from_text(text):
                if text_url not in seen_urls:
                    seen_urls.add(text_url)
                    urls.append(text_url)

            posts.append(
                RawPost(
                    post_id=rkey or None,
                    post_url=post_url,
                    author_username=handle,
                    text=text,
                    published_at=published_at,
                    candidate_urls=urls,
                    source="bluesky",
                )
            )
        return posts


def parse_yahoo_realtime_html(html_text: str) -> list[RawPost]:
    """Parse Yahoo! JAPAN Realtime Search HTML (__NEXT_DATA__) into RawPost objects."""
    match = _NEXT_DATA_REGEX.search(html_text or "")
    if match is None:
        raise TemporaryNetworkError("Yahoo Realtime page missing __NEXT_DATA__ payload.")
    try:
        payload = json.loads(match.group(1))
    except ValueError as exc:
        raise TemporaryNetworkError("Yahoo Realtime page returned invalid __NEXT_DATA__ JSON.") from exc

    page_data = (((payload.get("props") or {}).get("pageProps") or {}).get("pageData")) or {}
    timeline = page_data.get("timeline") or {}
    entries = timeline.get("entry") or []
    if not isinstance(entries, list):
        return []

    posts: list[RawPost] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        post_id = str(entry.get("id") or "") or None
        username = str(entry.get("screenName") or "unknown").strip().lstrip("@") or "unknown"
        if post_id and username != "unknown":
            post_url = f"https://x.com/{username}/status/{post_id}"
        else:
            raw_post_url = str(entry.get("url") or "https://x.com").strip()
            parsed = urlparse(raw_post_url)
            post_url = urlunparse((parsed.scheme or "https", parsed.netloc or "x.com", parsed.path, "", "", ""))

        published_at = _unix_to_iso(entry.get("createdAt"))
        text = str(entry.get("displayText") or entry.get("displayTextBody") or "")

        urls: list[str] = []
        seen_urls: set[str] = set()
        for url_obj in entry.get("urls") or []:
            if not isinstance(url_obj, dict):
                continue
            for key in ("expandedUrl", "url"):
                val = url_obj.get(key)
                if isinstance(val, str) and val.startswith(("http://", "https://")) and val not in seen_urls:
                    seen_urls.add(val)
                    urls.append(val)
        for text_url in extract_urls_from_text(text):
            if text_url not in seen_urls:
                seen_urls.add(text_url)
                urls.append(text_url)

        posts.append(
            RawPost(
                post_id=post_id,
                post_url=post_url,
                author_username=username,
                text=text,
                published_at=published_at,
                candidate_urls=urls,
                source="yahoo_realtime",
            )
        )
    return posts


def _unix_to_iso(raw_ts: Any) -> str:
    try:
        ts = float(raw_ts)
        return datetime.fromtimestamp(ts, tz=timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError):
        return normalize_timestamp_iso(None)


def _parse_optional_int(raw: str | None) -> int | None:
    if raw is None:
        return None
    try:
        return int(raw.strip())
    except ValueError:
        return None
