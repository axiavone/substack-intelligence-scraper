"""Substack Intelligence & Newsletter Scraper (Apify Actor).

Pure async httpx scraper optimized for 256MB RAM containers with zero browser
overhead. Supports Substack handles, *.substack.com URLs, and custom domains,
full archive pagination with RSS /feed fallback, HTML-to-Markdown conversion,
creator profile & sponsor contact extraction, incremental Key-Value Store
cursors, honest paywall detection, and fair Pay-Per-Event (PPE) billing.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup, NavigableString, Tag

try:
    from apify import Actor
except ImportError:  # pragma: no cover - allows standalone unit testing without apify installed
    Actor = None  # type: ignore[assignment]

logger = logging.getLogger("substack_intelligence_scraper")
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

# Exact Pay-Per-Event keys matching .actor/pay_per_event.json
EVENT_POST_METADATA = "post-metadata"
EVENT_POST_FULL_CONTENT = "post-full-content"
EVENT_CREATOR_PROFILE = "creator-profile"
EVENT_POST_COMMENT = "post-comment"

DEFAULT_PUBLICATIONS = [
    "noahpinion",
    "https://www.lennysnewsletter.com",
]

ARCHIVE_PAGE_LIMIT = 50
MAX_CONCURRENCY_PER_DOMAIN = 2
DEFAULT_MIN_DELAY_SEC = 0.4
DEFAULT_MAX_DELAY_SEC = 0.9

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/html, application/xml;q=0.9, */*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Cache-Control": "no-cache",
}

EMAIL_REGEX = re.compile(
    r"(?<![A-Za-z0-9._%+-])([A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,24})(?![A-Za-z0-9_%+-])"
)

BLOCKED_EMAIL_DOMAINS = (
    "substack.com",
    "substackinc.com",
    "sentry.io",
    "sentry-next.wixpress.com",
    "wixpress.com",
    "example.com",
    "example.org",
    "cloudflare.com",
    "googleusercontent.com",
    "w3.org",
    "schema.org",
    "apple.com",
)

BLOCKED_EMAIL_LOCAL_PREFIXES = (
    "noreply",
    "no-reply",
    "no_reply",
    "donotreply",
    "do-not-reply",
    "mailer-daemon",
    "postmaster",
    "abuse",
    "bounce",
    "notifications",
    "unsubscribe",
)

SUBSTACK_OWNED_SOCIAL_SLUGS = {
    "substackinc",
    "substack",
    "substackapp",
}

TRACKING_PIXEL_PATTERNS = (
    "/open?",
    "eotrx.substackcdn.com",
    "pixel",
    "beacon",
    "email-open",
    "1x1",
)


def _make_soup(markup: str, parser: str = "lxml") -> BeautifulSoup:
    """Create a BeautifulSoup document with safe fallback if lxml is unavailable."""
    try:
        return BeautifulSoup(markup, parser)
    except Exception:
        fallback = "xml" if parser == "xml" else "html.parser"
        try:
            return BeautifulSoup(markup, fallback)
        except Exception:
            return BeautifulSoup(markup, "html.parser")


def normalize_publication_url(raw: str) -> tuple[str, str]:
    """Normalize a Substack handle, *.substack.com URL, or custom domain.

    Returns:
        (base_url, publication_key)
        - "lenny" -> ("https://lenny.substack.com", "lenny")
        - "@noahpinion" -> ("https://noahpinion.substack.com", "noahpinion")
        - "https://substack.com/@lenny" -> ("https://lenny.substack.com", "lenny")
        - "https://www.lennysnewsletter.com/p/foo" -> ("https://www.lennysnewsletter.com", "www.lennysnewsletter.com")
        - "stratechery.com" -> ("https://stratechery.com", "stratechery.com")
    """
    value = (raw or "").strip()
    if not value:
        raise ValueError("Publication identifier cannot be empty.")

    cleaned = value.lstrip("@").strip()
    if not re.search(r"[./:]", cleaned):
        handle = re.sub(r"[^a-zA-Z0-9-]", "", cleaned).lower()
        if not handle:
            raise ValueError(f"Invalid Substack handle: {raw!r}")
        return f"https://{handle}.substack.com", handle

    candidate = value if re.match(r"^https?://", value, re.IGNORECASE) else f"https://{value}"
    parsed = urlparse(candidate)
    host = (parsed.netloc or "").strip().lower()
    if not host or "." not in host:
        raise ValueError(f"Invalid publication URL or domain: {raw!r}")

    if host in ("substack.com", "www.substack.com"):
        path_parts = [part for part in parsed.path.split("/") if part]
        if path_parts and path_parts[0].startswith("@"):
            handle = re.sub(r"[^a-zA-Z0-9-]", "", path_parts[0].lstrip("@")).lower()
            if handle:
                return f"https://{handle}.substack.com", handle
        raise ValueError(f"Unsupported root Substack URL without publication handle: {raw!r}")

    scheme = parsed.scheme.lower() if parsed.scheme.lower() in ("http", "https") else "https"
    base_url = f"{scheme}://{host}"

    if host.endswith(".substack.com"):
        subdomain = host[: -len(".substack.com")].strip(".")
        pub_key = subdomain or host
    else:
        pub_key = host

    return base_url, pub_key


def sanitize_cursor_key(pub_key: str) -> str:
    """Build a Key-Value Store safe cursor key for a publication."""
    safe = re.sub(r"[^a-zA-Z0-9._-]", "_", pub_key.lower()).strip("_")
    return f"cursor_{safe[:120]}"


def parse_iso_datetime(value: str | None) -> datetime | None:
    """Parse ISO-8601 or RFC-2822 timestamps into UTC datetime."""
    if not value:
        return None
    raw = value.strip()
    if not raw:
        return None
    try:
        if len(raw) == 10 and re.match(r"^\d{4}-\d{2}-\d{2}$", raw):
            return datetime.strptime(raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        normalized = raw.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        try:
            dt = parsedate_to_datetime(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except Exception:
            return None


def _is_tracking_pixel(img: Tag) -> bool:
    """Detect 1x1 tracking pixels and email open beacons."""
    src = (img.get("src") or "").strip().lower()
    if any(pattern in src for pattern in TRACKING_PIXEL_PATTERNS):
        return True
    width = str(img.get("width") or "").strip().rstrip("px")
    height = str(img.get("height") or "").strip().rstrip("px")
    if width in ("0", "1") or height in ("0", "1"):
        return True
    style = str(img.get("style") or "").lower().replace(" ", "")
    if "display:none" in style or "width:1px" in style or "height:1px" in style:
        return True
    return False


def _render_inline(node: Any) -> str:
    """Recursively render inline HTML elements into Markdown."""
    if isinstance(node, NavigableString):
        text = str(node)
        return re.sub(r"[ \t\r\n]+", " ", text)

    if not isinstance(node, Tag):
        return ""

    name = node.name.lower()
    if name in ("script", "style", "noscript", "iframe", "svg", "button", "form"):
        return ""
    if name == "br":
        return "\n"
    if name == "img":
        if _is_tracking_pixel(node):
            return ""
        src = (node.get("src") or node.get("data-src") or "").strip()
        alt = (node.get("alt") or "").strip()
        return f"![{alt}]({src})" if src else ""

    inner = "".join(_render_inline(child) for child in node.children)
    if name in ("strong", "b"):
        stripped = inner.strip()
        return f"**{stripped}**" if stripped else ""
    if name in ("em", "i"):
        stripped = inner.strip()
        return f"*{stripped}*" if stripped else ""
    if name in ("del", "s"):
        stripped = inner.strip()
        return f"~~{stripped}~~" if stripped else ""
    if name == "code":
        code_text = node.get_text()
        return f"`{code_text}`" if code_text else ""
    if name == "a":
        href = (node.get("href") or "").strip()
        label = inner.strip()
        if not href or href.startswith("javascript:"):
            return label
        if not label:
            return href
        if label == href:
            return href
        return f"[{label}]({href})"

    return inner


def _render_list(list_tag: Tag, indent: int = 0) -> str:
    """Render <ul> or <ol> elements including nested sublists."""
    ordered = list_tag.name.lower() == "ol"
    lines: list[str] = []
    index = 1
    prefix_space = "  " * indent

    for li in list_tag.find_all("li", recursive=False):
        nested_blocks: list[str] = []
        inline_parts: list[str] = []
        for child in li.children:
            if isinstance(child, Tag) and child.name.lower() in ("ul", "ol"):
                nested_blocks.append(_render_list(child, indent + 1))
            elif isinstance(child, Tag) and child.name.lower() == "p":
                text = "".join(_render_inline(c) for c in child.children).strip()
                if text:
                    inline_parts.append(text)
            else:
                inline_parts.append(_render_inline(child))

        item_text = re.sub(r" +", " ", "".join(inline_parts)).strip()
        bullet = f"{index}." if ordered else "-"
        if item_text:
            lines.append(f"{prefix_space}{bullet} {item_text}")
            index += 1
        for nested in nested_blocks:
            if nested:
                lines.append(nested)

    return "\n".join(lines)


def _render_blocks(container: Tag) -> list[str]:
    """Convert block-level HTML tags into clean Markdown blocks."""
    blocks: list[str] = []

    for child in container.children:
        if isinstance(child, NavigableString):
            text = re.sub(r"\s+", " ", str(child)).strip()
            if text:
                blocks.append(text)
            continue

        if not isinstance(child, Tag):
            continue

        name = child.name.lower()
        if name in ("script", "style", "noscript", "iframe", "svg", "form", "button"):
            continue

        classes = " ".join(child.get("class") or []).lower()
        if any(
            skip in classes
            for skip in (
                "subscription-widget",
                "subscribe-widget",
                "captioned-button-wrap",
                "button-wrapper",
                "share-dialog",
                "paywall",
            )
        ):
            continue

        if name in ("h1", "h2", "h3", "h4", "h5", "h6"):
            level = int(name[1])
            heading = "".join(_render_inline(c) for c in child.children).strip()
            if heading:
                blocks.append(f"{'#' * level} {heading}")
        elif name == "p":
            para = "".join(_render_inline(c) for c in child.children).strip()
            para = re.sub(r" *\n *", "\n", para)
            if para:
                blocks.append(para)
        elif name in ("ul", "ol"):
            rendered = _render_list(child)
            if rendered:
                blocks.append(rendered)
        elif name == "blockquote":
            sub_blocks = _render_blocks(child)
            if sub_blocks:
                quoted_lines: list[str] = []
                for idx, sub in enumerate(sub_blocks):
                    for line in sub.splitlines():
                        quoted_lines.append(f"> {line}" if line.strip() else ">")
                    if idx < len(sub_blocks) - 1:
                        quoted_lines.append(">")
                blocks.append("\n".join(quoted_lines))
        elif name == "pre":
            code_tag = child.find("code")
            lang = ""
            if code_tag:
                for cls in code_tag.get("class") or []:
                    if cls.startswith("language-"):
                        lang = cls[len("language-") :]
                        break
                code_body = code_tag.get_text()
            else:
                code_body = child.get_text()
            code_body = code_body.strip("\n")
            blocks.append(f"```{lang}\n{code_body}\n```")
        elif name == "hr":
            blocks.append("---")
        elif name == "figure":
            img = child.find("img")
            figcaption = child.find("figcaption")
            fig_lines: list[str] = []
            if img and not _is_tracking_pixel(img):
                src = (img.get("src") or img.get("data-src") or "").strip()
                alt = (img.get("alt") or "").strip()
                if src:
                    fig_lines.append(f"![{alt}]({src})")
            if figcaption:
                cap = "".join(_render_inline(c) for c in figcaption.children).strip()
                if cap:
                    fig_lines.append(f"*{cap}*")
            if fig_lines:
                blocks.append("\n".join(fig_lines))
        elif name == "img":
            if not _is_tracking_pixel(child):
                src = (child.get("src") or child.get("data-src") or "").strip()
                alt = (child.get("alt") or "").strip()
                if src:
                    blocks.append(f"![{alt}]({src})")
        elif name in ("div", "section", "article", "main", "header", "footer"):
            blocks.extend(_render_blocks(child))
        else:
            fallback = "".join(_render_inline(c) for c in child.children).strip()
            if fallback:
                blocks.append(fallback)

    return blocks


def html_to_markdown(html: str | None) -> tuple[str, str]:
    """Convert newsletter HTML into clean LLM/RAG-ready Markdown and plain text."""
    if not html or not html.strip():
        return "", ""

    soup = _make_soup(html, "lxml")

    for tag in soup.find_all(["script", "style", "noscript", "iframe", "svg"]):
        tag.decompose()
    for img in list(soup.find_all("img")):
        if _is_tracking_pixel(img):
            img.decompose()

    root: Tag = soup.body if soup.body else soup
    blocks = _render_blocks(root)
    markdown = "\n\n".join(b for b in blocks if b.strip())
    markdown = re.sub(r"\n{3,}", "\n\n", markdown).strip()

    plain_lines = [line.strip() for line in root.get_text(separator="\n").splitlines()]
    plain_text = "\n".join(line for line in plain_lines if line)
    plain_text = re.sub(r"\n{3,}", "\n\n", plain_text).strip()
    return markdown, plain_text


def _is_valid_public_email(email: str) -> bool:
    """Filter out system, noreply, tracking, and Substack platform emails."""
    lower = email.strip().lower()
    if "@" not in lower or len(lower) > 120:
        return False
    local, domain = lower.rsplit("@", 1)
    if any(local.startswith(prefix) for prefix in BLOCKED_EMAIL_LOCAL_PREFIXES):
        return False
    if any(domain == blocked or domain.endswith(f".{blocked}") for blocked in BLOCKED_EMAIL_DOMAINS):
        return False
    if domain.endswith((".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".js", ".css")):
        return False
    return True


def extract_emails_and_socials(html: str, base_url: str) -> tuple[list[str], dict[str, str]]:
    """Extract public business/sponsor emails and social links from /about HTML."""
    soup = _make_soup(html or "", "lxml")
    base_host = urlparse(base_url).netloc.lower()

    found_emails: list[str] = []
    seen_emails: set[str] = set()

    def add_email(candidate: str) -> None:
        cleaned = candidate.strip().strip(".,;:()[]<>\"'").lower()
        if cleaned and cleaned not in seen_emails and _is_valid_public_email(cleaned):
            seen_emails.add(cleaned)
            found_emails.append(cleaned)

    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if href.lower().startswith("mailto:"):
            addr = href[7:].split("?", 1)[0]
            add_email(addr)

    for noise in soup.find_all(["script", "style", "noscript"]):
        noise.decompose()
    visible_text = soup.get_text(separator=" ")
    for match in EMAIL_REGEX.findall(visible_text):
        add_email(match)

    socials: dict[str, str] = {}
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith(("#", "mailto:", "javascript:")):
            continue
        full_url = urljoin(base_url, href)
        parsed = urlparse(full_url)
        host = parsed.netloc.lower().removeprefix("www.")
        path_slug = parsed.path.strip("/").split("/")[0].lower() if parsed.path.strip("/") else ""

        if host in ("twitter.com", "x.com"):
            if path_slug and path_slug not in SUBSTACK_OWNED_SOCIAL_SLUGS and path_slug not in ("intent", "share", "home"):
                socials.setdefault("twitter", full_url)
        elif host == "linkedin.com" or host.endswith(".linkedin.com"):
            if path_slug not in SUBSTACK_OWNED_SOCIAL_SLUGS:
                socials.setdefault("linkedin", full_url)
        elif host in ("youtube.com", "youtu.be"):
            if path_slug not in SUBSTACK_OWNED_SOCIAL_SLUGS:
                socials.setdefault("youtube", full_url)
        elif host == "instagram.com":
            if path_slug not in SUBSTACK_OWNED_SOCIAL_SLUGS:
                socials.setdefault("instagram", full_url)
        elif host == "github.com":
            if path_slug not in SUBSTACK_OWNED_SOCIAL_SLUGS:
                socials.setdefault("github", full_url)
        elif host == "threads.net":
            socials.setdefault("threads", full_url)
        elif host == "bsky.app":
            socials.setdefault("bluesky", full_url)
        elif (
            parsed.scheme in ("http", "https")
            and host
            and host != base_host.removeprefix("www.")
            and not host.endswith("substack.com")
            and not host.endswith("substackcdn.com")
            and host not in ("apple.com", "play.google.com", "stripe.com")
        ):
            socials.setdefault("website", full_url)

    return found_emails, socials


def normalize_audience(raw_audience: str | None) -> tuple[str, bool]:
    """Normalize Substack audience string and determine honest paywall flag."""
    value = (raw_audience or "everyone").strip().lower()
    if value in ("only_paid", "paid", "subscribers"):
        return "only_paid", True
    if value in ("founding", "only_founding"):
        return "founding", True
    return "everyone", False


@dataclass
class BillingManager:
    """Fair Pay-Per-Event billing guard with safe local-mode fallback."""

    charged_events: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    charged_post_keys: set[str] = field(default_factory=set)
    charged_profile_keys: set[str] = field(default_factory=set)
    local_fallback: bool = False

    async def _charge(self, event_name: str, count: int = 1) -> None:
        if count <= 0:
            return
        self.charged_events[event_name] += count
        if Actor is None or self.local_fallback:
            return
        charge_fn = getattr(Actor, "charge", None)
        if charge_fn is None:
            self.local_fallback = True
            return
        try:
            await charge_fn(event_name=event_name, count=count)
        except Exception as exc:
            logger.debug("Actor.charge unavailable in local mode (%s); continuing.", exc)
            self.local_fallback = True

    async def charge_post(self, post_key: str, *, full_content_delivered: bool) -> str | None:
        """Charge strictly once per delivered post (never double-charged)."""
        if post_key in self.charged_post_keys:
            return None
        self.charged_post_keys.add(post_key)
        event = EVENT_POST_FULL_CONTENT if full_content_delivered else EVENT_POST_METADATA
        await self._charge(event, 1)
        return event

    async def charge_creator_profile(self, pub_key: str) -> str | None:
        """Charge once per delivered publication creator profile."""
        if pub_key in self.charged_profile_keys:
            return None
        self.charged_profile_keys.add(pub_key)
        await self._charge(EVENT_CREATOR_PROFILE, 1)
        return EVENT_CREATOR_PROFILE

    async def charge_comments(self, count: int) -> None:
        """Charge once per delivered comment."""
        if count > 0:
            await self._charge(EVENT_POST_COMMENT, count)


class ResilientHttpClient:
    """Async HTTP client with per-domain concurrency cap, jittered delays,
    429/5xx exponential backoff, and direct-first Apify Proxy fallback.
    """

    def __init__(
        self,
        *,
        proxy_url: str | None = None,
        min_delay: float = DEFAULT_MIN_DELAY_SEC,
        max_delay: float = DEFAULT_MAX_DELAY_SEC,
        max_retries: int = 3,
        base_backoff: float = 1.0,
        timeout_seconds: float = 20.0,
        direct_client: httpx.AsyncClient | None = None,
        proxy_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.proxy_url = proxy_url
        self.min_delay = min_delay
        self.max_delay = max_delay
        self.max_retries = max_retries
        self.base_backoff = base_backoff
        self._timeout = httpx.Timeout(timeout_seconds, connect=10.0)
        self._domain_semaphores: dict[str, asyncio.Semaphore] = {}
        self._owns_direct = direct_client is None
        self._owns_proxy = proxy_client is None
        self._direct_client = direct_client or httpx.AsyncClient(
            headers=DEFAULT_HEADERS,
            timeout=self._timeout,
            follow_redirects=True,
        )
        self._proxy_client = proxy_client
        self.proxy_used_count = 0

    async def __aenter__(self) -> "ResilientHttpClient":
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_direct:
            await self._direct_client.aclose()
        if self._proxy_client is not None and self._owns_proxy:
            await self._proxy_client.aclose()

    def _get_semaphore(self, url: str) -> asyncio.Semaphore:
        host = urlparse(url).netloc.lower() or "default"
        if host not in self._domain_semaphores:
            self._domain_semaphores[host] = asyncio.Semaphore(MAX_CONCURRENCY_PER_DOMAIN)
        return self._domain_semaphores[host]

    def _get_or_create_proxy_client(self) -> httpx.AsyncClient | None:
        if self._proxy_client is not None:
            return self._proxy_client
        if not self.proxy_url:
            return None
        self._proxy_client = httpx.AsyncClient(
            headers=DEFAULT_HEADERS,
            timeout=self._timeout,
            follow_redirects=True,
            proxy=self.proxy_url,
        )
        return self._proxy_client

    async def _polite_sleep(self) -> None:
        if self.max_delay > 0:
            delay = random.uniform(self.min_delay, self.max_delay)
            await asyncio.sleep(delay)

    def _compute_backoff(self, attempt: int, response: httpx.Response | None) -> float:
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after:
                try:
                    return min(max(float(retry_after), 0.1), 30.0)
                except ValueError:
                    pass
        jitter = random.uniform(0.0, 0.25 * self.base_backoff)
        return min(self.base_backoff * (2**attempt) + jitter, 30.0)

    async def get(self, url: str, *, params: dict[str, Any] | None = None) -> httpx.Response:
        """Perform a polite, resilient GET request.

        Direct HTTP is always attempted first. Apify Proxy is only engaged if
        direct HTTP returns HTTP 403 or exhausts retries on HTTP 429 and a
        proxy URL is configured.
        """
        sem = self._get_semaphore(url)
        async with sem:
            await self._polite_sleep()
            last_response: httpx.Response | None = None
            last_error: Exception | None = None
            should_escalate_to_proxy = False

            for attempt in range(self.max_retries + 1):
                try:
                    resp = await self._direct_client.get(url, params=params)
                    last_response = resp
                    if resp.status_code == 403:
                        should_escalate_to_proxy = True
                        break
                    if resp.status_code == 429:
                        if attempt < self.max_retries:
                            await asyncio.sleep(self._compute_backoff(attempt, resp))
                            continue
                        should_escalate_to_proxy = True
                        break
                    if resp.status_code >= 500:
                        if attempt < self.max_retries:
                            await asyncio.sleep(self._compute_backoff(attempt, resp))
                            continue
                        break
                    return resp
                except (httpx.TimeoutException, httpx.TransportError) as exc:
                    last_error = exc
                    if attempt < self.max_retries:
                        await asyncio.sleep(self._compute_backoff(attempt, None))
                        continue
                    break

            if should_escalate_to_proxy:
                proxy_client = self._get_or_create_proxy_client()
                if proxy_client is not None:
                    self.proxy_used_count += 1
                    logger.info("Escalating blocked request to Apify Proxy: %s", url)
                    for attempt in range(2):
                        try:
                            proxy_resp = await proxy_client.get(url, params=params)
                            if proxy_resp.status_code in (429, 500, 502, 503, 504) and attempt == 0:
                                await asyncio.sleep(self._compute_backoff(attempt, proxy_resp))
                                continue
                            return proxy_resp
                        except (httpx.TimeoutException, httpx.TransportError) as exc:
                            last_error = exc
                            if attempt == 0:
                                await asyncio.sleep(self._compute_backoff(attempt, None))

            if last_response is not None:
                return last_response
            assert last_error is not None
            raise last_error


def _parse_rss_feed(xml_text: str, base_url: str, pub_key: str) -> list[dict[str, Any]]:
    """Parse Substack /feed RSS XML into normalized raw post dicts."""
    soup = _make_soup(xml_text, "xml")
    items = soup.find_all("item")
    posts: list[dict[str, Any]] = []

    for item in items:
        title = item.find("title").get_text(strip=True) if item.find("title") else ""
        link = item.find("link").get_text(strip=True) if item.find("link") else ""
        guid = item.find("guid").get_text(strip=True) if item.find("guid") else link
        pub_date_raw = item.find("pubDate").get_text(strip=True) if item.find("pubDate") else ""
        pub_dt = parse_iso_datetime(pub_date_raw)
        pub_date_iso = pub_dt.isoformat() if pub_dt else ""

        creator_tag = item.find("dc:creator") or item.find("creator") or item.find("author")
        author_name = creator_tag.get_text(strip=True) if creator_tag else ""

        desc_tag = item.find("description")
        description = desc_tag.get_text(strip=True) if desc_tag else ""

        content_tag = item.find("content:encoded") or item.find("encoded")
        body_html = content_tag.get_text() if content_tag else ""

        slug = ""
        if link:
            parts = [p for p in urlparse(link).path.split("/") if p]
            if len(parts) >= 2 and parts[0] == "p":
                slug = parts[1]
            elif parts:
                slug = parts[-1]

        posts.append(
            {
                "id": guid or link or slug,
                "slug": slug,
                "title": title,
                "subtitle": description,
                "description": description,
                "canonical_url": link or f"{base_url}/p/{slug}",
                "post_date": pub_date_iso,
                "audience": "everyone",
                "body_html": body_html,
                "truncated_body_text": description,
                "reaction_count": 0,
                "comment_count": 0,
                "publishedBylines": [{"name": author_name}] if author_name else [],
                "source": "rss_feed",
                "publication": pub_key,
            }
        )

    return posts


def _extract_preloads_json(html: str) -> dict[str, Any]:
    """Safely extract window._preloads JSON payload embedded in Substack HTML."""
    match = re.search(r'window\._preloads\s*=\s*JSON\.parse\("(.+?)"\)', html)
    if not match:
        return {}
    try:
        unescaped = json.loads(f'"{match.group(1)}"')
        data = json.loads(unescaped)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


async def fetch_creator_profile(
    http: ResilientHttpClient,
    base_url: str,
    pub_key: str,
) -> dict[str, Any] | None:
    """Fetch publication metadata and /about page to extract creator intelligence."""
    about_url = f"{base_url}/about"
    try:
        resp = await http.get(about_url)
    except Exception as exc:
        logger.warning("Failed to fetch /about for %s: %s", base_url, exc)
        return None

    if resp.status_code != 200 or not resp.text.strip():
        return None

    html = resp.text
    soup = _make_soup(html, "lxml")
    preloads = _extract_preloads_json(html)
    pub_meta = preloads.get("pub") if isinstance(preloads.get("pub"), dict) else {}

    og_title = soup.find("meta", property="og:title")
    og_desc = soup.find("meta", property="og:description")
    meta_desc = soup.find("meta", attrs={"name": "description"})

    name = (
        pub_meta.get("name")
        or (og_title.get("content") if og_title else None)
        or (soup.title.get_text(strip=True) if soup.title else None)
        or pub_key
    )
    tagline = (
        pub_meta.get("hero_text")
        or (og_desc.get("content") if og_desc else None)
        or (meta_desc.get("content") if meta_desc else None)
        or ""
    )

    authors: list[dict[str, Any]] = []
    seen_author_names: set[str] = set()
    raw_contributors = pub_meta.get("contributors") or preloads.get("contributors") or []
    if isinstance(raw_contributors, list):
        for contrib in raw_contributors:
            if not isinstance(contrib, dict):
                continue
            a_name = (contrib.get("name") or "").strip()
            if a_name and a_name.lower() not in seen_author_names:
                seen_author_names.add(a_name.lower())
                authors.append(
                    {
                        "name": a_name,
                        "handle": contrib.get("handle") or "",
                        "bio": (contrib.get("bio") or "").strip(),
                        "photoUrl": contrib.get("photo_url") or "",
                    }
                )

    if not authors:
        for heading in soup.select(".about-page-people h4, .people-list h4, [data-testid='author-name']"):
            a_name = heading.get_text(strip=True)
            if a_name and a_name.lower() not in seen_author_names:
                seen_author_names.add(a_name.lower())
                bio_el = heading.find_next("p")
                authors.append(
                    {
                        "name": a_name,
                        "handle": "",
                        "bio": bio_el.get_text(strip=True) if bio_el else "",
                        "photoUrl": "",
                    }
                )

    emails, social_links = extract_emails_and_socials(html, base_url)
    about_md, about_text = html_to_markdown(html)

    return {
        "recordType": "creator_profile",
        "publication": pub_key,
        "publicationName": str(name).strip(),
        "title": f"{str(name).strip()} — Creator Profile",
        "tagline": str(tagline).strip(),
        "audience": "everyone",
        "publishedAt": datetime.now(timezone.utc).isoformat(),
        "likes": 0,
        "comments": 0,
        "url": about_url,
        "baseUrl": base_url,
        "authors": authors,
        "emails": emails,
        "socialLinks": social_links,
        "aboutSummary": about_text[:1500],
        "aboutMarkdown": about_md[:2500],
    }


async def fetch_post_comments(
    http: ResilientHttpClient,
    base_url: str,
    pub_key: str,
    post_id: str,
    post_title: str,
    post_url: str,
    max_comments: int,
) -> list[dict[str, Any]]:
    """Fetch reader comments for a post up to max_comments."""
    if not post_id or not str(post_id).isdigit() or max_comments <= 0:
        return []

    url = f"{base_url}/api/v1/post/{post_id}/comments"
    try:
        resp = await http.get(
            url,
            params={"token": "", "all_comments": "true", "sort": "best_first"},
        )
    except Exception as exc:
        logger.warning("Failed to fetch comments for post %s: %s", post_id, exc)
        return []

    if resp.status_code != 200:
        return []

    try:
        payload = resp.json()
    except Exception:
        return []

    raw_comments = payload.get("comments") if isinstance(payload, dict) else payload
    if not isinstance(raw_comments, list):
        return []

    collected: list[dict[str, Any]] = []

    def walk(nodes: list[dict[str, Any]], parent_id: str | None = None) -> None:
        for node in nodes:
            if len(collected) >= max_comments:
                return
            if not isinstance(node, dict) or node.get("deleted"):
                continue
            comment_id = str(node.get("id") or "")
            body_text = (node.get("body") or "").strip()
            if not comment_id and not body_text:
                continue
            collected.append(
                {
                    "recordType": "comment",
                    "publication": pub_key,
                    "postId": str(post_id),
                    "commentId": comment_id,
                    "parentCommentId": parent_id,
                    "title": f"Comment on: {post_title}",
                    "author": node.get("name") or node.get("handle") or "Anonymous",
                    "authorHandle": node.get("handle") or "",
                    "body": body_text,
                    "audience": "everyone",
                    "publishedAt": node.get("date") or "",
                    "likes": int(node.get("reaction_count") or 0),
                    "comments": len(node.get("children") or []),
                    "url": f"{post_url}/comment/{comment_id}" if comment_id else post_url,
                }
            )
            children = node.get("children") or []
            if isinstance(children, list) and children and len(collected) < max_comments:
                walk(children, parent_id=comment_id or parent_id)

    walk(raw_comments)
    return collected


async def fetch_publication_posts(
    http: ResilientHttpClient,
    base_url: str,
    pub_key: str,
    *,
    max_posts: int,
    published_after: datetime | None = None,
    cursor: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """Paginate through /api/v1/archive with automatic RSS /feed fallback."""
    collected: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    offset = 0
    cursor_post_id = str(cursor.get("latestPostId") or "") if cursor else ""
    cursor_url = str(cursor.get("latestPostUrl") or "") if cursor else ""
    cursor_dt = parse_iso_datetime(cursor.get("latestPostDate")) if cursor else None

    source_used = "archive_api"

    while len(collected) < max_posts:
        remaining = max_posts - len(collected)
        limit = min(ARCHIVE_PAGE_LIMIT, max(remaining, 1))
        archive_url = f"{base_url}/api/v1/archive"
        batch: list[dict[str, Any]] | None = None

        try:
            resp = await http.get(
                archive_url,
                params={"sort": "new", "offset": offset, "limit": limit},
            )
            if resp.status_code == 200:
                parsed = resp.json()
                if isinstance(parsed, list):
                    batch = parsed
        except Exception as exc:
            logger.warning("Archive API error for %s at offset %s: %s", base_url, offset, exc)

        if batch is None:
            if offset == 0:
                logger.info("Archive API unavailable for %s; falling back to /feed RSS.", base_url)
                try:
                    feed_resp = await http.get(f"{base_url}/feed")
                    if feed_resp.status_code == 200 and feed_resp.text.strip():
                        batch = _parse_rss_feed(feed_resp.text, base_url, pub_key)
                        source_used = "rss_feed"
                    else:
                        return [], "failed"
                except Exception as exc:
                    logger.warning("RSS /feed fallback failed for %s: %s", base_url, exc)
                    return [], "failed"
            else:
                break

        if not batch:
            break

        stop_pagination = False
        for raw_post in batch:
            if not isinstance(raw_post, dict):
                continue
            post_id = str(raw_post.get("id") or raw_post.get("slug") or "")
            canonical_url = str(raw_post.get("canonical_url") or "")
            dedup_key = post_id or canonical_url
            if not dedup_key or dedup_key in seen_ids:
                continue

            post_dt = parse_iso_datetime(raw_post.get("post_date"))
            is_pinned = bool(raw_post.get("is_pinned") or raw_post.get("pinned"))

            if cursor:
                if (cursor_post_id and post_id == cursor_post_id) or (
                    cursor_url and canonical_url and canonical_url == cursor_url
                ):
                    stop_pagination = True
                    break
                if cursor_dt and post_dt and post_dt <= cursor_dt and not is_pinned:
                    stop_pagination = True
                    break

            if published_after and post_dt and post_dt < published_after:
                if not is_pinned:
                    stop_pagination = True
                    break
                continue

            seen_ids.add(dedup_key)
            collected.append(raw_post)
            if len(collected) >= max_posts:
                stop_pagination = True
                break

        if stop_pagination or source_used == "rss_feed":
            break

        offset += len(batch)
        if len(batch) < limit:
            break

    return collected, source_used


def build_post_record(
    raw_post: dict[str, Any],
    *,
    base_url: str,
    pub_key: str,
    include_full_content: bool,
    detail_html: str | None = None,
) -> tuple[dict[str, Any], bool]:
    """Normalize a Substack post record and determine if full content was delivered."""
    audience, is_paywalled = normalize_audience(raw_post.get("audience"))
    slug = str(raw_post.get("slug") or "")
    post_id = str(raw_post.get("id") or slug)
    url = str(raw_post.get("canonical_url") or (f"{base_url}/p/{slug}" if slug else base_url))

    bylines = raw_post.get("publishedBylines") or []
    authors = [
        b.get("name")
        for b in bylines
        if isinstance(b, dict) and b.get("name")
    ]

    raw_html = detail_html if detail_html is not None else raw_post.get("body_html")
    truncated_preview = str(
        raw_post.get("truncated_body_text")
        or raw_post.get("description")
        or raw_post.get("subtitle")
        or ""
    ).strip()

    markdown = ""
    plain_text = ""
    full_content_delivered = False
    content_scope = "metadata_only"

    if include_full_content:
        if is_paywalled:
            if raw_html:
                markdown, plain_text = html_to_markdown(raw_html)
            else:
                markdown = truncated_preview
                plain_text = truncated_preview
            content_scope = "paywalled_preview"
            full_content_delivered = False
        else:
            if raw_html:
                markdown, plain_text = html_to_markdown(raw_html)
                if markdown or plain_text:
                    full_content_delivered = True
                    content_scope = "full_content"
            elif truncated_preview:
                markdown = truncated_preview
                plain_text = truncated_preview
                content_scope = "preview_only"

    word_count = len(plain_text.split()) if plain_text else int(raw_post.get("wordcount") or 0)

    record = {
        "recordType": "post",
        "publication": pub_key,
        "postId": post_id,
        "slug": slug,
        "title": str(raw_post.get("title") or "").strip(),
        "subtitle": str(raw_post.get("subtitle") or raw_post.get("description") or "").strip(),
        "authors": authors,
        "audience": audience,
        "isPaywalled": is_paywalled,
        "contentScope": content_scope,
        "publishedAt": str(raw_post.get("post_date") or ""),
        "likes": int(raw_post.get("reaction_count") or 0),
        "comments": int(raw_post.get("comment_count") or 0),
        "wordCount": word_count,
        "url": url,
        "coverImage": raw_post.get("cover_image") or "",
        "previewText": truncated_preview,
        "markdown": markdown if include_full_content else "",
        "plainText": plain_text if include_full_content else "",
        "source": raw_post.get("source") or "archive_api",
    }

    return record, full_content_delivered


async def scrape_publication(
    raw_publication: str,
    *,
    http: ResilientHttpClient,
    billing: BillingManager,
    push_data: Any,
    kv_get: Any,
    kv_set: Any,
    max_posts: int = 20,
    include_full_content: bool = True,
    include_creator_profile: bool = True,
    include_comments: bool = False,
    max_comments_per_post: int = 20,
    only_new_posts: bool = False,
    published_after: datetime | None = None,
    reset_cursor: bool = False,
    global_seen_keys: set[str] | None = None,
) -> dict[str, Any]:
    """Orchestrate scraping, deduplication, cursor persistence, and fair PPE billing for one publication."""
    seen_keys = global_seen_keys if global_seen_keys is not None else set()
    base_url, pub_key = normalize_publication_url(raw_publication)
    cursor_key = sanitize_cursor_key(pub_key)

    existing_cursor: dict[str, Any] | None = None
    if reset_cursor:
        await kv_set(cursor_key, None)
    elif only_new_posts:
        loaded = await kv_get(cursor_key)
        if isinstance(loaded, dict):
            existing_cursor = loaded

    summary = {
        "publication": pub_key,
        "baseUrl": base_url,
        "postsDelivered": 0,
        "commentsDelivered": 0,
        "profileDelivered": False,
        "source": "archive_api",
    }

    if include_creator_profile:
        profile = await fetch_creator_profile(http, base_url, pub_key)
        if profile is not None:
            profile_dedup = f"creator_profile:{pub_key}"
            if profile_dedup not in seen_keys:
                seen_keys.add(profile_dedup)
                await push_data(profile)
                await billing.charge_creator_profile(pub_key)
                summary["profileDelivered"] = True

    raw_posts, source_used = await fetch_publication_posts(
        http,
        base_url,
        pub_key,
        max_posts=max_posts,
        published_after=published_after,
        cursor=existing_cursor if only_new_posts else None,
    )
    summary["source"] = source_used

    if not raw_posts:
        return summary

    newest_delivered: dict[str, Any] | None = None

    for raw_post in raw_posts:
        audience, is_paywalled = normalize_audience(raw_post.get("audience"))
        detail_html: str | None = raw_post.get("body_html")

        slug = str(raw_post.get("slug") or "")
        if include_full_content and not is_paywalled and not detail_html and slug:
            try:
                post_resp = await http.get(f"{base_url}/api/v1/posts/{slug}")
                if post_resp.status_code == 200:
                    post_json = post_resp.json()
                    if isinstance(post_json, dict):
                        detail_html = post_json.get("body_html")
                        if not raw_post.get("publishedBylines") and post_json.get("publishedBylines"):
                            raw_post["publishedBylines"] = post_json["publishedBylines"]
            except Exception as exc:
                logger.warning("Detail fetch failed for %s/p/%s: %s", base_url, slug, exc)

        record, full_content_delivered = build_post_record(
            raw_post,
            base_url=base_url,
            pub_key=pub_key,
            include_full_content=include_full_content,
            detail_html=detail_html,
        )

        post_dedup_key = f"post:{record['postId'] or record['url']}"
        if post_dedup_key in seen_keys:
            continue
        seen_keys.add(post_dedup_key)

        await push_data(record)
        await billing.charge_post(post_dedup_key, full_content_delivered=full_content_delivered)
        summary["postsDelivered"] += 1

        if newest_delivered is None:
            newest_delivered = record
        else:
            curr_dt = parse_iso_datetime(record.get("publishedAt"))
            best_dt = parse_iso_datetime(newest_delivered.get("publishedAt"))
            if curr_dt and (best_dt is None or curr_dt > best_dt):
                newest_delivered = record

        if include_comments and max_comments_per_post > 0:
            comments = await fetch_post_comments(
                http,
                base_url,
                pub_key,
                record["postId"],
                record["title"],
                record["url"],
                max_comments=max_comments_per_post,
            )
            delivered_comments: list[dict[str, Any]] = []
            for comment in comments:
                c_key = f"comment:{record['postId']}:{comment['commentId']}"
                if c_key not in seen_keys:
                    seen_keys.add(c_key)
                    delivered_comments.append(comment)

            if delivered_comments:
                await push_data(delivered_comments)
                await billing.charge_comments(len(delivered_comments))
                summary["commentsDelivered"] += len(delivered_comments)

    if newest_delivered is not None and (only_new_posts or reset_cursor):
        await kv_set(
            cursor_key,
            {
                "latestPostId": newest_delivered["postId"],
                "latestPostDate": newest_delivered["publishedAt"],
                "latestPostUrl": newest_delivered["url"],
                "updatedAt": datetime.now(timezone.utc).isoformat(),
            },
        )

    return summary


async def main() -> None:
    """Apify Actor entry point."""
    if Actor is None:
        raise RuntimeError("apify package is required to execute Actor.main().")

    async with Actor:
        actor_input = await Actor.get_input() or {}
        publications = actor_input.get("publications") or DEFAULT_PUBLICATIONS
        if isinstance(publications, str):
            publications = [publications]

        max_posts = max(1, min(int(actor_input.get("maxPostsPerPublication", 20)), 5000))
        include_full_content = bool(actor_input.get("includeFullContent", True))
        include_creator_profile = bool(actor_input.get("includeCreatorProfile", True))
        include_comments = bool(actor_input.get("includeComments", False))
        max_comments = max(1, min(int(actor_input.get("maxCommentsPerPost", 20)), 500))
        only_new_posts = bool(actor_input.get("onlyNewPosts", False))
        reset_cursor = bool(actor_input.get("resetCursor", False))
        published_after = parse_iso_datetime(actor_input.get("publishedAfter"))

        proxy_url: str | None = None
        proxy_input = actor_input.get("proxyConfiguration")
        if isinstance(proxy_input, dict) and (
            proxy_input.get("useApifyProxy") or proxy_input.get("proxyUrls")
        ):
            try:
                proxy_cfg = await Actor.create_proxy_configuration(actor_proxy_input=proxy_input)
                if proxy_cfg is not None:
                    proxy_url = await proxy_cfg.new_url()
            except Exception as exc:
                logger.warning("Proxy configuration skipped: %s", exc)

        kv_store = await Actor.open_key_value_store()
        billing = BillingManager()
        global_seen: set[str] = set()

        async with ResilientHttpClient(proxy_url=proxy_url) as http:
            for raw_pub in publications:
                try:
                    result = await scrape_publication(
                        str(raw_pub),
                        http=http,
                        billing=billing,
                        push_data=Actor.push_data,
                        kv_get=kv_store.get_value,
                        kv_set=kv_store.set_value,
                        max_posts=max_posts,
                        include_full_content=include_full_content,
                        include_creator_profile=include_creator_profile,
                        include_comments=include_comments,
                        max_comments_per_post=max_comments,
                        only_new_posts=only_new_posts,
                        published_after=published_after,
                        reset_cursor=reset_cursor,
                        global_seen_keys=global_seen,
                    )
                    logger.info("Completed %s: %s", raw_pub, result)
                except ValueError as exc:
                    logger.warning("Skipping invalid publication %r: %s", raw_pub, exc)
                except Exception as exc:
                    logger.exception("Unhandled error scraping %r: %s", raw_pub, exc)

        logger.info("Run finished. Charged events summary: %s", dict(billing.charged_events))


if __name__ == "__main__":
    asyncio.run(main())
