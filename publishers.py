"""Read publisher listings and classify articles before queueing."""
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import calendar
import json
import re
import threading
import unicodedata
from urllib.parse import urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
import feedparser
import requests

try:
    from curl_cffi import requests as cffi_requests
except ImportError:
    cffi_requests = None

ISRAEL = ZoneInfo("Asia/Jerusalem")
TIMEOUT = (4, 8)
ARTICLE_SCAN_LIMIT = 6
SITEMAP_SCAN_LIMIT = 8
IMPERSONATE_PROFILES = ("chrome", "chrome124", "safari15_5")
DEFAULT_HEADERS = {
    "Accept-Language": "he-IL,he;q=0.9,en-US;q=0.8,en;q=0.7",
}
SPONSORED = re.compile(
    r"(?<!\w)(?:תוכן\s+(?:ממומן|שיווקי|פרסומי)|כתבה\s+(?:ממומנת|שיווקית|פרסומית)|"
    r"(?:בשיתוף|בחסות|במימון)(?=\s)|ממומ(?:ן|נת|נים|נות)|פרסומת|פרסומי(?:ת)?|שיווקי(?:ת)?|מודעה|"
    r"sponsored|advertorial|paid[- _]?(?:content|partnership)|branded[- _]?content|commercial)(?!\w)",
    re.IGNORECASE,
)
LIVE = re.compile(
    r"(?<!\w)(?:מבזק(?:ים|י)?|עדכונ(?:ים|י)\s+(?:חיים|שוטפים|בזמן אמת)|עדכון\s+שוטף|כתבה\s+מתעדכנת|"
    r"(?:סיקור|דיווח|שידור)\s+חי|דקה\s+אחר\s+דקה|כל\s+העדכונים|דיווחים?\s+מתעדכנ(?:ים|ת)|live[-_ ]?blog(?:posting)?|"
    r"live[-_ ]?updates?|breaking[-_ ]?news|ticker|updates[-_ ]?feed)(?!\w)",
    re.IGNORECASE,
)
SPORT_CATEGORY = re.compile(
    r"(?<!\w)(?:ספורט|כדורגל|כדורסל|טניס|כדוריד|כדורעף|אולימפיאדה|אולימפי|ענפי ספורט|"
    r"ליגת העל|ליגת האלופות|יורוליג|מונדיאל|פיפ[״\"׳']?א|sports?|football|basketball|nba|"
    r"world[-_ ]?cup|soccer|tennis|euroleague)(?!\w)", re.IGNORECASE,
)
SPORT_EVENT = re.compile(
    r"(?<!\w)(?:ליגה לאומית|גביע המדינה|ליגה אירופית|מלך השערים|שוק ההעברות|"
    r"בישל שער|כבש צמד|כבשה צמד|בעט(?:ה)? לפנדל|קרב על האליפות|דרבי תל אביבי)(?!\w)"
)
SERIAL_PATH = re.compile(r"(?:^|[/_-])(?:live(?:blog|id)?|mivzak(?:im)?|breaking|ticker|day-[0-9]{2,})(?:[/_.-]|$)", re.I)
SPONSORED_NODES = (
    '[data-sponsored="true"], [data-content-type="sponsored"], '
    '[class*="sponsored-label" i], [class*="sponsorLabel" i], [class*="commercial-label" i], '
    '[class*="sponsoredBadge" i], [class*="marketingLabel" i], [class*="sponsoredDisclosure" i]'
)
STANDALONE_DISCLOSURE = re.compile(r"^(?:תוכן ממומן|כתבה ממומנת|תוכן שיווקי|פרסומת|מודעה)(?:$|\s*[:|–-])")
BODY_SELECTORS = {
    "kan11": ".article-content, .article-body, [class*='article-body' i], [class*='ArticleBody' i]",
    "n12": "[class*='ArticleBodyWrapper_root'], [class*='article-body' i], .article-body, .articleContent",
    "news13": "[class*='Articlestyles__TextContainer'], [class*='ArticleBody' i], .article-body",
    "c14": "[class*='ArticleContent_articleContent'], [data-testid='article-content'], .article-content, .entry-content, .post-content, [class*='article-content' i]",
    "ynet": ".article-body, .article-body-component, [class*='articleBody' i], .text_editor",
}

_KAN11_LOCK = threading.Lock()
_KAN11_RUNNING = False


@dataclass(frozen=True)
class Story:
    source: str
    url: str
    title: str
    summary: str = ""
    published: float | None = None
    labels: tuple = ()
    body: str = ""


def clean(value):
    if not value:
        return ""
    if "<" in value and ">" in value:
        value = BeautifulSoup(value, "html.parser").get_text(" ", strip=True)
    return " ".join(unicodedata.normalize("NFKC", value).split())


def plain_text(node):
    return clean(node.get_text(" ", strip=True)) if node else ""


def publisher_url(source, url):
    parts = urlsplit(url)
    host = parts.hostname or ""
    return parts.scheme == "https" and any(host == allowed or host.endswith("." + allowed)
                                           for allowed in source["hosts"])


def canonical_url(source, base, link):
    absolute = urljoin(base, link)
    if not publisher_url(source, absolute):
        return ""
    parts = urlsplit(absolute)
    if not re.fullmatch(source["article_path"], parts.path, flags=re.I) or SERIAL_PATH.search(parts.path):
        return ""
    host = parts.hostname.removeprefix("www.")
    if host == "mobile.mako.co.il":
        host = "mako.co.il"
    path = parts.path.rstrip("/")
    if host in ("13tv.co.il", "kan.org.il"):
        path += "/"
    return urlunsplit(("https", "www." + host if host in ("c14.co.il", "ynet.co.il", "mako.co.il", "kan.org.il") else host,
                       path, "", ""))


def _http_get(url, headers, impersonate="chrome"):
    if cffi_requests is not None:
        return cffi_requests.get(
            url,
            headers=headers,
            timeout=TIMEOUT,
            allow_redirects=False,
            impersonate=impersonate,
        )
    fallback_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        **headers,
    }
    return requests.get(url, headers=fallback_headers, timeout=TIMEOUT, allow_redirects=False)


def fetch(source, url, accept="text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"):
    last_exc = None
    profiles = IMPERSONATE_PROFILES if source["id"] in ("kan11", "c14") else ("chrome",)
    for attempt_idx, profile in enumerate(profiles):
        current_url = url
        try:
            for _ in range(5):
                if not publisher_url(source, current_url):
                    raise ValueError("publisher redirected to a different domain")
                headers = {
                    **DEFAULT_HEADERS,
                    "Accept": accept,
                    "Referer": f"https://{source['hosts'][0]}/",
                }
                response = _http_get(current_url, headers, impersonate=profile)
                if 300 <= response.status_code < 400 and response.headers.get("Location"):
                    current_url = urljoin(current_url, response.headers["Location"])
                    continue
                if response.status_code >= 400:
                    raise requests.HTTPError(f"HTTP {response.status_code}", response=response)
                return response
            raise ValueError("too many redirects")
        except Exception as exc:
            last_exc = exc
            if getattr(getattr(exc, "response", None), "status_code", None) == 403 and attempt_idx < len(profiles) - 1:
                continue
            raise
    raise last_exc


def parse_date(value, tz=ISRAEL):
    if not value:
        return None
    for convert in (lambda x: datetime.fromisoformat(x.replace("Z", "+00:00")),
                    lambda x: datetime.strptime(x, "%d.%m.%Y %H:%M:%S")):
        try:
            dt = convert(value.strip())
            return dt.replace(tzinfo=dt.tzinfo or tz).timestamp()
        except (TypeError, ValueError):
            continue
    return None


def reason_to_skip(title, summary, labels=(), url=""):
    text = " ".join((title, summary, *labels))
    if SPONSORED.search(text):
        return "sponsored"
    if (LIVE.search(" ".join((title, *labels))) or SERIAL_PATH.search(urlsplit(url).path)
            or re.search(r"(?:^|[|–:])\s*(?:מתעדכן|מתעדכנת|מתעדכנים)(?!\w)", title)):
        return "live-or-brief"
    if SPORT_CATEGORY.search(" ".join((title, *labels))) or SPORT_EVENT.search(title + " " + summary):
        return "sports"
    return ""


def rss_stories(source, response):
    for entry in feedparser.parse(response.content).entries:
        url = canonical_url(source, response.url, entry.get("link", ""))
        title = clean(entry.get("title", ""))
        if not url or not title:
            continue
        labels = tuple(clean(tag.get("term", "")) for tag in entry.get("tags", []))
        published = entry.get("published_parsed")
        summary = clean(entry.get("summary", ""))
        full = ""
        for content in entry.get("content", []):
            candidate = _body_text(content.get("value", ""), title, summary)
            if len(candidate) > len(full):
                full = candidate
        if not full and entry.get("description"):
            full = _body_text(entry.get("description", ""), title, summary)
        yield Story(source["id"], url, title, summary,
                    calendar.timegm(published) if published else None, labels, full)


def sitemap_stories(source, response):
    raw_text = response.content.decode("utf-8", errors="ignore")
    locs = re.findall(r"<loc>(https?://[^<]+)</loc>", raw_text)
    seen = set()
    count = 0
    for loc in locs:
        url = canonical_url(source, response.url, clean(loc))
        if not url or url in seen:
            continue
        seen.add(url)
        slug = url.rstrip("/").split("/")[-1].replace("-", " ")
        yield Story(source["id"], url, slug or url, "")
        count += 1
        if count >= SITEMAP_SCAN_LIMIT:
            break


def html_stories(source, response):
    doc = BeautifulSoup(response.content, "html.parser")
    for anchor in doc.select("a[href]"):
        url = canonical_url(source, response.url, anchor["href"])
        if not url:
            continue
        heading = anchor.select_one("h1,h2,h3,h4,.slotTitle,.news-text,.max-lines-3")
        title = plain_text(heading or anchor)
        if not 18 <= len(title) <= 180:
            continue
        article = anchor.find_parent("article")
        time_node = anchor.select_one("time[datetime]")
        description = anchor.select_one('[class*="subtitle" i]')
        if description is not None and time_node is None and article:
            time_node = article.select_one("time[datetime]")
        when = parse_date(time_node.get("datetime")) if time_node else None
        ribbon = plain_text(anchor.select_one('[class*="badge" i], [class*="label" i], [class*="category" i]'))
        labels = tuple(filter(None, (ribbon,)))
        card = anchor.find_parent(class_="news-card") if source["id"] == "kan11" else None
        if card is not None:
            timestamp = card.select_one("[data-date-utc]")
            when = parse_date(timestamp["data-date-utc"], timezone.utc) if timestamp else when
        excerpt = plain_text(description)
        yield Story(source["id"], url, title, excerpt, when, labels)


def read_listing(source):
    errors = []
    combined = {}
    for listing in source["listings"]:
        try:
            kind = listing["kind"]
            accept = "application/rss+xml, application/xml, text/xml, */*" if kind in ("rss", "sitemap") else "text/html, */*"
            response = fetch(source, listing["url"], accept)
            if kind == "rss":
                iterator = rss_stories(source, response)
            elif kind == "sitemap":
                iterator = sitemap_stories(source, response)
            else:
                iterator = html_stories(source, response)
            for item in iterator:
                old = combined.get(item.url)
                if old is None or (not old.body and item.body) or (not old.summary and item.summary):
                    combined[item.url] = item
            if combined:
                return list(combined.values())[:45], "", f"{kind} {response.url}"
            errors.append(f"{urlsplit(listing['url']).hostname}{urlsplit(listing['url']).path}: no matching links")
        except Exception as exc:
            resp = getattr(exc, "response", None)
            status = getattr(resp, "status_code", None)
            errors.append(f"{urlsplit(listing['url']).hostname}{urlsplit(listing['url']).path}: {status or type(exc).__name__}")
    return [], "; ".join(errors), ""


def schema_nodes(value):
    if isinstance(value, list):
        for row in value:
            yield from schema_nodes(row)
    elif isinstance(value, dict):
        yield value
        yield from schema_nodes(value.get("@graph"))


def _body_text(markup, title, summary):
    if not isinstance(markup, str) or not markup.strip():
        return ""
    doc = BeautifulSoup(markup, "html.parser")
    for node in doc.select(
        "script, style, figure, figcaption, blockquote, nav, aside, header, footer, h1, h2, h3, "
        ".read-more, .related-articles, .post-footer, .link-more, .sharedaddy, .jp-relatedposts"
    ):
        node.decompose()
    paragraphs = [plain_text(node) for node in doc.select("p")]
    if not paragraphs:
        paragraphs = [clean(line) for line in doc.get_text(separator="\n").splitlines()]
    title_only = clean(title).rstrip(" .?!:")
    summary_only = clean(summary).rstrip(" .?!:")
    paragraphs = [
        line for line in paragraphs
        if line and line.rstrip(" .?!:") not in (title_only, summary_only)
        and not re.match(r"^(?:The post |הפוסט .+ הופיע לראשונה|לכתבה המלאה|הכתבה .+ הופיעה לראשונה)", line, re.I)
    ]
    body = "\n".join(paragraphs)
    normalized_body = clean(body)
    if len(normalized_body) < 120 or normalized_body == summary_only or summary_only.startswith(normalized_body):
        return ""
    return body


def _extract_schema_body(article_schema):
    raw_body = article_schema.get("articleBody", "")
    if isinstance(raw_body, list):
        parts = []
        for item in raw_body:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get("text") or item.get("value") or ""))
        return "\n".join(p for p in parts if p.strip())
    if isinstance(raw_body, dict):
        return str(raw_body.get("text") or raw_body.get("value") or "")
    return raw_body if isinstance(raw_body, str) else ""


def _extract_html_body(doc, source, area, headline, summary):
    selectors = [
        '[itemprop="articleBody"]',
        BODY_SELECTORS.get(source["id"], ""),
        "article .article-content, article .article-body, article .entry-content",
    ]
    best = ""
    for sel in selectors:
        if not sel:
            continue
        for node in doc.select(sel):
            candidate = _body_text(str(node), headline, summary)
            if len(candidate) > len(best):
                best = candidate
    if best:
        return best

    if area is not None:
        fallback_paragraphs = []
        for p in area.select("p"):
            if p.find_parent(["header", "footer", "nav", "aside", "figure", "blockquote"]):
                continue
            txt = plain_text(p)
            if len(txt) >= 35 and not STANDALONE_DISCLOSURE.search(txt):
                fallback_paragraphs.append(txt)
        joined = "\n".join(fallback_paragraphs)
        normalized = clean(joined)
        if len(normalized) >= 120 and normalized != clean(summary):
            return joined

    return ""


def inspect_article(source, story):
    prefiltered = reason_to_skip(story.title, story.summary, story.labels, story.url)
    if prefiltered:
        return None, prefiltered
    if any(STANDALONE_DISCLOSURE.search(line) for line in story.body.splitlines()[:8]):
        return None, "sponsored"
    urls = [story.url]
    if source["id"] == "n12" and urlsplit(story.url).hostname == "www.mako.co.il":
        urls.append(story.url.replace("https://www.mako.co.il/", "https://mobile.mako.co.il/", 1))
    for url in urls:
        try:
            response = fetch(source, url)
            if canonical_url(source, story.url, response.url) == story.url:
                break
        except Exception:
            continue
    else:
        if story.body and len(clean(story.body)) >= 120:
            return story, ""
        return None, "unavailable"
    doc = BeautifulSoup(response.content, "html.parser")

    meta = {m.get("property") or m.get("name") or m.get("itemprop"): m["content"] for m in doc.select("meta[content]")}
    labels = list(story.labels)
    labels.extend(clean(meta.get(key)) for key in (
        "article:section", "article:tag", "category", "dmp-category", "og:type", "keywords",
    ))
    article_schema = {}
    for node in doc.select('script[type="application/ld+json"]'):
        try:
            for obj in schema_nodes(json.loads(node.get_text())):
                types = obj.get("@type", [])
                types = [types] if isinstance(types, str) else types
                if not isinstance(types, list):
                    continue
                if any(LIVE.search(str(name)) for name in types):
                    return None, "live-or-brief"
                if any(name in ("NewsArticle", "Article", "ReportageNewsArticle", "AnalysisNewsArticle") for name in types):
                    article_schema = obj
        except (ValueError, TypeError):
            continue

    section = article_schema.get("articleSection", [])
    labels.extend(clean(str(value)) for value in (section if isinstance(section, list) else [section]))
    headline = clean(article_schema.get("headline") or meta.get("og:title")) or story.title
    headline = re.sub(r"\s*\|\s*(?:חדשות 13|N12|ynet|כאן חדשות|C14)$", "", headline, flags=re.I)
    summary = clean(article_schema.get("description") or meta.get("description") or meta.get("og:description")) or story.summary
    why = reason_to_skip(headline, summary, tuple(labels), story.url)
    if why:
        return None, why

    area = doc.select_one('[itemprop="articleBody"], article, main')
    if area:
        heading = area.select_one("h1")
        disclosure = area.select_one(SPONSORED_NODES)
        labels_at_top = area.select("header p, header span, h1 + p, h1 + div, [class*='byline' i]")[:16]
        if disclosure is not None or any(
            STANDALONE_DISCLOSURE.search(plain_text(label)) or
            (len(plain_text(label)) <= 110 and SPONSORED.search(plain_text(label)))
            for label in labels_at_top if label is not heading
        ):
            return None, "sponsored"
        paragraphs = [plain_text(p) for p in area.select("p")]
        if any(STANDALONE_DISCLOSURE.search(p) for p in paragraphs[:6]):
            return None, "sponsored"
        if sum(bool(re.match(r"^\d{1,2}:\d{2}\s*(?:[-–—|]|$)", p)) for p in paragraphs[:20]) >= 3:
            return None, "live-or-brief"

    body = _body_text(_extract_schema_body(article_schema), headline, summary)
    if not body:
        body = _extract_html_body(doc, source, area, headline, summary)
    if len(story.body) > len(body):
        body = story.body
    if not body:
        return None, "body-unavailable"

    published = parse_date(article_schema.get("datePublished") or meta.get("article:published_time")
                           or meta.get("datePublished")) or story.published
    return replace(story, title=headline, summary=summary, published=published, body=body), ""


def _kan11_worker(source, on_story_ready):
    global _KAN11_RUNNING
    try:
        stories, _, _ = read_listing(source)
        for story in stories[:ARTICLE_SCAN_LIMIT]:
            inspected, why = inspect_article(source, story)
            if not why and inspected and inspected.body:
                on_story_ready(inspected)
    except Exception:
        pass
    finally:
        with _KAN11_LOCK:
            _KAN11_RUNNING = False


def schedule_kan11_background(source, on_story_ready):
    """Run kan11 discovery and inspection in a daemon thread; call on_story_ready only on success."""
    global _KAN11_RUNNING
    with _KAN11_LOCK:
        if _KAN11_RUNNING:
            return False
        _KAN11_RUNNING = True
    t = threading.Thread(target=_kan11_worker, args=(source, on_story_ready), daemon=True)
    t.start()
    return True
