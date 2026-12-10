"""Read publisher listings and classify articles before queueing."""
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import calendar
import json
import re
import unicodedata
from urllib.parse import urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
import feedparser
import requests

ISRAEL = ZoneInfo("Asia/Jerusalem")
TIMEOUT = (6, 12)
ARTICLE_SCAN_LIMIT = 6
SESSION = requests.Session()
BROWSER_HEADERS = {
    "Accept-Language": "he-IL,he;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Sec-Ch-Ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Ch-Ua-Platform": '"Windows"',
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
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


@dataclass(frozen=True)
class Story:
    source: str
    url: str
    title: str
    summary: str = ""
    published: float | None = None
    labels: tuple = ()
    excerpt_verified: bool = False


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
    path = parts.path.rstrip("/")
    if host in ("13tv.co.il", "kan.org.il"):
        path += "/"
    return urlunsplit(("https", "www." + host if host in ("c14.co.il", "ynet.co.il", "mako.co.il", "kan.org.il") else host,
                       path, "", ""))


def _fetch_via_text_proxy(url):
    proxy_url = f"https://r.jina.ai/http://{url.removeprefix('https://').removeprefix('http://')}"
    resp = requests.get(proxy_url, headers={"User-Agent": BROWSER_HEADERS["User-Agent"]}, timeout=(8, 18))
    resp.raise_for_status()
    return resp


def fetch(source, url, accept="text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"):
    headers = dict(BROWSER_HEADERS, Accept=accept)
    current = url
    for _ in range(5):
        if not publisher_url(source, current):
            raise ValueError("publisher redirected to a different domain")
        try:
            response = SESSION.get(current, headers=headers, timeout=TIMEOUT, allow_redirects=False)
            if response.is_redirect:
                current = urljoin(current, response.headers["Location"])
                continue
            response.raise_for_status()
            return response
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status == 403 and source.get("id") == "c14":
                return _fetch_via_text_proxy(current)
            raise
    raise ValueError("too many redirects")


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
        verified = source.get("id") == "c14" and len(summary) >= 55
        yield Story(source["id"], url, title, summary,
                    calendar.timegm(published) if published else None, labels, verified)


def html_stories(source, response):
    text_body = response.content.decode("utf-8", errors="ignore")
    if "<html" not in text_body.lower() and "c14.co.il" in text_body:
        for match in re.finditer(r"https?://(?:www\.)?c14\.co\.il/article/[0-9]+/?", text_body):
            url = canonical_url(source, "https://www.c14.co.il/", match.group(0))
            if not url:
                continue
            start = max(0, match.start() - 180)
            end = min(len(text_body), match.end() + 260)
            snippet = clean(text_body[start:end])
            title = snippet[:120].strip()
            if len(title) >= 18:
                yield Story(source["id"], url, title, snippet, None, (), False)
        return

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
        trusted_excerpt = (source["id"] == "n12" and heading is not None
                           and bool(when) and len(excerpt) >= 55)
        yield Story(source["id"], url, title, excerpt, when, labels, trusted_excerpt)


def read_listing(source):
    errors = []
    combined = {}
    for listing in source["listings"]:
        try:
            is_rss = listing["kind"] == "rss"
            response = fetch(source, listing["url"], "application/rss+xml, */*" if is_rss else "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
            iterator = rss_stories(source, response) if is_rss else html_stories(source, response)
            for item in iterator:
                old = combined.get(item.url)
                if old is None or (not old.summary and item.summary):
                    combined[item.url] = item
            if combined:
                return list(combined.values())[:45], ""
            errors.append(f"{listing['kind']}: no matching links")
        except (requests.RequestException, ValueError) as exc:
            status = exc.response.status_code if isinstance(exc, requests.RequestException) and exc.response is not None else None
            errors.append(f"{listing['kind']}: {status or type(exc).__name__}")
    return [], "; ".join(errors)


def schema_nodes(value):
    if isinstance(value, list):
        for row in value:
            yield from schema_nodes(row)
    elif isinstance(value, dict):
        yield value
        yield from schema_nodes(value.get("@graph"))


def inspect_article(source, story):
    prefiltered = reason_to_skip(story.title, story.summary, story.labels, story.url)
    if prefiltered:
        return None, prefiltered
    try:
        response = fetch(source, story.url)
        if canonical_url(source, story.url, response.url) != story.url:
            raise ValueError("article redirected to a different page")
        raw_text = response.content.decode("utf-8", errors="ignore")
        if "<html" not in raw_text.lower() and len(raw_text) >= 80:
            lines = [clean(line) for line in raw_text.splitlines() if len(clean(line)) >= 55]
            summary = " ".join(lines[:2])[:480] if lines else story.summary
            title = clean(lines[0][:120]) if lines else story.title
            if len(summary) >= 55:
                return replace(story, title=title or story.title, summary=summary, published=story.published or datetime.now(ISRAEL).timestamp()), ""
        doc = BeautifulSoup(response.content, "html.parser")
    except (requests.RequestException, ValueError):
        if story.excerpt_verified:
            return replace(story, published=story.published or datetime.now(ISRAEL).timestamp()), ""
        return None, "unavailable"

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
        if len(summary) < 55:
            summary = next((p for p in paragraphs if len(p) >= 70), summary)
    if len(summary) < 55 or not (article_schema or meta.get("og:type") == "article" or area):
        return (story, "") if story.excerpt_verified else (None, "too-short")
    why = reason_to_skip(headline, summary, tuple(labels), story.url)
    if why:
        return None, why
    published = parse_date(article_schema.get("datePublished") or meta.get("article:published_time")
                           or meta.get("datePublished")) or story.published
    return replace(story, title=headline, summary=summary, published=published), ""
