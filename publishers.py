"""Read publisher listings and classify articles before queueing."""
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import calendar
import json
import re
import threading
import unicodedata
import xml.etree.ElementTree as ET
from urllib.parse import urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
import feedparser
import requests
import trafilatura

try:
    from curl_cffi import requests as cffi_requests
except ImportError:
    cffi_requests = None

ISRAEL = ZoneInfo("Asia/Jerusalem")
TIMEOUT = (6, 12)
ARTICLE_TIMEOUT = (8, 22)
ARTICLE_SCAN_LIMIT = 6
SITEMAP_SCAN_LIMIT = 8
KAN_NEWS_SITEMAP = "https://www.kan.org.il/media/sitemap/news/sitemap.xml"
C14_SOCIAL_FEED = "https://t.me/s/Channel14_News"
C14_SOCIAL_POST = re.compile(r"https://(?:www\.)?(?:x|twitter)\.com/C14_news/status/([0-9]+)(?:[/?#].*)?", re.I)
C14_SOCIAL_PROMO = re.compile(
    r"הצטרפו|עקבו אחרינו|בשידור חי|לשידור החי|לריאיון המלא|לראיון המלא|"
    r"לכתבה המלאה|לצפייה|\bהערב ב[-־]?[\s]*\d|להרשמה"
)
IMPERSONATE_PROFILES = ("chrome", "chrome124", "safari15_5")
DEFAULT_HEADERS = {
    "Accept-Language": "he-IL,he;q=0.9,en-US;q=0.8,en;q=0.7",
}
SPONSORED = re.compile(
    r"(?<!\w)(?:תוכן\s+(?:ממומן|שיווקי|פרסומי)|כתבה\s+(?:ממומנת|שיווקית|פרסומית)|"
    r"(?:בשיתוף|בחסות|במימון)(?=\s)|ממומ(?:ן|נת|נים|נות)|פרסומת|פרסומי(?:ת)?|שיווקי(?:ת)?|מודעה|"
    r"מקודם|מקודמת|sponsored|advertorial|paid[- _]?(?:content|partnership)|branded[- _]?content|commercial)(?!\w)",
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
    "israelhayom": ".article-body, .article-content, [class*='ArticleContent' i], [class*='ArticleBody' i]",
    "walla": "[data-testid='article-content'], .article-content, [class*='ArticleBody' i], .article-body",
    "kikar": ".article-body, .article-content, [class*='articleBody' i]",
    "bhol": ".article-body, .article-content, .articleContent, .article__body, .article__content, [class*='articleBody' i]",
}

ADDON_PUBLISHERS = {"israelhayom", "walla", "kikar", "bhol"}
_ARTICLE_DATE = r"(?P<date>\d{1,2}[./]\d{1,2}[./](?:\d{4}|\d{2}))"
_ARTICLE_CLOCK = r"(?P<clock>\d{1,2}:\d{2})"
ARTICLE_VISIBLE_DATES = (
    re.compile(rf"(?<!\d){_ARTICLE_DATE}\s*[,|–-]?\s*{_ARTICLE_CLOCK}(?!\d)"),
    re.compile(rf"(?<!\d){_ARTICLE_CLOCK}\s*\|\s*{_ARTICLE_DATE}(?!\d)"),
)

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
    origin: str = ""
    telegram_post_id: str = ""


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
    if source["id"] == "walla" and re.fullmatch(r"/item/[0-9]+", path):
        host = "news.walla.co.il"
    return urlunsplit(("https", "www." + host if host in ("c14.co.il", "ynet.co.il", "mako.co.il", "kan.org.il",
                                                           "bhol.co.il", "israelhayom.co.il", "kikar.co.il", "walla.co.il") else host,
                       path, "", ""))


def _http_get(url, headers, impersonate="chrome", timeout=TIMEOUT):
    if cffi_requests is not None:
        return cffi_requests.get(
            url,
            headers=headers,
            timeout=timeout,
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
    return requests.get(url, headers=fallback_headers, timeout=timeout, allow_redirects=False)


def fetch(source, url, accept="text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", *, timeout=TIMEOUT):
    last_exc = None
    # Read official machine-readable feeds with an honest HTTP client.
    direct_reader = source["id"] in ("c14", "kan11")
    profiles = ("chrome",)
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
                if direct_reader:
                    response = requests.get(current_url, headers={
                        **DEFAULT_HEADERS, "Accept": accept,
                        "User-Agent": "YemotNewsReader/1.0 (RSS reader)",
                    }, timeout=timeout, allow_redirects=False)
                else:
                    response = _http_get(current_url, headers, impersonate=profile, timeout=timeout)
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
    if not isinstance(value, str) or not value.strip():
        return None
    for convert in (lambda x: datetime.fromisoformat(x.replace("Z", "+00:00")),
                    lambda x: datetime.strptime(x, "%d.%m.%Y %H:%M:%S"),
                    lambda x: datetime.strptime(x, "%d.%m.%Y %H:%M"),
                    lambda x: datetime.strptime(x, "%d.%m.%y %H:%M")):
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
        published = entry.get("published_parsed") or entry.get("updated_parsed")
        summary = clean(entry.get("summary", ""))
        full = ""
        origin = ""
        for content in entry.get("content", []):
            markup = content.get("value", "")
            candidate = _body_text(markup, title, summary, identified_body=True)
            if len(candidate) > len(full):
                full = candidate
                origin = ""
                parts = urlsplit(response.url)
                if (source["id"] == "c14" and parts.scheme == "https"
                        and parts.hostname in ("c14.co.il", "www.c14.co.il")
                        and parts.path.rstrip("/") == "/feed"
                        and content.get("type") in ("text/html", "application/xhtml+xml")):
                    doc = BeautifulSoup(markup, "html.parser")
                    paragraphs = [plain_text(node) for node in doc.select("p")]
                    # Do not bypass the normal page checks for questionable feed content.
                    if (len(paragraphs) >= 2 and not doc.select_one(SPONSORED_NODES)
                            and not any(STANDALONE_DISCLOSURE.search(line) for line in paragraphs[:8])
                            and sum(bool(re.match(r"^\d{1,2}:\d{2}\s*(?:[-–—|]|$)", line))
                                    for line in paragraphs[:20]) < 3):
                        origin = "c14-official-rss-content"
        if not full and entry.get("description"):
            full = _body_text(entry.get("description", ""), title, summary)
        yield Story(source["id"], url, title, summary,
                    calendar.timegm(published) if published else None, labels, full, origin)


def sitemap_stories(source, response):
    if source["id"] == "kan11":
        ns = {"s": "http://www.sitemaps.org/schemas/sitemap/0.9",
              "n": "http://www.google.com/schemas/sitemap-news/0.9"}
        root = ET.fromstring(response.content)
        found = {}
        for entry in root.findall("s:url", ns):
            url = canonical_url(source, response.url, clean(entry.findtext("s:loc", "", ns)))
            title = clean(entry.findtext("n:news/n:title", "", ns))
            published = parse_date(entry.findtext("n:news/n:publication_date", "", ns))
            if not url or not title or published is None:
                continue
            old = found.get(url)
            story = Story(source["id"], url, title, published=published, origin="kan-news-sitemap")
            if old is None or published > old.published:
                found[url] = story
        yield from sorted(found.values(), key=lambda item: item.published, reverse=True)
        return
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
        title = plain_text(heading)
        if not title and (source["id"] == "c14" or source["id"] in ADDON_PUBLISHERS):
            title = clean(anchor.get("aria-label") or anchor.get("title"))
            if not title:
                text_parts = (clean(value) for value in anchor.stripped_strings)
                title = next((part for part in text_parts if 18 <= len(part) <= 180), "")
        title = title or plain_text(anchor)
        if not 8 <= len(title) <= 180:
            continue
        article = anchor.find_parent("article")
        time_node = anchor.select_one("time[datetime]")
        description = anchor.select_one('[class*="subtitle" i]')
        if time_node is None and article and (description is not None or source["id"] in ADDON_PUBLISHERS):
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


def c14_social_stories(response):
    doc = BeautifulSoup(response.content, "html.parser")
    for post in doc.select(".tgme_widget_message[data-post]"):
        match = re.fullmatch(r"(channel14_news)/([1-9][0-9]*)", post["data-post"], re.I)
        if not match:
            continue
        telegram_post_id = f"{match[1].casefold()}/{match[2]}"
        message = post.select_one(".tgme_widget_message_text")
        timestamp = post.select_one("time[datetime]")
        if message is None or timestamp is None:
            continue
        original_id = None
        for link in message.select("a[href]"):
            match = C14_SOCIAL_POST.fullmatch(link["href"])
            if match:
                original_id = match[1]
                break
        if not original_id:
            continue
        published = parse_date(timestamp["datetime"], timezone.utc)
        if published is None:
            continue
        for link in message.select("a[href]"):
            link.decompose()
        for line_break in message.select("br"):
            line_break.replace_with("\n")
        lines = [clean(line) for line in message.get_text().splitlines()]
        body = "\n".join(line for line in lines if line and not re.fullmatch(r"C14\W*", line, re.I))
        if (len(re.findall(r"[א-ת]{2,}", body)) < 10
                or body.endswith(("…", "...")) or C14_SOCIAL_PROMO.search(body)):
            continue
        url = f"https://x.com/C14_news/status/{original_id}"
        headline = body.splitlines()[0][:180]
        if reason_to_skip(headline, body, url=url):
            continue
        yield Story("c14", url, headline, published=published, body=body, origin="c14-social", telegram_post_id=telegram_post_id)


def read_listing(source):
    errors = []
    combined = {}
    listings = source["listings"]
    if source["id"] == "kan11":
        # Published in the publisher's robots.txt; avoid crawling listings unnecessarily.
        listings = [{"kind": "sitemap", "url": KAN_NEWS_SITEMAP}] + [
            entry for entry in listings if entry["url"] != KAN_NEWS_SITEMAP
        ]
    for listing in listings:
        try:
            kind = listing["kind"]
            accept = "application/rss+xml, application/xml, text/xml, */*" if kind in ("rss", "sitemap") else "text/html, */*"
            if kind == "c14-social":
                response = requests.get(C14_SOCIAL_FEED, timeout=TIMEOUT, allow_redirects=False)
                if response.status_code != 200:
                    raise requests.HTTPError(f"HTTP {response.status_code}", response=response)
                iterator = c14_social_stories(response)
            else:
                response = fetch(source, listing["url"], accept)
                parser = {"rss": rss_stories, "sitemap": sitemap_stories, "html": html_stories}[kind]
                iterator = parser(source, response)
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
            if source["id"] in ("c14", "kan11") and status in (403, 429):
                # Do not repeatedly request other endpoints when access is denied or rate-limited.
                break
    return [], "; ".join(errors), ""


def schema_nodes(value):
    if isinstance(value, list):
        for row in value:
            yield from schema_nodes(row)
    elif isinstance(value, dict):
        yield value
        yield from schema_nodes(value.get("@graph"))
        yield from schema_nodes(value.get("mainEntity"))


def _body_text(markup, title, summary, *, identified_body=False):
    if not isinstance(markup, str) or not markup.strip():
        return ""
    doc = BeautifulSoup(markup, "html.parser")
    for node in doc.select(
        ("script, style, figure, figcaption, nav, aside, header, footer, h1, " + ("" if identified_body else "blockquote, h2, h3, ")) +
        ".read-more, .related-articles, .post-footer, .link-more, .sharedaddy, .jp-relatedposts"
    ):
        node.decompose()
    tags = "p,h2,h3,blockquote" if identified_body else "p"
    paragraphs = [plain_text(node) for node in doc.select(tags)
                  if not node.find_parent(["p","h2","h3","blockquote"])]
    if not paragraphs:
        paragraphs = [clean(line) for line in doc.get_text(separator="\n").splitlines()]
    title_only = clean(title).rstrip(" .?!:")
    summary_only = clean(summary).rstrip(" .?!:")
    paragraphs = [
        line for line in paragraphs
        if line and line.rstrip(" .?!:") != title_only
        and (identified_body or line.rstrip(" .?!:") != summary_only)
        and not STANDALONE_DISCLOSURE.search(line)
        and not re.match(r"^(?:The post |הפוסט .+ הופיע לראשונה|לכתבה המלאה|הכתבה .+ הופיעה לראשונה)", line, re.I)
    ]
    body = "\n".join(paragraphs)
    normalized_body = clean(body)
    if not re.search(r"[א-תa-zA-Z]", normalized_body):
        return ""
    if not identified_body and (len(normalized_body) < 120 or summary_only.startswith(normalized_body.rstrip(" .?!:"))):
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
            candidate = _body_text(str(node), headline, summary, identified_body=True)
            if len(candidate) > len(best):
                best = candidate
    if best:
        return best

    if area is not None and area.name == "article" and area.select_one("p"):
        return _body_text(str(area), headline, summary, identified_body=True)

    return ""


def _publication_from_text(text):
    for pattern in ARTICLE_VISIBLE_DATES:
        match = pattern.search(text)
        if match:
            date = match["date"].replace("/", ".")
            return parse_date(f"{date} {match['clock']}")
    return None


def _visible_article_date(doc):
    heading = doc.select_one("h1")
    if heading is None:
        return None
    recent_parts = []
    for index, node in enumerate(heading.next_elements):
        # Publication dates appear after the headline and subtitle, before article text.
        # Israel Hayom uses 12.12.2026, 15:37; Bhol uses 12.12.26 18:28.
        if index >= 120 or len(recent_parts) >= 32:
            break
        tag = getattr(node, "name", None)
        if tag in {"aside", "footer", "nav", "figure"}:
            break
        if tag == "time":
            stamp = parse_date(node.get("datetime"))
            if stamp is not None:
                return stamp
        if not isinstance(node, str) or not node.strip():
            continue
        parent = getattr(node, "parent", None)
        if parent is not None and (parent.name in {"h1", "h2", "h3", "script", "style"}
                                   or parent.find_parent(["h1", "h2", "h3"])):
            continue
        value = clean(node)
        if len(value) > 180:
            continue
        recent_parts.append(value)
        value = _publication_from_text(" ".join(recent_parts[-4:]))
        if value is not None:
            return value
    return None


def _sports_style_body(response, headline, summary):
    # Same direct article extractor used by the sports worker.
    try:
        extracted = trafilatura.extract(response.text, include_comments=False,
                                        include_tables=False, include_links=False)
    except Exception:
        return ""
    return _body_text(extracted or "", headline, summary)


def inspect_article(source, story):
    prefiltered = reason_to_skip(story.title, story.summary, story.labels, story.url)
    if prefiltered:
        return None, prefiltered
    if any(STANDALONE_DISCLOSURE.search(line) for line in story.body.splitlines()[:8]):
        return None, "sponsored"
    if source["id"] == "c14" and story.origin == "c14-social":
        return (story, "") if story.body else (None, "body-unavailable")
    if source["id"] == "c14" and story.origin == "c14-official-rss-content":
        # The publisher includes the entire article in content:encoded.
        # Prefer it when complete; do not make redundant requests for each page.
        body = clean(story.body)
        summary = clean(story.summary)
        if (story.published is not None and story.labels and len(body) >= 250
                and len(body.split()) >= 40 and len(body) >= len(summary) + 80
                and len([line for line in story.body.splitlines() if line.strip()]) >= 2
                and body != clean(story.title) and body != summary
                and not body.endswith(("...", "…"))):
            return story, ""
    urls = [story.url]
    if source["id"] == "n12" and urlsplit(story.url).hostname == "www.mako.co.il":
        urls.append(story.url.replace("https://www.mako.co.il/", "https://mobile.mako.co.il/", 1))
    for url in urls:
        try:
            response = fetch(source, url, timeout=ARTICLE_TIMEOUT)
            if canonical_url(source, story.url, response.url) == story.url:
                break
        except Exception:
            continue
    else:
        if story.body:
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

    editorial_area = doc.select_one("article, main")
    area = doc.select_one('[itemprop="articleBody"]') or editorial_area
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

    body = _body_text(_extract_schema_body(article_schema), headline, summary, identified_body=True)
    html_body = _extract_html_body(doc, source, editorial_area or area, headline, summary)
    if not body or (len(html_body) > len(body) and clean(html_body).startswith(clean(body))):
        body = html_body
    if not body or len(clean(body)) < 250 or clean(body).rstrip(" .?!:") == clean(summary).rstrip(" .?!:"):
        extracted = _sports_style_body(response, headline, summary)
        if len(extracted) > len(body):
            body = extracted
    if len(story.body) > len(body):
        body = story.body
    if not body or (summary and clean(body).rstrip(" .?!:") == clean(summary).rstrip(" .?!:")):
        return None, "body-unavailable"

    time_node = doc.select_one('time[itemprop="datePublished"]')
    published = (parse_date(article_schema.get("datePublished"))
                 or parse_date(meta.get("article:published_time") or meta.get("datePublished") or meta.get("date"))
                 or (parse_date(time_node.get("datetime")) if time_node else None)
                 or (_visible_article_date(doc) if source["id"] in ADDON_PUBLISHERS else None)
                 or story.published)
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
