"""Check the same publisher paths that the startup round uses, without publishing."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from zoneinfo import ZoneInfo
import sys
import time

from news_bot import config, scan_source


def probe(source, settings):
    try:
        _, articles, _, error, reasons, listing = scan_source(source, settings, set(), False, time.time())
        if not articles:
            return False, error or f"{listing} | no readable dated article | {reasons}"
        article = articles[0]
        timestamp = datetime.fromtimestamp(article["published"], ZoneInfo("Asia/Jerusalem")).isoformat()
        return True, f"{listing} | {article['url']} | published={timestamp} | body: {len(article['body'])} chars"
    except Exception as exc:
        return False, type(exc).__name__


if __name__ == "__main__":
    base = config()
    settings = dict(base, max_story_age_minutes=float("inf"), startup_latest_per_source=1,
                    startup_freshness_minutes=base["max_story_age_minutes"])
    sources = settings["sources"]
    root = settings["yemot_root"]
    with ThreadPoolExecutor(max_workers=min(4, len(sources))) as executor:
        results = list(executor.map(lambda source: probe(source, settings), sources))
    for source, (passed, detail) in zip(sources, results):
        path = f"ivr2:{root}/{source['extension']}/"
        print(f"{'OK' if passed else 'FAIL'}  {source['id']} -> {path}: {detail}")
    count = sum(passed for passed, _ in results)
    print(f"{count}/{len(sources)} sources returned a readable dated article")
    sys.exit(0 if count == len(sources) else 1)
