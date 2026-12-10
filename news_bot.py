"""Independent Render worker for Hebrew publisher news."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from difflib import SequenceMatcher
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import tempfile
from threading import Lock, Thread
import time

from flask import Flask, jsonify
from gtts.tts import gTTSError
import requests
from waitress import serve

from publishers import ARTICLE_SCAN_LIMIT, Story, canonical_url, inspect_article, read_listing, reason_to_skip
from speech import generate_structured_audio

LOG = logging.getLogger("israel-news")
HERE = Path(__file__).resolve().parent
DAY = 86400
DAY_LIMIT = 24 * 3600
STATUS_LOCK = Lock()
STATUS = {"mode": "starting", "queued": 0, "sources": {}, "sent_last_24h": 0}
ROOT = os.getenv("YEMOT_NEWS_ROOT", "").strip().strip("/")
DRY_RUN = os.getenv("DRY_RUN", "").strip() == "1"
YEMOT_API = "https://www.call2all.co.il/ym/api"
app = Flask(__name__)

TITLE_NOISE = {"של", "את", "עם", "על", "כל", "כך", "הוא", "היא", "חדשות", "גם", "עוד",
               "זה", "זו", "יש", "כי", "לא", "רק", "או", "היום", "אחרי", "לפני"}


def config():
    with (HERE / "config.json").open(encoding="utf-8") as handle:
        settings = json.load(handle)
    numbers = ("poll_seconds", "min_minutes_between_uploads", "max_uploads_24h",
               "max_per_source_24h", "max_story_age_minutes", "max_pending_per_source")
    for key in numbers:
        if not isinstance(settings[key], int) or settings[key] < 1:
            raise ValueError(f"{key} must be a positive integer")
    if not isinstance(settings["startup_latest_per_source"], int) or not 0 <= settings["startup_latest_per_source"] <= 1:
        raise ValueError("startup_latest_per_source must be 0 or 1")
    if len({s["extension"] for s in settings["sources"]}) != len(settings["sources"]):
        raise ValueError("Each source must have a different extension")
    return settings


def normalize(text):
    return " ".join(re.findall(r"[א-תa-z0-9]+", text.casefold()))


def story_words(value):
    return set(normalize(value).split()) - TITLE_NOISE


def similar(a, b):
    if a["source"] != b["source"]:
        return False
    if a["url"] == b["url"]:
        return True
    left, right = normalize(a["title"]), normalize(b["title"])
    if left and left == right:
        return True
    if min(len(left), len(right)) >= 28 and SequenceMatcher(None, left, right, autojunk=False).ratio() >= .88:
        return True
    title_a, title_b = story_words(left), story_words(right)
    common = len(title_a & title_b)
    if common >= 4 and common / len(title_a | title_b) >= .65:
        return True
    if common >= 2:
        body_a, body_b = story_words(a.get("summary", "")), story_words(b.get("summary", ""))
        shared = len(body_a & body_b)
        if shared >= 8 and shared / len(body_a | body_b) >= .5:
            return True
    return False


def is_fresh(story, now, age):
    return story.published is not None and -300 <= now - story.published <= age


def scan_source(source, settings, seen, initialized, now):
    stories, error = read_listing(source)
    if error:
        return source["id"], [], [], error, {}
    checked = []
    selected = []
    reasons = Counter()
    age = settings["max_story_age_minutes"] * 60
    if not initialized and settings["startup_latest_per_source"] == 0:
        return source["id"], [], [item.url for item in stories], "", {"startup_baseline": len(stories)}
    ordered = sorted(stories, key=lambda item: item.published or 0, reverse=True)
    inspected = 0
    for story in ordered:
        if story.url in seen:
            continue
        if story.published and not is_fresh(story, now, age):
            checked.append(story.url)
            reasons["too-old"] += 1
            continue
        why = reason_to_skip(story.title, story.summary, story.labels, story.url)
        if why:
            checked.append(story.url)
            reasons[why] += 1
            continue
        if inspected >= ARTICLE_SCAN_LIMIT:
            break
        inspected += 1
        ordered_story_url = story.url
        story, why = inspect_article(source, story)
        if story is None:
            reasons[why] += 1
            if why not in ("unavailable", "body-unavailable"):
                checked.append(ordered_story_url)
            continue
        checked.append(story.url)
        if not is_fresh(story, now, age):
            reasons["unknown-or-stale-date"] += 1
            continue
        selected.append(asdict(story))
        if len(selected) >= settings["max_pending_per_source"]:
            break
    if not initialized:
        checked.extend(item.url for item in stories)
        selected = sorted(selected, key=lambda item: item["published"], reverse=True)[:settings["startup_latest_per_source"]]
    return source["id"], selected, checked, "", dict(reasons)


def load_state(path):
    if not path.exists():
        return {"seen": {}, "initialized": [], "pending": [], "sent": [], "last_attempt": 0}
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def save_state(path, state):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as out:
        temporary = Path(out.name)
        try:
            json.dump(state, out, ensure_ascii=False, separators=(",", ":"))
            out.flush()
            os.fsync(out.fileno())
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def scan(settings, state):
    now = time.time()
    state["pending"] = [item for item in state["pending"]
                        if now - item["published"] <= settings["max_story_age_minutes"] * 60]
    state["sent"] = [item for item in state["sent"] if now - item["sent_at"] < 2 * DAY]
    state["seen"] = {url: stamp for url, stamp in state["seen"].items() if now - stamp < 7 * DAY}
    for old_url, stamp in list(state["seen"].items()):
        if old_url.startswith("https://"):
            for source in settings["sources"]:
                url = canonical_url(source, "", old_url)
                if url:
                    state["seen"].setdefault(f"{source['id']}|{url}", stamp)
            del state["seen"][old_url]
    candidates = []
    with ThreadPoolExecutor(max_workers=len(settings["sources"])) as pool:
        jobs = [pool.submit(scan_source, source, settings,
                            {url.split("|", 1)[1] for url in state["seen"] if url.startswith(f"{source['id']}|")},
                            source["id"] in state["initialized"], now) for source in settings["sources"]]
        for job in jobs:
            try:
                name, items, checked, error, reasons = job.result()
            except (requests.RequestException, TypeError, ValueError) as exc:
                LOG.warning("Source scan failed (%s)", type(exc).__name__)
                continue
            with STATUS_LOCK:
                STATUS["sources"][name] = {"ok": not error, "queued_candidates": len(items), "filtered": reasons}
            if error:
                LOG.warning("[%s] %s", name, error)
                continue
            LOG.info("[%s] Eligible=%s filtered=%s", name, len(items), reasons)
            if name not in state["initialized"]:
                state["initialized"].append(name)
            state["seen"].update({f"{name}|{url}": now for url in checked})
            candidates.extend(items)

    for item in sorted(candidates, key=lambda entry: entry["published"], reverse=True):
        if any(similar(item, other) for other in state["sent"] + state["pending"]):
            LOG.info("[%s] Similar story skipped", item["source"])
            continue
        state["pending"].append(item)
    pending = []
    for source in settings["sources"]:
        items = sorted((x for x in state["pending"] if x["source"] == source["id"]),
                       key=lambda x: x["published"], reverse=True)
        pending.extend(items[:settings["max_pending_per_source"]])
    state["pending"] = pending


class Yemot:
    def __init__(self):
        self.token = os.getenv("YEMOT_TOKEN", "").strip()
        self.static_token = bool(self.token)
        self.phone = os.getenv("YEMOT_PHONE", "").strip()
        self.password = os.getenv("YEMOT_PASS", "").strip()
        self.login_after = 0

    @property
    def configured(self):
        return self.static_token or bool(self.phone and self.password)

    def session_token(self):
        if self.token:
            return self.token
        if time.monotonic() < self.login_after:
            raise RuntimeError("Yemot login cooldown")
        self.login_after = time.monotonic() + 300
        response = requests.get(f"{YEMOT_API}/Login",
                                params={"username": self.phone, "password": self.password}, timeout=(8, 20))
        response.raise_for_status()
        data = response.json()
        if data.get("responseStatus") != "OK" or not data.get("token"):
            raise RuntimeError("Yemot login rejected")
        self.token = data["token"]
        return self.token

    def upload(self, file, path, token):
        with file.open("rb") as audio:
            response = requests.post(f"{YEMOT_API}/UploadFile",
                                     params={"token": token, "path": path, "autoNumbering": "true", "convertAudio": "1"},
                                     files={"file": ("news.wav", audio, "audio/wav")}, timeout=(10, 60))
        response.raise_for_status()
        confirmed = response.json().get("responseStatus") == "OK"
        if not confirmed and not self.static_token:
            self.token = ""
        return confirmed


def publish_one(settings, state, state_path, yemot):
    now = time.time()
    if now - state["last_attempt"] < settings["min_minutes_between_uploads"] * 60:
        return
    counted = [item for item in state["sent"] if now - item["sent_at"] < DAY_LIMIT]
    if len(counted) >= settings["max_uploads_24h"]:
        return
    count_by_source = Counter(item["source"] for item in counted)
    eligible = [item for item in state["pending"] if count_by_source[item["source"]] < settings["max_per_source_24h"]
                and item.get("retry_after", 0) <= now]
    if not eligible:
        return
    latest_by_source = {item["source"]: item["sent_at"] for item in sorted(counted, key=lambda x: x["sent_at"])}
    item = min(eligible, key=lambda entry: (latest_by_source.get(entry["source"], 0), -entry["published"]))
    source = next(s for s in settings["sources"] if s["id"] == item["source"])
    path = f"ivr2:{ROOT}/{source['extension']}/" if ROOT else f"ivr2:[news-root]/{source['extension']}/"
    with tempfile.TemporaryDirectory(prefix="israel-news-") as folder:
        file = Path(folder) / "news.wav"
        try:
            body = item.get("body")
            if not body:
                story = Story(item["source"], item["url"], item["title"], item.get("summary", ""),
                              item.get("published"), tuple(item.get("labels") or ()))
                article, reason = inspect_article(source, story)
                if article is None:
                    if reason not in ("unavailable", "body-unavailable"):
                        state["pending"].remove(item)
                        LOG.info("[%s] Skipped %s", item["source"], reason)
                        return
                    raise RuntimeError("Full article body unavailable")
                body = item["body"] = article.body
            token = "" if DRY_RUN else yemot.session_token()
            if not generate_structured_audio(body, str(file), folder):
                raise RuntimeError("No audio produced")
        except (OSError, ValueError, RuntimeError, requests.RequestException, gTTSError, subprocess.SubprocessError) as exc:
            item["attempts"] = item.get("attempts", 0) + 1
            item["retry_after"] = now + 300
            if item["attempts"] >= 2:
                state["pending"].remove(item)
            LOG.warning("[%s] Audio or login failed (%s), attempts=%s", item["source"], type(exc).__name__, item["attempts"])
            return

        # Record an attempted delivery before POST. An ambiguous response must not create duplicates.
        state["pending"].remove(item)
        state["last_attempt"] = time.time()
        publication = dict(item, sent_at=state["last_attempt"], outcome="attempted")
        publication.pop("body", None)
        state["sent"].append(publication)
        save_state(state_path, state)
        if DRY_RUN:
            publication["outcome"] = "dry-run"
            LOG.info("DRY RUN: generated %s for %s", file.stat().st_size, path)
            return
        try:
            confirmed = yemot.upload(file, path, token)
        except (requests.RequestException, OSError, ValueError) as exc:
            response = getattr(exc, "response", None)
            publication["outcome"] = "unconfirmed"
            LOG.warning("[%s] Upload unconfirmed for %s (%s)", item["source"], path,
                        response.status_code if response is not None else type(exc).__name__)
            return
        publication["outcome"] = "confirmed" if confirmed else "rejected"
        if confirmed:
            LOG.info("Upload OK: [%s] -> %s", source["name"], path)
        else:
            LOG.warning("Yemot rejected upload for %s", path)


def worker(settings, yemot):
    state_dir = Path(os.getenv("STATE_DIR", str(HERE / "runtime")))
    state_path = state_dir / ("preview.json" if DRY_RUN else "state.json")
    try:
        state = load_state(state_path)
    except (OSError, ValueError):
        LOG.error("Unable to read state; worker paused to preserve publication history")
        with STATUS_LOCK:
            STATUS["mode"] = "state-error"
        return
    with STATUS_LOCK:
        STATUS["mode"] = "dry-run" if DRY_RUN else "running"
    while True:
        try:
            scan(settings, state)
            save_state(state_path, state)
            publish_one(settings, state, state_path, yemot)
            save_state(state_path, state)
            with STATUS_LOCK:
                STATUS["queued"] = len(state["pending"])
                STATUS["sent_last_24h"] = sum(
                    item["outcome"] == "confirmed" and time.time() - item["sent_at"] < DAY for item in state["sent"]
                )
        except Exception:
            LOG.exception("News cycle failed; next scan will retry")
        time.sleep(settings["poll_seconds"])


@app.get("/")
@app.get("/health")
def health():
    with STATUS_LOCK:
        return jsonify(STATUS)


def check(settings):
    now = time.time()
    ok = True
    with ThreadPoolExecutor(max_workers=len(settings["sources"])) as pool:
        tasks = [(src, pool.submit(read_listing, src)) for src in settings["sources"]]
        for src, task in tasks:
            stories, error = task.result()
            if not stories:
                LOG.warning("[%s] %s", src["id"], error)
                ok = False
                continue
            LOG.info("[%s] %s listings", src["id"], len(stories))
            checked = 0
            for story in stories:
                if reason_to_skip(story.title, story.summary, story.labels, story.url):
                    continue
                checked += 1
                usable, reason = inspect_article(src, story)
                if usable and usable.body and usable.published is not None:
                    LOG.info("[%s] Full publisher body verified (%s chars), %s", src["id"], len(usable.body),
                             "recent" if is_fresh(usable, now, settings["max_story_age_minutes"] * 60) else "older")
                    break
                if checked >= ARTICLE_SCAN_LIMIT:
                    LOG.warning("[%s] No usable article in checked samples (%s)", src["id"], reason)
                    ok = False
                    break
            else:
                LOG.warning("[%s] No usable article in sample", src["id"])
                ok = False
    return 0 if ok else 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="Check public sources without sending to Yemot")
    args = parser.parse_args()
    settings = config()
    if args.check:
        raise SystemExit(check(settings))
    yemot = Yemot()
    if DRY_RUN or (re.fullmatch(r"[0-9]+(?:/[0-9]+)*", ROOT) and yemot.configured):
        Thread(target=worker, args=(settings, yemot), daemon=True, name="news-worker").start()
    else:
        STATUS["mode"] = "awaiting-config"
        LOG.warning("Set YEMOT_NEWS_ROOT and Yemot credentials, or set DRY_RUN=1 for a preview")
    serve(app, host="0.0.0.0", port=int(os.getenv("PORT", "10000")), threads=4)
