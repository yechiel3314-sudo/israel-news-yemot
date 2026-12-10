"""Independent Render worker for Hebrew publisher news."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import copy
from dataclasses import asdict
import json
import logging
import os
from pathlib import Path
import re
import sys
import tempfile
from threading import Lock, Thread
import time

from flask import Flask, jsonify
import requests
from waitress import serve

from publishers import ARTICLE_SCAN_LIMIT, inspect_article, read_listing, reason_to_skip
from speech import TTSRateLimited, generate_structured_audio

LOG = logging.getLogger("israel-news")
HERE = Path(__file__).resolve().parent
DAY = 86400
STATE_LOCK = Lock()
STATUS_LOCK = Lock()
STATUS = {"mode": "starting", "queued": 0, "retry_pending": 0, "sources": {}, "sent_last_24h": 0}
ROOT = ""
DRY_RUN = os.getenv("DRY_RUN", "").strip() == "1"
YEMOT_API = "https://www.call2all.co.il/ym/api"
YEMOT_LIST_URL = f"{YEMOT_API}/GetFilesList"
YEMOT_DEL_URL = f"{YEMOT_API}/DeleteFile"
app = Flask(__name__)

def config():
    with (HERE / "config.json").open(encoding="utf-8") as handle:
        settings = json.load(handle)
    settings.setdefault("max_queue_size", 10)
    settings.setdefault("max_files_per_folder", 800)
    settings.setdefault("retry_fairness_after", 3)
    numbers = ("poll_seconds", "max_queue_size", "max_uploads_24h",
               "max_per_source_24h", "max_story_age_minutes", "max_files_per_folder", "retry_fairness_after")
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


def similar(a, b):
    return a["source"] == b["source"] and (
        a["url"] == b["url"] or (normalize(a["title"]) and normalize(a["title"]) == normalize(b["title"]))
    )


def is_fresh(story, now, age):
    return story.published is not None and -300 <= now - story.published <= age


def scan_source(source, settings, seen, initialized, now):
    stories, error, listing = read_listing(source)
    if error:
        return source["id"], [], [], error, {}, listing
    reasons = Counter()
    checked, selected, transient = [], [], set()
    age = settings["max_story_age_minutes"] * 60
    baseline = not initialized and not settings["startup_latest_per_source"]
    if baseline:
        return source["id"], [], [story.url for story in stories], "", {}, listing
    ordered = sorted(stories, key=lambda story: story.published or now, reverse=True)
    inspected = 0
    for story in ordered:
        if story.url in seen:
            continue
        why = reason_to_skip(story.title, story.summary, story.labels, story.url)
        if not why and story.published is not None and not is_fresh(story, now, age):
            why = "too-old"
        if why:
            checked.append(story.url)
            reasons[why] += 1
            continue
        if inspected >= ARTICLE_SCAN_LIMIT:
            break
        inspected += 1
        article, why = inspect_article(source, story)
        if article is None:
            reasons[why] += 1
            if why in ("unavailable", "body-unavailable"):
                transient.add(story.url)
            else:
                checked.append(story.url)
            continue
        checked.append(story.url)
        if not is_fresh(article, now, age):
            reasons["unknown-or-stale-date"] += 1
            continue
        selected.append(asdict(article))
    if not initialized:
        if selected:
            newest = max(selected, key=lambda item: item["published"])
            # Establish a baseline only once a playable article has been found.
            checked.extend(story.url for story in stories if story.url not in transient)
            selected = [newest]
    return source["id"], selected, checked, "", dict(reasons), listing


def load_state(path):
    if not path.exists():
        return {
            "seen": {},
            "initialized": [],
            "queue": [],
            "retry_queue": [],
            "sent": [],
            "in_flight": None,
            "processed_since_retry": 0,
            "queue_resets": 0,
        }
    with path.open(encoding="utf-8") as handle:
        data = json.load(handle)
    data.setdefault("seen", {})
    data.setdefault("initialized", [])
    if not isinstance(data.get("queue"), list):
        data["queue"] = list(data.get("pending") or [])
    data.setdefault("retry_queue", [])
    data.setdefault("sent", [])
    data.setdefault("in_flight", None)
    data.setdefault("processed_since_retry", 0)
    data.setdefault("queue_resets", 0)
    data.pop("round_sent_sources", None)
    return data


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


def scan(settings, state, scan_number=0, state_path=None):
    now = time.time()
    with STATE_LOCK:
        seen = {url for url, stamp in state["seen"].items() if now - stamp < 7 * DAY}
        initialized = set(state["initialized"])
    with ThreadPoolExecutor(max_workers=len(settings["sources"])) as pool:
        jobs = [(source["id"], pool.submit(scan_source, source, settings, seen,
                 source["id"] in initialized, now)) for source in settings["sources"]]
        results = []
        for source_id, job in jobs:
            try:
                results.append(job.result())
            except Exception as exc:
                results.append((source_id, [], [], type(exc).__name__, {}, ""))

    with STATE_LOCK:
        age = settings["max_story_age_minutes"] * 60
        queue, retries = state["queue"], state["retry_queue"]
        discarded = 0
        for entries in (queue, retries):
            before = len(entries)
            entries[:] = [entry for entry in entries if now - entry["published"] <= age]
            discarded += before - len(entries)
        state["seen"] = {url: stamp for url, stamp in state["seen"].items() if now - stamp < 7 * DAY}
        state["sent"] = [entry for entry in state["sent"] if now - entry["sent_at"] < 2 * DAY]
        candidates = []
        kinds = Counter()
        for name, items, checked, error, reasons, listing in results:
            with STATUS_LOCK:
                previous = STATUS["sources"].get(name, {})
                STATUS["sources"][name] = {"ok": not error, "error": error, "listing": listing,
                                           "queued_candidates": len(items), "filtered": reasons}
            if error:
                if previous.get("error") != error or scan_number % 20 == 0:
                    LOG.warning("  [%s] Feed unavailable: %s", name, error)
                continue
            kind = listing.split(" ", 1)[0] if listing else "html"
            kinds[kind] += 1
            if listing and previous.get("listing") != listing and kind == "html":
                LOG.warning("  [%s] Using direct publisher page scraper. Source: %s", name, listing.split(" ", 1)[1])
            if reasons:
                LOG.info("  [%s] Filtered: %s", name, reasons)
            if name not in state["initialized"] and (items or not settings["startup_latest_per_source"]):
                state["initialized"].append(name)
                if items:
                    LOG.info("  [%s] Bootstrap complete: latest article selected: %s", name, items[0]["title"][:100])
            state["seen"].update(dict.fromkeys(checked, now))
            candidates.extend(items)

        added, duplicates, resets = 0, 0, 0
        new_counts = Counter()
        active = [state["in_flight"]] if state["in_flight"] else []
        known = state["sent"] + queue + retries + active
        for item in sorted(candidates, key=lambda entry: entry["published"]):
            if any(similar(item, other) for other in known):
                duplicates += 1
                continue
            known.append(item)
            queue.append(item)
            added += 1
            new_counts[item["source"]] += 1
            if len(queue) >= settings["max_queue_size"]:
                dropped = len(queue)
                discarded += dropped
                queue.clear()
                resets += 1
                state["queue_resets"] += 1
                LOG.warning("QUEUE RESET #%s: waiting queue reached %s; cleared %s waiting article(s). Active article is not affected.",
                            state["queue_resets"], settings["max_queue_size"], dropped)
        if state_path is not None:
            save_state(state_path, state)
        if new_counts:
            LOG.info("New articles detected: %s", ", ".join(f"{name}: +{n}" for name, n in new_counts.items()))
        LOG.info(
            "Scan #%04d complete: sources %s/%s OK (RSS %s, WordPress 0, direct pages %s) | "
            "+%s detected | duplicates feed %s | discarded %s | resets %s | waiting %s/%s | "
            "retry pending %s | bootstrap %s/%s. Next scan in %ss.",
            scan_number, sum(kinds.values()), len(results), kinds["rss"], kinds["html"], added, duplicates,
            discarded, resets, len(queue), settings["max_queue_size"], len(retries),
            len(state["initialized"]), len(results), settings["poll_seconds"],
        )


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

    def session_token(self, force_refresh=False):
        if self.token and not force_refresh:
            return self.token
        if time.monotonic() < self.login_after:
            raise RuntimeError("Yemot login cooldown")
        try:
            response = requests.get(f"{YEMOT_API}/Login",
                                    params={"username": self.phone, "password": self.password}, timeout=(8, 20))
            response.raise_for_status()
            data = response.json()
            if data.get("responseStatus") != "OK" or not data.get("token"):
                raise RuntimeError("Yemot login rejected")
        except Exception:
            self.login_after = time.monotonic() + 300
            raise
        self.token = data["token"]
        LOG.info("Yemot Login API succeeded; session token cached.")
        return self.token

    def cleanup_folder(self, path, max_files):
        if DRY_RUN or not self.configured:
            return
        clean_path = path.removeprefix("ivr2:").strip("/")
        if not clean_path:
            return
        try:
            token = self.session_token()
            resp = requests.get(YEMOT_LIST_URL, params={"token": token, "path": path}, timeout=(8, 30))
            resp.raise_for_status()
            data = resp.json()
            if data.get("responseStatus") != "OK":
                return
            files = data.get("files", []) or data.get("list", []) or data.get("items", [])
            if isinstance(files, dict) and "file" in files:
                files = files["file"]
            audio_files = [
                f["name"] for f in files
                if isinstance(f, dict) and str(f.get("name", "")).lower().endswith((".wav", ".mp3"))
            ]
            audio_files.sort(reverse=True)
            if len(audio_files) >= max_files:
                to_delete = len(audio_files) - max_files + 1
                deleted = 0
                for fname in audio_files[:to_delete]:
                    del_resp = requests.get(YEMOT_DEL_URL, params={"token": token, "path": f"{path}{fname}"}, timeout=(8, 30))
                    del_resp.raise_for_status()
                    deleted += 1
                LOG.info("✅ Yemot cleanup: removed %s old file(s) from %s.", deleted, clean_path)
        except Exception as exc:
            LOG.warning("Yemot folder cleanup failed for %s (%s); upload will continue", path, safe_error(exc))

    def upload(self, file, path, token, max_files):
        self.cleanup_folder(path, max_files)
        with file.open("rb") as audio:
            response = requests.post(f"{YEMOT_API}/UploadFile",
                                     params={"token": token, "path": path, "autoNumbering": "true", "convertAudio": "1"},
                                     files={"file": ("news.wav", audio, "audio/wav")}, timeout=(15, 240))
        response.raise_for_status()
        confirmed = response.json().get("responseStatus") == "OK"
        if not confirmed and not self.static_token:
            self.token = ""
        return confirmed


def safe_error(exc):
    if isinstance(exc, requests.RequestException):
        return f"HTTP {exc.response.status_code}" if exc.response is not None else type(exc).__name__
    if isinstance(exc, RuntimeError):
        return str(exc)
    return type(exc).__name__


def choose_next_item(settings, state, now):
    if state.get("tts_resume_at", 0) > now:
        return None, False
    if state["in_flight"] is not None:
        return copy.deepcopy(state["in_flight"]), bool(state["in_flight"].get("is_retry", False))

    counted = Counter(item["source"] for item in state["sent"]
                      if item.get("outcome") in ("confirmed", "dry-run", "attempted", "unconfirmed")
                      and now - item["sent_at"] < DAY)
    if sum(counted.values()) >= settings["max_uploads_24h"]:
        return None, False
    queue, retries = state["queue"], state["retry_queue"]
    cap = settings["max_per_source_24h"]
    next_index = next((idx for idx, item in enumerate(queue) if counted[item["source"]] < cap), None)
    ready = (idx for idx, item in enumerate(retries)
             if item.get("retry_after", 0) <= now and counted[item["source"]] < cap)
    due = min(ready, key=lambda idx: retries[idx].get("retry_after", 0), default=None)
    is_retry = due is not None and (next_index is None or
                                   state["processed_since_retry"] >= settings["retry_fairness_after"])
    if is_retry:
        chosen = retries.pop(due)
        chosen.pop("retry_after", None)
    elif next_index is not None:
        chosen = queue.pop(next_index)
    else:
        return None, False
    chosen["is_retry"] = is_retry
    state["in_flight"] = chosen
    return copy.deepcopy(chosen), is_retry


def publish_step(settings, state, state_path, yemot):
    with STATE_LOCK:
        item, is_retry = choose_next_item(settings, state, time.time())
        if item is None:
            return False
        save_state(state_path, state)
        waiting = len(state["queue"])

    source = next((s for s in settings["sources"] if s["id"] == item["source"]), None)
    title = item["title"][:100]
    if source is None:
        LOG.warning("Discarded queued article from removed source [%s]", item["source"])
        with STATE_LOCK:
            state["in_flight"] = None
            save_state(state_path, state)
        return True
    name = source["name"]
    path = f"ivr2:{ROOT}/{source['extension']}/"
    started = time.monotonic()
    with STATUS_LOCK:
        STATUS.update(queued=waiting, active={"source": item["source"], "path": path, "started_at": int(time.time())})
    retry_note = f" | retry #{item['attempts']}" if is_retry else ""
    LOG.info("Processing [%s] -> %s | queue waiting: %s | %s%s", name, path, waiting, title, retry_note)
    outcome = None
    try:
        body = item.get("body")
        if not body:
            # Existing persisted items may contain only the old excerpt.
            from publishers import Story
            article, reason = inspect_article(source, Story(item["source"], item["url"], item["title"],
                                                            item.get("summary", ""), item["published"]))
            if article is None:
                if reason in ("unavailable", "body-unavailable"):
                    raise RuntimeError(f"Could not extract a full article ({reason})")
                LOG.info("  [%s] Skipped %s", name, reason)
            else:
                body = article.body
                item["body"] = body
        if body:
            LOG.info("  Article body: [%s] (%s chars)", name, len(body))
            with tempfile.TemporaryDirectory(prefix="israel-news-", ignore_cleanup_errors=True) as folder:
                file = Path(folder) / "news.wav"
                if not generate_structured_audio(body, str(file), folder) or not file.is_file():
                    raise RuntimeError("Audio generation failed")
                LOG.info("  Audio ready: [%s] (%.1fs since start)", name, time.monotonic() - started)
                if DRY_RUN:
                    outcome = "dry-run"
                    LOG.info("  DRY_RUN: audio generated; upload skipped for [%s].", name)
                else:
                    LOG.info("  Uploading [%s] -> %s", name, path)
                    token = yemot.session_token()
                    if not yemot.upload(file, path, token, settings["max_files_per_folder"]):
                        raise RuntimeError("Yemot did not confirm upload")
                    outcome = "confirmed"
                    LOG.info("  ✅ Upload OK: [%s] -> %s", name, path)
    except Exception as exc:
        attempts = item.get("attempts", 0) + 1
        delay = min(600, 30 * 2 ** min(attempts - 1, 5))
        with STATE_LOCK:
            now = time.time()
            if isinstance(exc, TTSRateLimited):
                consecutive = state.get("tts_rate_limit_count", 0) + 1
                pause = max(exc.retry_after, min(1800, 300 * 2 ** min(consecutive - 1, 3)))
                state.update(tts_resume_at=now + pause, tts_rate_limit_count=consecutive)
                delay = max(delay, pause)
                LOG.warning("Google gTTS returned HTTP 429. Pausing speech for %ss across all sources.", pause)
            item.update(attempts=attempts, retry_after=now + delay, is_retry=False)
            state["retry_queue"].append(item)
            state["in_flight"] = None
            save_state(state_path, state)
        LOG.error("❌ Processing failed [%s] (attempt %s); saved for retry in %ss. The main queue will continue. %s | %s",
                  name, attempts, delay, title, safe_error(exc))
    else:
        with STATE_LOCK:
            if outcome:
                state["sent"].append(dict(item, sent_at=time.time(), outcome=outcome))
                state.pop("tts_resume_at", None)
                state.pop("tts_rate_limit_count", None)
            state["in_flight"] = None
            state["processed_since_retry"] = 0 if is_retry else state["processed_since_retry"] + 1
            save_state(state_path, state)
        if is_retry and outcome:
            LOG.info("✅ Retry succeeded: [%s] | %s", name, title)
    finally:
        with STATUS_LOCK:
            STATUS["active"] = None
    return True


def scanner_loop(settings, state, state_path):
    scan_number = 0
    next_scan = time.monotonic()
    while True:
        scan_number += 1
        started = time.monotonic()
        with STATUS_LOCK:
            STATUS.update(scan_number=scan_number, scanning=True, scan_started_at=int(time.time()))
        try:
            scan(settings, state, scan_number, state_path)
        except Exception:
            LOG.exception("Scanner error on scan #%s", scan_number)
        finally:
            with STATUS_LOCK:
                STATUS.update(scanning=False, scan_finished_at=int(time.time()),
                              scan_duration_seconds=round(time.monotonic() - started, 1))
        next_scan += settings["poll_seconds"]
        delay = next_scan - time.monotonic()
        if delay <= 0:
            next_scan = time.monotonic()
            delay = 0
        time.sleep(delay)


def worker(settings, yemot):
    state_dir = Path(os.getenv("STATE_DIR", str(HERE / "runtime")))
    state_path = state_dir / ("preview.json" if DRY_RUN else "state.json")
    try:
        state = load_state(state_path)
        save_state(state_path, state)
    except (OSError, ValueError, TypeError):
        LOG.error("Unable to read or write state; worker paused to preserve publication history")
        with STATUS_LOCK:
            STATUS["mode"] = "state-error"
        return
    LOG.info("=== BOT STARTED: FIFO QUEUE, SOURCE DEDUPE, %s-SECOND SCAN ===", settings["poll_seconds"])
    LOG.info("Settings: scan=%ss | waiting queue limit=%s | article retries=enabled | DRY_RUN=%s",
             settings["poll_seconds"], settings["max_queue_size"], DRY_RUN)
    LOG.info("State file: %s", state_path)
    LOG.info("Successfully loaded %s feed sources: %s", len(settings["sources"]),
             ", ".join(source["id"] for source in settings["sources"]))
    with STATUS_LOCK:
        STATUS["mode"] = "dry-run" if DRY_RUN else "running"
    Thread(target=scanner_loop, args=(settings, state, state_path), daemon=True, name="news-scanner").start()
    while True:
        try:
            publish_step(settings, state, state_path, yemot)
            with STATE_LOCK, STATUS_LOCK:
                now = time.time()
                STATUS.update(queued=len(state["queue"]), retry_pending=len(state["retry_queue"]),
                              sent_last_24h=sum(item.get("outcome") == "confirmed" and now - item["sent_at"] < DAY
                                                for item in state["sent"]),
                              tts_resume_at=state.get("tts_resume_at", 0))
        except Exception as exc:
            LOG.error("Worker error: %s", safe_error(exc))
        time.sleep(1)


@app.get("/")
@app.get("/health")
def health():
    with STATUS_LOCK:
        return jsonify(STATUS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S", stream=sys.stdout)
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="Check public sources without sending to Yemot")
    args = parser.parse_args()
    settings = config()
    ROOT = os.getenv("YEMOT_NEWS_ROOT", "").strip().strip("/") or str(settings.get("yemot_root", "")).strip().strip("/")
    if args.check:
        scan(settings, load_state(HERE / "runtime" / "check-unused.json"), 1)
        sys.exit(0 if all(info["ok"] for info in STATUS["sources"].values()) else 1)
    yemot = Yemot()
    if DRY_RUN or (re.fullmatch(r"[0-9]+(?:/[0-9]+)*", ROOT) and yemot.configured):
        Thread(target=worker, args=(settings, yemot), daemon=True, name="news-worker").start()
    else:
        STATUS["mode"] = "awaiting-config"
        LOG.warning("❌ Set YEMOT_NEWS_ROOT and Yemot credentials, or set DRY_RUN=1 for a preview")
    serve(app, host="0.0.0.0", port=int(os.getenv("PORT", "10000")), threads=4)
