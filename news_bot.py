"""Independent Render worker for Hebrew publisher news."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import copy
import hashlib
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
from runtime_watchdog import Watchdog

from publishers import ARTICLE_SCAN_LIMIT, C14_SOCIAL_FEED, inspect_article, read_listing, reason_to_skip
from speech import TTSRateLimited, generate_structured_audio, log_while_waiting

LOG = logging.getLogger("israel-news")
HERE = Path(__file__).resolve().parent
DAY = 86400
QUEUE_KEEP_AFTER_TRIM = 2
ARTICLE_FETCH_WORKERS = 3
C14_WEBSITE_RETRY_SECONDS = 300
_c14_website_retry_at = 0.0
STATE_LOCK = Lock()
STATUS_LOCK = Lock()
STATUS = {"mode": "starting", "queued": 0, "retry_pending": 0, "sources": {}, "sent_last_24h": 0}
ROOT = ""
DRY_RUN = os.getenv("DRY_RUN", "").strip() == "1"
YEMOT_API = "https://www.call2all.co.il/ym/api"
YEMOT_LIST_URL = f"{YEMOT_API}/GetIVR2Dir"
YEMOT_FILE_ACTION_URL = f"{YEMOT_API}/FileAction"
app = Flask(__name__)
WATCHDOG = Watchdog()

def config():
    with (HERE / "config.json").open(encoding="utf-8") as handle:
        settings = json.load(handle)
    settings.setdefault("max_queue_size", 12)
    settings.setdefault("max_files_per_folder", 800)
    settings.setdefault("retry_fairness_after", 3)
    numbers = ("poll_seconds", "max_queue_size", "max_story_age_minutes",
               "max_files_per_folder", "retry_fairness_after")
    for key in ("max_uploads_24h", "max_per_source_24h"):
        settings.setdefault(key, 0)
        if not isinstance(settings[key], int) or settings[key] < 0:
            raise ValueError(f"{key} must be a nonnegative integer (0 means unlimited)")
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


def telegram_identity(item):
    raw = item.get("telegram_post_id", "") if isinstance(item, dict) else item.telegram_post_id
    if isinstance(raw, str) and re.fullmatch(r"[A-Za-z0-9_]+/[1-9][0-9]*", raw):
        return "telegram:" + raw.casefold()
    return ""


def story_identity(item):
    return telegram_identity(item) or (item["url"] if isinstance(item, dict) else item.url)


def similar(a, b):
    left, right = telegram_identity(a), telegram_identity(b)
    if left and right:
        return left == right
    if a["source"] != b["source"]:
        return False
    # Old historical social rows had only the canonical X status URL.
    # Exact URL is the only safe migration fallback; never compare title text.
    return a["url"] == b["url"]


def remember_telegram(state, item):
    key = telegram_identity(item)
    if key:
        ledger = state.setdefault("telegram_published", [])
        if key not in ledger: ledger.append(key)


def already_telegram(state, item):
    key = telegram_identity(item)
    return bool(key and key in state.get("telegram_published", ()))


def is_fresh(story, now, age):
    return story.published is not None and -300 <= now - story.published <= age


def scan_source(source, settings, seen, initialized, now):
    global _c14_website_retry_at
    if source["id"] != "c14" or not source.get("social_fallback"):
        return scan_listing(source, settings, seen, initialized, now)
    backup = dict(source, listings=[{"kind": "c14-social", "url": C14_SOCIAL_FEED}])
    if time.monotonic() < _c14_website_retry_at:
        result = scan_listing(backup, settings, seen, initialized, now)
        if not result[3]:
            return result
        _c14_website_retry_at = 0.0

    primary = scan_listing(source, settings, seen, initialized, now)
    name, items, checked, primary_error, primary_reasons, listing = primary
    if items or not (primary_error or primary_reasons.get("unavailable") or primary_reasons.get("body-unavailable")):
        return primary

    _, backup_items, backup_checked, backup_error, backup_reasons, backup_listing = scan_listing(
        backup, settings, seen, initialized, now,
    )
    if backup_error:
        if primary_error:
            return name, [], [], f"{primary_error}; {backup_error}", {}, ""
        return primary
    if ": 403" in primary_error:
        _c14_website_retry_at = time.monotonic() + C14_WEBSITE_RETRY_SECONDS
    reasons = dict(Counter(primary_reasons) + Counter(backup_reasons))
    chosen_listing = backup_listing if backup_items or primary_error else listing
    return name, backup_items, checked + backup_checked, "", reasons, chosen_listing


def scan_listing(source, settings, seen, initialized, now):
    stories, error, listing = read_listing(source)
    if error:
        return source["id"], [], [], error, {}, listing
    reasons = Counter()
    checked, selected, transient = [], [], set()
    age = settings["max_story_age_minutes"] * 60
    baseline = not initialized and not settings["startup_latest_per_source"]
    if baseline:
        return source["id"], [], [story_identity(story) for story in stories], "", {}, listing
    ordered = sorted(stories, key=lambda story: story.published or now, reverse=True)
    to_inspect = []
    for story in ordered:
        if story_identity(story) in seen:
            continue
        why = reason_to_skip(story.title, story.summary, story.labels, story.url)
        if not why and story.published is not None and not is_fresh(story, now, age):
            why = "too-old"
        if why:
            checked.append(story_identity(story))
            reasons[why] += 1
            continue
        if len(to_inspect) >= ARTICLE_SCAN_LIMIT:
            reasons["scan-cap"] += 1
            break
        to_inspect.append(story)

    def inspect(story):
        try:
            return inspect_article(source, story)
        except Exception as exc:
            LOG.warning("  [%s] Article inspection failed (%s)", source["id"], type(exc).__name__)
            return None, "unavailable"

    if len(to_inspect) > 1:
        with ThreadPoolExecutor(max_workers=ARTICLE_FETCH_WORKERS) as pool:
            articles = list(pool.map(inspect, to_inspect))
    else:
        articles = [inspect(story) for story in to_inspect]

    for story, (article, why) in zip(to_inspect, articles):
        if article is None:
            reasons[why] += 1
            if why in ("unavailable", "body-unavailable"):
                transient.add(story_identity(story))
            else:
                checked.append(story_identity(story))
            continue
        if article.published is None:
            transient.add(story_identity(story))
            reasons["unknown-or-stale-date"] += 1
            continue
        checked.append(story_identity(story))
        if not is_fresh(article, now, age):
            reasons["unknown-or-stale-date"] += 1
            continue
        selected.append(asdict(article))
    if not initialized:
        if selected:
            newest = max(selected, key=lambda item: item["published"])
            # Establish a baseline only once a playable article has been found.
            checked.extend(story_identity(story) for story in stories if story_identity(story) not in transient)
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
            "telegram_published": [],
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
    data.setdefault("telegram_published", [])
    for row in data["sent"]:
        if row.get("outcome") in ("confirmed", "attempted", "unconfirmed"):
            remember_telegram(data, row)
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


def trim_waiting_queue(settings, state):
    queue = state["queue"]
    limit = settings["max_queue_size"]
    if len(queue) < limit:
        return 0
    keep = min(QUEUE_KEEP_AFTER_TRIM, limit - 1)
    dropped = len(queue) - keep
    del queue[:dropped]
    state["queue_resets"] += 1
    LOG.warning("QUEUE TRIM #%s: removed %s older waiting article(s); kept the %s newest.",
                state["queue_resets"], dropped, len(queue))
    return dropped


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
            entries[:] = [entry for entry in entries if now - entry["published"] <= age
                          or now - entry.get("startup_selected_at", 0) < DAY]
            discarded += before - len(entries)
        state["seen"] = {url: stamp for url, stamp in state["seen"].items() if now - stamp < 7 * DAY}
        state["sent"] = [entry for entry in state["sent"] if now - entry["sent_at"] < 2 * DAY]
        candidates = []
        kinds = Counter()
        for name, items, checked, error, reasons, listing in results:
            with STATUS_LOCK:
                previous = STATUS["sources"].get(name, {})
                STATUS["sources"][name] = {"ok": not error, "error": error, "listing": listing,
                                           "queued_candidates": len(items), "filtered": reasons,
                                           "consecutive_errors": previous.get("consecutive_errors", 0) + 1 if error else 0}
            if error:
                if previous.get("error") != error or scan_number % 20 == 0:
                    LOG.warning("  [%s] Feed unavailable: %s", name, error)
                continue
            kind = listing.split(" ", 1)[0] if listing else "html"
            kinds[kind] += 1
            if listing and previous.get("listing") != listing and kind == "html":
                LOG.warning("  [%s] Using direct publisher page scraper. Source: %s", name, listing.split(" ", 1)[1])
            if listing and previous.get("listing") != listing and kind == "c14-social":
                LOG.info("  [%s] Using public updates linked to @C14_news. Source: %s", name, C14_SOCIAL_FEED)
            if reasons:
                LOG.info("  [%s] Filtered: %s", name, reasons)
            if name not in state["initialized"] and (items or not settings["startup_latest_per_source"]):
                state["initialized"].append(name)
                if items:
                    LOG.info("  [%s] Bootstrap complete: latest article selected: %s", name, items[0]["title"][:100])
            state["seen"].update(dict.fromkeys(checked, now))
            candidates.extend(items)

        added, duplicates = 0, 0
        new_counts = Counter()
        active = [state["in_flight"]] if state["in_flight"] else []
        known = state["sent"] + queue + retries + active
        for item in sorted(candidates, key=lambda entry: entry["published"]):
            if already_telegram(state, item) or any(similar(item, other) for other in known):
                duplicates += 1
                continue
            known.append(item)
            queue.append(item)
            added += 1
            new_counts[item["source"]] += 1
        dropped = trim_waiting_queue(settings, state)
        discarded += dropped
        if state_path is not None:
            save_state(state_path, state)
        if new_counts:
            LOG.info("New articles detected: %s", ", ".join(f"{name}: +{n}" for name, n in new_counts.items()))
        LOG.info(
            "Scan #%04d complete: sources %s/%s OK (RSS %s, direct pages %s, social fallback %s) | "
            "+%s detected | duplicates feed %s | discarded %s | trims %s | waiting %s/%s | "
            "retry pending %s | bootstrap %s/%s. Next scan in %ss.",
            scan_number, sum(kinds.values()), len(results), kinds["rss"], kinds["html"], kinds["c14-social"], added, duplicates,
            discarded, int(dropped > 0), len(queue), settings["max_queue_size"], len(retries),
            len(state["initialized"]), len(results), settings["poll_seconds"],
        )


def _yemot_path_parts(path):
    if not isinstance(path, str):
        return ()
    path = re.sub(r"^(?:ivr2?:|ivr2?/)", "", path, flags=re.IGNORECASE)
    return tuple(part for part in path.split("/") if part)


def _yemot_audio_identity(file):
    # Verify that a previously tracked name was not reused for a different file.
    unique_id = file.get("uniqueId")
    modified_at = file.get("mtime")
    size = str(file.get("size", ""))
    if not unique_id or not modified_at or not size.isascii() or not size.isdigit():
        return None
    return {"uniqueId": unique_id, "mtime": modified_at, "size": size}


class Yemot:
    def __init__(self):
        self.token = os.getenv("YEMOT_TOKEN", "").strip()
        self.static_token = bool(self.token)
        self.phone = os.getenv("YEMOT_PHONE", "").strip()
        self.password = os.getenv("YEMOT_PASS", "").strip()
        self.login_after = 0
        self.login_lock = Lock()
        self.uploads_file = Path(os.getenv("STATE_DIR", str(HERE / "runtime"))) / "yemot_uploads.json"

    @property
    def configured(self):
        return self.static_token or bool(self.phone and self.password)

    def session_token(self, force_refresh=False):
        with self.login_lock:
            return self._session_token(force_refresh)

    def _session_token(self, force_refresh):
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

    def cleanup_folder(self, yemot_path, upload_response, token, max_files):
        if DRY_RUN:
            return
        folder_parts = _yemot_path_parts(yemot_path)
        uploaded_parts = _yemot_path_parts(upload_response.get("path"))
        if (not uploaded_parts or uploaded_parts[:-1] != folder_parts
                or not re.fullmatch(r"[0-9]+\.wav", uploaded_parts[-1], re.IGNORECASE)):
            LOG.warning("Yemot returned no trackable audio path for %s; skipped cleanup", yemot_path)
            return

        uploaded_name = uploaded_parts[-1]
        try:
            r = requests.get(
                YEMOT_LIST_URL,
                params={"token": token, "path": yemot_path},
                timeout=(8, 30),
            )
            r.raise_for_status()
            data = r.json()
            files = data.get("files")
            if data.get("responseStatus") != "OK" or not isinstance(files, list):
                LOG.warning("Yemot did not confirm folder listing for %s", yemot_path)
                return

            audio_files = {
                file["name"]: _yemot_audio_identity(file) for file in files
                if (isinstance(file, dict) and isinstance(file.get("name"), str)
                    and file.get("exists", True) and file["name"].lower().endswith((".wav", ".mp3")))
            }
            uploaded_identity = audio_files.get(uploaded_name)
            uploaded_size = str(upload_response.get("convertedSize") or upload_response.get("size", ""))
            if not uploaded_identity or uploaded_identity["size"] != uploaded_size:
                LOG.warning("Yemot did not verify the uploaded audio in %s; skipped cleanup", yemot_path)
                return

            try:
                with self.uploads_file.open(encoding="utf-8") as handle:
                    registry = json.load(handle)
            except FileNotFoundError:
                registry = {}
            if not isinstance(registry, dict):
                raise ValueError("Invalid Yemot upload registry")
            account_key = token if self.static_token else self.phone
            account = hashlib.sha256(account_key.encode("utf-8")).hexdigest()
            folder_key = "/".join((account, *folder_parts))
            tracked = registry.get(folder_key, {})
            if not isinstance(tracked, dict):
                raise ValueError("Invalid Yemot folder upload registry")
            # Dict order is upload order, including when an old file name is assigned again.
            tracked = {
                name: identity for name, identity in tracked.items()
                if (name != uploaded_name and re.fullmatch(r"[0-9]+\.wav", name, re.IGNORECASE)
                    and identity and audio_files.get(name) == identity)
            }
            tracked[uploaded_name] = uploaded_identity
            registry[folder_key] = tracked
            save_state(self.uploads_file, registry)

            excess = len(audio_files) - max_files
            for name in list(tracked)[:max(0, excess)]:
                if name == uploaded_name:
                    break
                path = f"{yemot_path.rstrip('/')}/{name}"
                try:
                    result = requests.get(
                        YEMOT_FILE_ACTION_URL,
                        params={"token": token, "action": "delete", "what": path},
                        timeout=(8, 30),
                    )
                    result.raise_for_status()
                    deletion = result.json()
                    reports = deletion.get("reports") or []
                    confirmed = any(
                        isinstance(report, dict) and report.get("success") is True
                        and _yemot_path_parts(report.get("what")) == (*folder_parts, name)
                        for report in reports
                    )
                    if deletion.get("responseStatus") != "OK" or deletion.get("success") is not True or not confirmed:
                        LOG.warning("Yemot did not confirm deletion of %s", path)
                        break
                    tracked.pop(name)
                    save_state(self.uploads_file, registry)
                    LOG.info("Yemot cleanup: removed %s", path)
                except (requests.exceptions.RequestException, ValueError, AttributeError) as exc:
                    LOG.warning("Yemot deletion failed for %s (%s)", path, type(exc).__name__)
                    break
        except Exception as exc:
            LOG.warning("Yemot folder cleanup failed for %s (%s); upload was already confirmed",
                           yemot_path, type(exc).__name__)

    def upload(self, file, path, token, max_files):
        with log_while_waiting(f"Yemot UploadFile [{path}]"), file.open("rb") as audio:
            response = requests.post(f"{YEMOT_API}/UploadFile",
                                     params={"token": token, "path": path, "autoNumbering": "true", "convertAudio": "1"},
                                     files={"file": ("news.wav", audio, "audio/wav")}, timeout=(15, 240))
        response.raise_for_status()
        result = response.json()
        confirmed = result.get("responseStatus") == "OK"
        if confirmed:
            uploaded_path = _yemot_path_parts(result.get("path"))
            if uploaded_path and uploaded_path[:-1] != _yemot_path_parts(path):
                LOG.error("Yemot returned an upload path outside the destination %s", path)
                return False
            LOG.info("Yemot accepted the audio for %s", path)
            with log_while_waiting(f"Yemot recording cleanup [{path}]"):
                self.cleanup_folder(path, result, token, max_files)
        elif not self.static_token:
            self.token = ""
        return confirmed


def safe_error(exc):
    if isinstance(exc, requests.RequestException):
        return f"HTTP {exc.response.status_code}" if exc.response is not None else type(exc).__name__
    if isinstance(exc, RuntimeError):
        return str(exc)
    return type(exc).__name__


def source_route(source):
    return f"ivr2:{ROOT}/{source['extension']}/"


def check_yemot_routes(settings, yemot):
    destinations = {source["id"]: source_route(source) for source in settings["sources"]}
    with STATUS_LOCK:
        STATUS["routes"] = {name: {"path": path, "status": "checking"} for name, path in destinations.items()}
    try:
        token = yemot.session_token()
    except Exception as exc:
        LOG.warning("Yemot route check could not authenticate (%s)", safe_error(exc))
        with STATUS_LOCK:
            for route in STATUS["routes"].values():
                route["status"] = "auth-error"
        return False

    def check_route(item):
        name, path = item
        try:
            response = requests.get(YEMOT_LIST_URL, params={"token": token, "path": path}, timeout=(5, 12))
            response.raise_for_status()
            data = response.json()
            actual_path = data.get("thisPath")
            if data.get("responseStatus") != "OK":
                status = "rejected"
            elif _yemot_path_parts(actual_path) != _yemot_path_parts(path):
                status = "path-mismatch" if actual_path else "path-unconfirmed"
            else:
                status = "verified"
        except Exception as exc:
            LOG.warning("Yemot route check [%s] %s (%s)", name, path, safe_error(exc))
            status = "request-failed"
        with STATUS_LOCK:
            STATUS["routes"][name]["status"] = status
        LOG.info("Yemot route [%s] -> %s | %s", name, path, status)
        return status == "verified"

    with ThreadPoolExecutor(max_workers=min(5, max(1, len(destinations)))) as pool:
        results = list(pool.map(check_route, destinations.items()))
    return bool(results) and all(results)


def recent_upload_counts(state, now):
    return Counter(item["source"] for item in state["sent"]
                   if item.get("outcome") in ("confirmed", "dry-run", "attempted", "unconfirmed")
                   and now - item["sent_at"] < DAY)


def choose_next_item(settings, state, now):
    if state.get("tts_resume_at", 0) > now:
        return None, False
    if state["in_flight"] is not None:
        return copy.deepcopy(state["in_flight"]), bool(state["in_flight"].get("is_retry", False))

    counted = recent_upload_counts(state, now)
    if settings["max_uploads_24h"] and sum(counted.values()) >= settings["max_uploads_24h"]:
        return None, False
    queue, retries = state["queue"], state["retry_queue"]
    cap = settings["max_per_source_24h"]
    next_index = next((idx for idx, item in enumerate(queue) if not cap or counted[item["source"]] < cap), None)
    ready = (idx for idx, item in enumerate(retries)
             if item.get("retry_after", 0) <= now and (not cap or counted[item["source"]] < cap))
    # Give every startup source one actual attempt. After that use sports FIFO fairness.
    def first_turn(row):
        return bool(row.get("startup_selected_at")) and not row.get("attempts", 0)

    due = min(ready, key=lambda idx: (
        not first_turn(retries[idx]),
        retries[idx].get("retry_after", 0),
    ), default=None)
    is_retry = due is not None and (
        next_index is None or first_turn(retries[due])
        or state["processed_since_retry"] >= settings["retry_fairness_after"]
    )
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


def render_news_audio(item, file, folder):
    def progress(stage):
        WATCHDOG.progress("publisher", f"{item['source']}: {stage}", 240)

    generated = generate_structured_audio(
        item["body"], str(file), folder, progress=progress,
    )
    if not generated or not file.is_file():
        raise RuntimeError("Audio generation failed")


def publish_step(settings, state, state_path, yemot, *, startup_item=None):
    startup = startup_item is not None
    with STATE_LOCK:
        if startup:
            item, is_retry = dict(startup_item), False
            item.setdefault("startup_selected_at", time.time())
        else:
            item, is_retry = choose_next_item(settings, state, time.time())
            if item is None:
                return False
            save_state(state_path, state)
        if already_telegram(state, item):
            if not startup:
                state["in_flight"] = None
                save_state(state_path, state)
            return "already-processed" if startup else True
        waiting = len(state["queue"])

    source = next((s for s in settings["sources"] if s["id"] == item["source"]), None)
    title = item["title"][:100]
    if source is None:
        LOG.warning("Discarded queued article from removed source [%s]", item["source"])
        if startup:
            return "removed-source"
        with STATE_LOCK:
            state["in_flight"] = None
            save_state(state_path, state)
        return True
    name = source["name"]
    path = source_route(source)
    started = time.monotonic()
    WATCHDOG.progress("publisher", f"{item['source']}: preparing article", 240)
    with STATUS_LOCK:
        STATUS.update(queued=waiting, active={"source": item["source"], "path": path, "started_at": int(time.time())})
    attempts = item.get("attempts", 0)
    retry_note = (f" | retry #{attempts}" if attempts else " | first attempt after cooldown") if is_retry else ""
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
                outcome = "filtered"
                item["filter_reason"] = reason
            else:
                body = article.body
                item["body"] = body
        if body:
            LOG.info("  Article body: [%s] (%s chars)", name, len(body))
            with tempfile.TemporaryDirectory(prefix="israel-news-", ignore_cleanup_errors=True) as folder:
                file = Path(folder) / "news.wav"
                WATCHDOG.progress("publisher", f"{item['source']}: speech generation", 240)
                render_news_audio(item, file, folder)
                LOG.info("  Audio ready: [%s] (%.1fs since start)", name, time.monotonic() - started)
                if DRY_RUN:
                    outcome = "dry-run"
                    LOG.info("  DRY_RUN: audio generated; upload skipped for [%s].", name)
                else:
                    WATCHDOG.progress("publisher", f"{item['source']}: uploading", 600)
                    LOG.info("  Uploading [%s] -> %s", name, path)
                    with log_while_waiting("Yemot authentication"):
                        token = yemot.session_token()
                    # Persist the exact social-message identity before an irreversible upload.
                    # A transport failure is ambiguous; don't publish the same message twice.
                    if telegram_identity(item):
                        with STATE_LOCK:
                            remember_telegram(state, item)
                            save_state(state_path, state)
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
                pause = state.get("tts_resume_at", 0) - now
                if pause <= 0:
                    consecutive = state.get("tts_rate_limit_count", 0) + 1
                    pause = max(exc.retry_after, min(1800, 300 * 2 ** min(consecutive - 1, 3)))
                    state.update(tts_resume_at=now + pause, tts_rate_limit_count=consecutive)
                delay = max(delay, pause)
                LOG.warning("Google TTS HTTP 429 [%s] | server Retry-After=%ss | retry at %s UTC | scanning continues",
                            name, exc.retry_after or "unspecified", time.strftime("%H:%M:%S", time.gmtime(now + pause)))
                with STATUS_LOCK:
                    STATUS.update(tts_resume_at=now + pause, last_429_source=item["source"],
                                  last_429_at=int(now), google_retry_after_seconds=exc.retry_after or None)
            if already_telegram(state, item):
                state["sent"].append(dict(item, sent_at=now, outcome="unconfirmed"))
                if not startup: state["in_flight"] = None
                save_state(state_path, state)
                LOG.warning("Telegram upload outcome unconfirmed; identity retained, no repeated upload")
                return "unconfirmed" if startup else True
            item.update(attempts=attempts, retry_after=now + delay, is_retry=False, last_error=type(exc).__name__)
            if startup:
                pending = state["queue"] + state["retry_queue"]
                if state["in_flight"]:
                    pending.append(state["in_flight"])
                if not any(similar(item, other) for other in pending):
                    state["retry_queue"].append(item)
            else:
                state["retry_queue"].append(item)
                state["in_flight"] = None
                state["processed_since_retry"] = 0 if is_retry else state["processed_since_retry"] + 1
            save_state(state_path, state)
        outcome = "retry-pending"
        retry_note = f"retry delay {delay:.0f}s"
        LOG.error("❌ Processing failed [%s] (attempt %s) | %s | %s | %s",
                  name, attempts, retry_note, title, safe_error(exc))
    else:
        with STATE_LOCK:
            if outcome:
                state["sent"].append(dict(item, sent_at=time.time(), outcome=outcome))
                state.pop("tts_resume_at", None)
                state.pop("tts_rate_limit_count", None)
            if startup and outcome:
                for queue_name in ("queue", "retry_queue"):
                    state[queue_name][:] = [other for other in state[queue_name] if not similar(item, other)]
                if state["in_flight"] and similar(item, state["in_flight"]):
                    state["in_flight"] = None
            if not startup:
                state["in_flight"] = None
                state["processed_since_retry"] = 0 if is_retry else state["processed_since_retry"] + 1
            save_state(state_path, state)
        if outcome and item.get("startup_selected_at"):
            with STATUS_LOCK:
                startup_status = STATUS.get("startup_round", {}).get("sources", {}).get(item["source"])
                if startup_status is not None and startup_status.get("status") == "retry-pending":
                    startup_status["status"] = outcome
        if is_retry and outcome:
            LOG.info("✅ Retry succeeded: [%s] | %s", name, title)
    finally:
        with STATUS_LOCK:
            STATUS["active"] = None
    return (outcome or "skipped") if startup else True


def publish_startup_round(settings, state, state_path, yemot):
    if not settings["startup_latest_per_source"]:
        return
    sources = sorted(settings["sources"], key=lambda source: int(source["extension"]))
    startup_settings = dict(settings, max_story_age_minutes=float("inf"),
                            startup_freshness_minutes=settings["max_story_age_minutes"])
    with STATUS_LOCK:
        STATUS["startup_round"] = {
            "finished": False,
            "sources": {source["id"]: {"status": "waiting", "path": source_route(source)} for source in sources},
        }
    LOG.info("Startup round: one article per source before regular scanning")
    for source in sources:
        name = source["id"]
        path = source_route(source)
        now = time.time()
        with STATUS_LOCK:
            STATUS["startup_round"]["sources"][name]["status"] = "checking"
        WATCHDOG.progress("publisher", f"startup source {name}: checking", 600)
        LOG.info("Startup round [%s] -> %s | checking latest playable article", name, path)
        counts = recent_upload_counts(state, now)
        result = {"status": "no-playable-article"}
        if ((settings["max_uploads_24h"] and sum(counts.values()) >= settings["max_uploads_24h"]) or
              (settings["max_per_source_24h"] and counts[name] >= settings["max_per_source_24h"])):
            result["status"] = "daily-limit"
        else:
            try:
                _, items, checked, error, reasons, listing = scan_source(source, startup_settings, set(), False, now)
                if name == "n12" and len(source["listings"]) > 1 and (
                    not items or now - items[0]["published"] > settings["max_story_age_minutes"] * 60
                ):
                    secondary = dict(source, listings=source["listings"][1:])
                    _, alternate, extra_checked, extra_error, extra_reasons, extra_listing = scan_source(
                        secondary, startup_settings, set(), False, now,
                    )
                    if alternate and (not items or alternate[0]["published"] > items[0]["published"]):
                        items, error, reasons, listing = alternate, extra_error, extra_reasons, extra_listing
                    checked.extend(extra_checked)
                if error:
                    result.update(status="source-unavailable", error=error)
                elif items:
                    item = items[0]
                    age_minutes = max(0, int((now - item["published"]) / 60))
                    result.update(listing=listing, body_chars=len(item.get("body", "")), article_url=item["url"])
                    LOG.info("Startup round [%s] | article age %sm | %s", name, age_minutes, item["title"][:100])
                    if already_telegram(state, item):
                        result.update(age_minutes=age_minutes, status="already-processed")
                    elif any(sent.get("outcome") == "confirmed" and similar(item, sent)
                             for sent in state["sent"]):
                        result.update(age_minutes=age_minutes, status="already-confirmed")
                    elif state.get("tts_resume_at", 0) > time.time():
                        item.update(attempts=0, startup_selected_at=time.time(), retry_after=state["tts_resume_at"], is_retry=False)
                        pending = state["queue"] + state["retry_queue"]
                        if state["in_flight"]:
                            pending.append(state["in_flight"])
                        if not any(similar(item, other) for other in pending):
                            state["retry_queue"].append(item)
                        result.update(age_minutes=age_minutes, status="retry-pending")
                    else:
                        result.update(age_minutes=age_minutes, status=publish_step(settings, state, state_path, yemot, startup_item=item))
                    if result["status"] in ("confirmed", "dry-run", "retry-pending", "already-confirmed", "already-processed", "unconfirmed"):
                        if name not in state["initialized"]:
                            state["initialized"].append(name)
                        state["seen"].update(dict.fromkeys(checked, time.time()))
                        save_state(state_path, state)
                else:
                    result.update(listing=listing, filtered=reasons)
            except Exception as exc:
                result.update(status="error", error=safe_error(exc))
        with STATUS_LOCK:
            STATUS["startup_round"]["sources"][name].update(result)
        LOG.info("Startup round [%s] -> %s | %s", name, path, result)
    with STATUS_LOCK:
        STATUS["startup_round"]["finished"] = True
    LOG.info("Startup round finished; starting regular scanning")


def scanner_loop(settings, state, state_path):
    scan_number = 0
    next_scan = time.monotonic()
    while True:
        scan_number += 1
        started = time.monotonic()
        WATCHDOG.progress("scanner", f"scan {scan_number}", max(600, settings["poll_seconds"] + 60))
        with STATUS_LOCK:
            STATUS.update(scan_number=scan_number, scanning=True, scan_started_at=int(time.time()))
        try:
            scan(settings, state, scan_number, state_path)
        except Exception as exc:
            LOG.exception("Scanner error on scan #%s", scan_number)
            with STATUS_LOCK:
                STATUS["scan_error"] = type(exc).__name__
                STATUS["consecutive_scan_errors"] = STATUS.get("consecutive_scan_errors", 0) + 1
        else:
            with STATUS_LOCK:
                STATUS["scan_error"] = ""
                STATUS["consecutive_scan_errors"] = 0
                STATUS["last_successful_scan_at"] = int(time.time())
        finally:
            with STATUS_LOCK:
                STATUS.update(scanning=False, scan_finished_at=int(time.time()),
                              scan_duration_seconds=round(time.monotonic() - started, 1))
        next_scan += settings["poll_seconds"]
        delay = next_scan - time.monotonic()
        if delay <= 0:
            next_scan = time.monotonic()
            delay = 0
        WATCHDOG.progress("scanner", "waiting for next scan", settings["poll_seconds"] + 60)
        time.sleep(delay)


def worker(settings, yemot):
    state_dir = Path(os.getenv("STATE_DIR", str(HERE / "runtime")))
    state_path = state_dir / ("preview.json" if DRY_RUN else "state.json")
    try:
        state = load_state(state_path)
        trim_waiting_queue(settings, state)
        save_state(state_path, state)
    except (OSError, ValueError, TypeError):
        LOG.error("Unable to read or write state; worker paused to preserve publication history")
        with STATUS_LOCK:
            STATUS["mode"] = "state-error"
        WATCHDOG.fail("state file cannot be read or written")
        return
    LOG.info("=== BOT STARTED: FIFO QUEUE, SOURCE DEDUPE, %s-SECOND SCAN ===", settings["poll_seconds"])
    LOG.info("Settings: scan=%ss | waiting queue limit=%s | article retries=enabled | DRY_RUN=%s",
             settings["poll_seconds"], settings["max_queue_size"], DRY_RUN)
    LOG.info("State file: %s", state_path)
    LOG.info("Successfully loaded %s feed sources: %s", len(settings["sources"]),
             ", ".join(source["id"] for source in settings["sources"]))
    if not DRY_RUN:
        Thread(target=check_yemot_routes, args=(settings, yemot), daemon=True, name="yemot-route-check").start()
    with STATUS_LOCK:
        STATUS["mode"] = "startup-round"
    publish_startup_round(settings, state, state_path, yemot)
    with STATUS_LOCK:
        STATUS["mode"] = "dry-run" if DRY_RUN else "running"
    WATCHDOG.progress("scanner", "starting scanner", 60)
    Thread(target=WATCHDOG.run, args=(scanner_loop, "scanner", settings, state, state_path),
           daemon=True, name="news-scanner").start()
    previous_wait_reason = None
    while True:
        WATCHDOG.progress("publisher", "checking waiting queue", 180)
        try:
            worked = publish_step(settings, state, state_path, yemot)
            with STATE_LOCK, STATUS_LOCK:
                now = time.time()
                counts = recent_upload_counts(state, now)
                total_limit = settings["max_uploads_24h"]
                source_limit = settings["max_per_source_24h"]
                wait_reason = "waiting-for-news"
                if worked:
                    wait_reason = "processing"
                elif state.get("tts_resume_at", 0) > now:
                    wait_reason = "tts-rate-limit"
                elif total_limit and sum(counts.values()) >= total_limit:
                    wait_reason = "daily-limit"
                elif state["queue"] and source_limit and all(
                    counts[item["source"]] >= source_limit for item in state["queue"]
                ):
                    wait_reason = "source-daily-limit"
                elif state["retry_queue"]:
                    wait_reason = "waiting-for-retry"
                STATUS.update(publisher_status=wait_reason, consecutive_worker_errors=0,
                              daily_limits={"total": total_limit, "per_source": source_limit},
                              uploads_by_source=dict(counts))
                if wait_reason != previous_wait_reason:
                    LOG.info("Publisher status: %s", wait_reason)
                    previous_wait_reason = wait_reason
                STATUS.update(queued=len(state["queue"]), retry_pending=len(state["retry_queue"]),
                              sent_last_24h=sum(item.get("outcome") == "confirmed" and now - item["sent_at"] < DAY
                                                for item in state["sent"]),
                              tts_resume_at=state.get("tts_resume_at", 0))
        except Exception as exc:
            LOG.error("Worker error: %s", safe_error(exc))
            with STATUS_LOCK:
                STATUS["consecutive_worker_errors"] = STATUS.get("consecutive_worker_errors", 0) + 1
                errors = STATUS["consecutive_worker_errors"]
                STATUS.update(active=None, publisher_status="worker-error", last_worker_error=type(exc).__name__)
            time.sleep(min(30, 2 ** min(errors, 5)) - 1)
            worked = False
        if not worked:
            time.sleep(1)


@app.get("/")
@app.get("/health")
def health():
    with STATUS_LOCK:
        payload = copy.deepcopy(STATUS)
    runtime = WATCHDOG.snapshot()
    payload["watchdog"] = runtime
    payload["healthy"] = (
        runtime["ok"] and payload["mode"] not in ("awaiting-config", "state-error")
        and payload.get("consecutive_scan_errors", 0) < 3
        and payload.get("consecutive_worker_errors", 0) < 3
    )
    return jsonify(payload), (200 if payload["healthy"] else 503)


@app.get("/monitor")
def monitor():
    payload, status = health()
    data = payload.get_json()
    problems = []
    if status != 200:
        problems.append("worker-unhealthy")
    for name, source in data["sources"].items():
        if source.get("consecutive_errors", 0) >= 3:
            problems.append(f"{name}:source-unavailable")
    if data.get("tts_resume_at", 0) > time.time():
        problems.append("tts-rate-limit")
    if data.get("publisher_status") in ("daily-limit", "source-daily-limit"):
        problems.append(data["publisher_status"])
    data["monitor_healthy"] = not problems
    data["monitor_problems"] = problems
    return jsonify(data), (200 if not problems else 503)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S", stream=sys.stdout)
    build = hashlib.sha256()
    for filename in ("news_bot.py", "publishers.py", "speech.py", "config.json", "runtime_watchdog.py"):
        build.update((HERE / filename).read_bytes())
    deployment = {"build": build.hexdigest()[:12], "commit": os.getenv("RENDER_GIT_COMMIT", "").strip()[:12]}
    STATUS["deployment"] = deployment
    LOG.info("Deployment build %s | Git commit %s", deployment["build"], deployment["commit"] or "unavailable")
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
        WATCHDOG.progress("publisher", "starting worker", 120)
        WATCHDOG.start()
        Thread(target=WATCHDOG.run, args=(worker, "publisher", settings, yemot),
               daemon=True, name="news-worker").start()
    else:
        STATUS["mode"] = "awaiting-config"
        WATCHDOG.fail("missing Yemot credentials or invalid destination")
        LOG.warning("❌ Set YEMOT_NEWS_ROOT and Yemot credentials, or set DRY_RUN=1 for a preview")
    serve(app, host="0.0.0.0", port=int(os.getenv("PORT", "10000")), threads=4)
