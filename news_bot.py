"""Independent Render worker for Hebrew publisher news."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import copy
from dataclasses import asdict
from difflib import SequenceMatcher
import json
import logging
import os
from pathlib import Path
import re
import tempfile
from threading import Lock, Thread
import time

from flask import Flask, jsonify
from gtts.tts import gTTSError
import requests
from waitress import serve

from publishers import ARTICLE_SCAN_LIMIT, inspect_article, read_listing, reason_to_skip
from speech import generate_structured_audio

LOG = logging.getLogger("israel-news")
HERE = Path(__file__).resolve().parent
DAY = 86400
DAY_LIMIT = 24 * 3600
STATUS_LOCK = Lock()
STATUS = {"mode": "starting", "queued": 0, "retry_pending": 0, "sources": {}, "sent_last_24h": 0}
ROOT = ""
DRY_RUN = os.getenv("DRY_RUN", "").strip() == "1"
YEMOT_API = "https://www.call2all.co.il/ym/api"
YEMOT_LIST_URL = f"{YEMOT_API}/GetFilesList"
YEMOT_DEL_URL = f"{YEMOT_API}/DeleteFile"
app = Flask(__name__)

TITLE_NOISE = {"של", "את", "עם", "על", "כל", "כך", "הוא", "היא", "חדשות", "גם", "עוד",
               "זה", "זו", "יש", "כי", "לא", "רק", "או", "היום", "אחרי", "לפני"}


def config():
    with (HERE / "config.json").open(encoding="utf-8") as handle:
        settings = json.load(handle)
    settings.setdefault("max_queue_size", 10)
    settings.setdefault("max_files_per_folder", 800)
    settings.setdefault("retry_fairness_after", 3)
    numbers = ("poll_seconds", "max_queue_size", "max_uploads_24h",
               "max_per_source_24h", "max_story_age_minutes", "max_pending_per_source",
               "max_excerpt_chars", "max_files_per_folder", "retry_fairness_after")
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
    max_from_source = min(2, settings["max_pending_per_source"])
    if not initialized and settings["startup_latest_per_source"] == 0:
        return source["id"], [], [item.url for item in stories], "", {"startup_baseline": len(stories)}
    ordered = sorted(stories, key=lambda item: item.published or now, reverse=True)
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
            if why != "unavailable":
                checked.append(ordered_story_url)
            continue
        checked.append(story.url)
        if not is_fresh(story, now, age):
            reasons["unknown-or-stale-date"] += 1
            continue
        selected.append(asdict(story))
        if len(selected) >= max_from_source:
            break
    if not initialized:
        checked.extend(item.url for item in stories)
        selected = sorted(selected, key=lambda item: item["published"], reverse=True)[:settings["startup_latest_per_source"]]
    return source["id"], selected, checked, "", dict(reasons)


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
            "round_sent_sources": [],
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
    data.setdefault("round_sent_sources", [])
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


def enforce_queue_limit_keep_first(queue, max_queue_size, state):
    if len(queue) >= max_queue_size:
        removed_count = max(0, len(queue) - 1)
        first_kept = queue[0]
        queue[:] = [first_kept]
        state["queue_resets"] = int(state.get("queue_resets", 0)) + 1
        LOG.warning(
            "❌ QUEUE LIMIT %s REACHED (#%s): dropped %s item(s), kept first item [%s] %s",
            max_queue_size, state["queue_resets"], removed_count,
            first_kept["source"], first_kept["title"],
        )
        return removed_count, 1
    return 0, 0


def log_scan_summary(scan_number, settings, state, added, dup_skipped, resets, dropped, new_counts):
    ok_count = sum(1 for info in STATUS["sources"].values() if info.get("ok"))
    total_sources = len(settings["sources"])
    waiting = len(state.get("queue", []))
    retrying = len(state.get("retry_queue", []))
    bootstrapped = len(state.get("initialized", []))
    if new_counts:
        details = ", ".join(f"{name}: +{count}" for name, count in new_counts.items())
        LOG.info("✅ New articles queued: %s", details)
    LOG.info(
        "Scan #%04d complete | sources=%s/%s OK | added=+%s | dup_skipped=%s | "
        "dropped=%s | resets=%s | queue=%s/%s | retry_queue=%s | "
        "bootstrap=%s/%s | next_scan=%ss",
        scan_number, ok_count, total_sources, added, dup_skipped, dropped, resets,
        waiting, settings["max_queue_size"], retrying, bootstrapped, total_sources,
        settings["poll_seconds"],
    )


def scan(settings, state, scan_number=0):
    now = time.time()
    age_seconds = settings["max_story_age_minutes"] * 60
    queue = [item for item in state.setdefault("queue", [])
             if now - item["published"] <= age_seconds]
    state["queue"] = queue
    state["retry_queue"] = [item for item in state["retry_queue"]
                            if now - item["published"] <= age_seconds]
    state["sent"] = [item for item in state["sent"] if now - item["sent_at"] < 2 * DAY]
    state["seen"] = {url: stamp for url, stamp in state["seen"].items() if now - stamp < 7 * DAY}
    candidates = []
    with ThreadPoolExecutor(max_workers=len(settings["sources"])) as pool:
        jobs = [pool.submit(scan_source, source, settings, set(state["seen"]),
                            source["id"] in state["initialized"], now) for source in settings["sources"]]
        for job in jobs:
            try:
                name, items, checked, error, reasons = job.result()
            except (requests.RequestException, TypeError, ValueError) as exc:
                LOG.warning("❌ Source scan failed (%s)", type(exc).__name__)
                continue
            with STATUS_LOCK:
                STATUS["sources"][name] = {"ok": not error, "queued_candidates": len(items), "filtered": reasons}
            if error:
                LOG.warning("❌ [%s] SCAN ERROR: %s", name, error)
                continue
            LOG.info("✅ [%s] eligible=%s | filtered=%s", name, len(items), reasons or {})
            if name not in state["initialized"]:
                state["initialized"].append(name)
            state["seen"].update(dict.fromkeys(checked, now))
            candidates.extend(items)

    added = 0
    dup_skipped = 0
    resets = 0
    dropped = 0
    new_counts = Counter()
    for item in sorted(candidates, key=lambda entry: entry["published"]):
        if any(similar(item, other) for other in state["sent"] + queue + state["retry_queue"]):
            dup_skipped += 1
            LOG.info("[%s] DUPLICATE SKIPPED: %s", item["source"], item["title"])
            continue
        queue.append(item)
        added += 1
        new_counts[item["source"]] += 1
        LOG.info("QUEUE ADD #%s [%s] (pos=%s/%s): %s",
                 added, item["source"], len(queue), settings["max_queue_size"], item["title"])
        removed_now, did_reset = enforce_queue_limit_keep_first(queue, settings["max_queue_size"], state)
        if did_reset:
            resets += 1
            dropped += removed_now
    log_scan_summary(scan_number, settings, state, added, dup_skipped, resets, dropped, dict(new_counts))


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
        self.login_after = time.monotonic() + 300
        response = requests.get(f"{YEMOT_API}/Login",
                                params={"username": self.phone, "password": self.password}, timeout=(8, 20))
        response.raise_for_status()
        data = response.json()
        if data.get("responseStatus") != "OK" or not data.get("token"):
            raise RuntimeError("Yemot login rejected")
        self.token = data["token"]
        LOG.info("✅ Yemot Login OK: session token refreshed.")
        return self.token

    def cleanup_folder(self, path, max_files):
        if DRY_RUN or not self.configured:
            return
        clean_path = path.removeprefix("ivr2:").strip("/")
        if not clean_path:
            return
        try:
            token = self.session_token()
            resp = requests.get(YEMOT_LIST_URL, params={"token": token, "path": clean_path}, timeout=(8, 30))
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
                    del_resp = requests.get(YEMOT_DEL_URL, params={"token": token, "path": f"{clean_path}/{fname}"}, timeout=(8, 30))
                    del_resp.raise_for_status()
                    deleted += 1
                LOG.info("✅ Yemot cleanup: removed %s old file(s) from %s.", deleted, clean_path)
        except Exception as exc:
            LOG.warning("❌ Yemot cleanup skipped for %s (%s)", clean_path, type(exc).__name__)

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


def limited_excerpt(text, maximum):
    if len(text) <= maximum:
        return text
    head = text[:maximum]
    endings = list(re.finditer(r"[.!?](?=\s)", head))
    if endings and endings[-1].end() > maximum // 2:
        return head[:endings[-1].end()]
    return head.rsplit(" ", 1)[0].rstrip(",;:-") + "."


def choose_next_item(settings, state, now):
    if state.get("tts_resume_at", 0) > now:
        LOG.info("Publish paused: TTS cooldown active (%ss left)", int(state["tts_resume_at"] - now))
        return None, False
    if state.get("in_flight") is not None:
        return copy.deepcopy(state["in_flight"]), bool(state["in_flight"].get("is_retry", False))

    counted = [item for item in state["sent"] if now - item["sent_at"] < DAY_LIMIT]
    if len(counted) >= settings["max_uploads_24h"]:
        LOG.info("Publish capped: reached max_uploads_24h=%s", settings["max_uploads_24h"])
        return None, False
    count_by_source = Counter(item["source"] for item in counted)

    all_source_ids = [s["id"] for s in settings.get("sources", [])]
    round_sent = list(dict.fromkeys(state.setdefault("round_sent_sources", [])))
    queue = state.setdefault("queue", [])
    retry_queue = state.setdefault("retry_queue", [])

    due_retry_indices = [
        idx for idx, entry in enumerate(retry_queue)
        if float(entry.get("retry_after", 0) or 0) <= now
        and count_by_source[entry["source"]] < settings["max_per_source_24h"]
    ]
    due_retry_idx = min(due_retry_indices, key=lambda idx: float(retry_queue[idx].get("retry_after", 0) or 0)) if due_retry_indices else None

    eligible_queue_indices = [
        idx for idx, entry in enumerate(queue)
        if count_by_source[entry["source"]] < settings["max_per_source_24h"]
    ]
    unseen_in_round = [
        idx for idx in eligible_queue_indices
        if queue[idx]["source"] not in round_sent
    ]
    if not unseen_in_round and round_sent and eligible_queue_indices:
        round_sent.clear()
        state["round_sent_sources"] = []
        unseen_in_round = list(eligible_queue_indices)

    processed_since_retry = int(state.get("processed_since_retry", 0))
    select_retry = due_retry_idx is not None and (not eligible_queue_indices or processed_since_retry >= settings["retry_fairness_after"])

    if select_retry:
        chosen = retry_queue.pop(due_retry_idx)
        chosen.pop("retry_after", None)
        chosen["is_retry"] = True
        is_retry = True
    elif unseen_in_round:
        chosen = queue.pop(unseen_in_round[0])
        chosen["is_retry"] = False
        is_retry = False
        if chosen["source"] not in round_sent:
            round_sent.append(chosen["source"])
        if all_source_ids and all(sid in round_sent for sid in all_source_ids):
            state["round_sent_sources"] = []
        else:
            state["round_sent_sources"] = round_sent
    elif eligible_queue_indices:
        chosen = queue.pop(eligible_queue_indices[0])
        chosen["is_retry"] = False
        is_retry = False
    elif due_retry_idx is not None:
        chosen = retry_queue.pop(due_retry_idx)
        chosen.pop("retry_after", None)
        chosen["is_retry"] = True
        is_retry = True
    else:
        return None, False

    state["in_flight"] = chosen
    return copy.deepcopy(chosen), is_retry


def publish_step(settings, state, state_path, yemot):
    now = time.time()
    item, is_retry = choose_next_item(settings, state, now)
    if item is None:
        return
    save_state(state_path, state)

    source = next(s for s in settings["sources"] if s["id"] == item["source"])
    path = f"ivr2:{ROOT}/{source['extension']}/" if ROOT else f"ivr2:[news-root]/{source['extension']}/"
    attempt_note = f" | retry #{int(item.get('attempts', 0)) + 1}" if is_retry else " | first-try"
    round_count = len(state.get("round_sent_sources", []))
    LOG.info("START UPLOAD [%s] -> %s | title=%s | round=%s/%s | queue_left=%s | retry_left=%s%s",
             source["name"], path, item["title"], round_count, len(settings["sources"]),
             len(state.get("queue", [])), len(state.get("retry_queue", [])), attempt_note)

    with tempfile.TemporaryDirectory(prefix="israel-news-") as folder:
        file = Path(folder) / "news.wav"
        try:
            token = "" if DRY_RUN else yemot.session_token()
            excerpt = limited_excerpt(item["summary"], settings["max_excerpt_chars"])
            title = item["title"].rstrip(".")
            narration = f"{source['name']}. {title}.\n{excerpt}"
            if not generate_structured_audio(narration, str(file), folder):
                raise RuntimeError("No audio produced")
            LOG.info("✅ AUDIO READY [%s] | file_bytes=%s | chars=%s",
                     source["name"], file.stat().st_size, len(narration))
        except Exception as exc:
            attempts = int(item.get("attempts", 0)) + 1
            delay = min(600, 30 * (2 ** min(attempts - 1, 5)))
            if isinstance(exc, gTTSError) and "429" in str(exc):
                pause = min(1800, 300 * (2 ** min(attempts - 1, 3)))
                state["tts_resume_at"] = time.time() + pause
                delay = max(delay, pause)
                LOG.warning("❌ TTS HTTP 429: pausing narration for %ss across all sources.", pause)
            item["attempts"] = attempts
            item["retry_after"] = time.time() + delay
            item["is_retry"] = False
            state.setdefault("retry_queue", []).append(item)
            state["in_flight"] = None
            save_state(state_path, state)
            LOG.warning("❌ AUDIO/PREP FAILED [%s] (attempt=%s, retry_in=%ss) | title=%s | err=%s",
                        source["name"], attempts, delay, item["title"], type(exc).__name__)
            return

        publication = dict(item, sent_at=time.time(), outcome="attempted")
        state["sent"].append(publication)
        state["in_flight"] = None
        state["processed_since_retry"] = 0 if is_retry else int(state.get("processed_since_retry", 0)) + 1
        state.pop("tts_resume_at", None)
        save_state(state_path, state)

        if DRY_RUN:
            publication["outcome"] = "dry-run"
            LOG.info("✅ DRY-RUN OK [%s] -> %s | bytes=%s | title=%s",
                     source["name"], path, file.stat().st_size, item["title"])
            return
        try:
            confirmed = yemot.upload(file, path, token, settings["max_files_per_folder"])
        except (requests.RequestException, OSError, ValueError) as exc:
            response = getattr(exc, "response", None)
            publication["outcome"] = "unconfirmed"
            LOG.warning("❌ UPLOAD UNCONFIRMED [%s] -> %s (%s) | title=%s",
                        source["name"], path, response.status_code if response is not None else type(exc).__name__,
                        item["title"])
            return
        now_after = time.time()
        sent_24h_now = sum(1 for s in state["sent"] if s.get("outcome") == "confirmed" and now_after - s["sent_at"] < DAY)
        src_24h_now = sum(1 for s in state["sent"] if s.get("outcome") == "confirmed" and s["source"] == item["source"] and now_after - s["sent_at"] < DAY)
        publication["outcome"] = "confirmed" if confirmed else "rejected"
        if confirmed:
            LOG.info("✅ UPLOAD OK [%s] -> %s | title=%s | queue_left=%s | src_24h=%s/%s | total_24h=%s/%s",
                     source["name"], path, item["title"], len(state.get("queue", [])),
                     src_24h_now, settings["max_per_source_24h"], sent_24h_now, settings["max_uploads_24h"])
        else:
            LOG.warning("❌ UPLOAD REJECTED BY YEMOT [%s] -> %s | title=%s", source["name"], path, item["title"])


def worker(settings, yemot):
    state_dir = Path(os.getenv("STATE_DIR", str(HERE / "runtime")))
    state_path = state_dir / ("preview.json" if DRY_RUN else "state.json")
    try:
        state = load_state(state_path)
    except (OSError, ValueError):
        LOG.error("❌ Unable to read state; worker paused to preserve publication history")
        with STATUS_LOCK:
            STATUS["mode"] = "state-error"
        return
    with STATUS_LOCK:
        STATUS["mode"] = "dry-run" if DRY_RUN else "running"
    LOG.info("✅ Worker started | mode=%s | root=%s | poll=%ss | age=%sm | queue_limit=%s | max_per_source=%s",
             STATUS["mode"], ROOT or "[news-root]", settings["poll_seconds"],
             settings["max_story_age_minutes"], settings["max_queue_size"],
             min(2, settings["max_pending_per_source"]))
    scan_number = 0
    while True:
        scan_number += 1
        try:
            scan(settings, state, scan_number=scan_number)
            save_state(state_path, state)
            publish_step(settings, state, state_path, yemot)
            save_state(state_path, state)
            now_stat = time.time()
            with STATUS_LOCK:
                STATUS["queued"] = len(state.get("queue", []))
                STATUS["retry_pending"] = len(state.get("retry_queue", []))
                STATUS["sent_last_24h"] = sum(
                    item["outcome"] == "confirmed" and now_stat - item["sent_at"] < DAY for item in state["sent"]
                )
        except Exception:
            LOG.exception("❌ News cycle failed; next scan will retry")
        time.sleep(settings["poll_seconds"])


@app.get("/")
@app.get("/health")
def health():
    with STATUS_LOCK:
        return jsonify(STATUS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="Check public sources without sending to Yemot")
    args = parser.parse_args()
    settings = config()
    ROOT = os.getenv("YEMOT_NEWS_ROOT", "").strip().strip("/") or str(settings.get("yemot_root", "")).strip().strip("/")
    yemot = Yemot()
    if DRY_RUN or (re.fullmatch(r"[0-9]+(?:/[0-9]+)*", ROOT) and yemot.configured):
        Thread(target=worker, args=(settings, yemot), daemon=True, name="news-worker").start()
    else:
        STATUS["mode"] = "awaiting-config"
        LOG.warning("❌ Set YEMOT_NEWS_ROOT and Yemot credentials, or set DRY_RUN=1 for a preview")
    serve(app, host="0.0.0.0", port=int(os.getenv("PORT", "10000")), threads=4)
