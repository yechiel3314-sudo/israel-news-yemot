"""Bounded GitHub Actions runner for the existing Israel news bot."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from copy import deepcopy
from collections import Counter
import hashlib
import json
import logging
import os
import re
import sys
import time

import requests
import news_bot as bot

HERE = Path(__file__).resolve().parent
STATE_DIR = Path(os.environ.get("STATE_DIR", str(HERE / ".news-state")))
STATE_PATH = STATE_DIR / "state.json"
ROOT = "3/1"
ALLOWED = {f"ivr2:{ROOT}/{i}/" for i in range(1, 6)}
LOOKBACK = 35 * 60
RECOVERY_SECONDS = 150 * 60
MAX_BATCH = 15
PREFERRED_PER_SOURCE = 3
MAX_WORK_SECONDS = 24 * 60
ORIGINAL_SAVE = bot.save_state
LOG = logging.getLogger("israel-news")


def save_state(path, state):
    """Public git state contains identity/checkpoints, not scraped article bodies."""
    if Path(path) == STATE_PATH:
        state = deepcopy(state)
        for key in ("queue", "retry_queue", "sent"):
            for item in state.get(key, []):
                item.pop("body", None)
                item.pop("summary", None)
        if isinstance(state.get("in_flight"), dict):
            state["in_flight"].pop("body", None)
            state["in_flight"].pop("summary", None)
    ORIGINAL_SAVE(path, state)


def revision():
    h = hashlib.sha256()
    for name in ("scheduled_news.py", "news_bot.py", "publishers.py", "speech.py", "config.json"):
        h.update((HERE / name).read_bytes())
    return h.hexdigest()


class ScheduledYemot(bot.Yemot):
    """Use the explicit API-key header; never put credentials in URLs or logs."""
    def __init__(self):
        super().__init__()
        if not self.token:
            raise RuntimeError("YEMOT_TOKEN required")
        self.static_token = True

    def session_token(self, force_refresh=False):
        return self.token

    def request(self, endpoint, data, *, files=None, timeout=(8, 35)):
        r = requests.post(f"{bot.YEMOT_API}/{endpoint}", data=data,
                          files=files, headers={"Authorization": self.token, "Accept": "application/json"},
                          timeout=timeout)
        r.raise_for_status()
        return r.json()

    def list_exact(self, path):
        if path not in ALLOWED:
            raise RuntimeError("Unexpected news route")
        d = self.request("GetIVR2Dir", {"path": path})
        if d.get("responseStatus") != "OK" or bot._yemot_path_parts(d.get("thisPath")) != bot._yemot_path_parts(path) or not isinstance(d.get("files"), list):
            raise RuntimeError("Yemot did not verify news route")
        return d["files"]

    def preflight(self):
        listings = {path: self.list_exact(path) for path in sorted(ALLOWED)}
        LOG.info("Yemot read-only credential and all five routes verified")
        for path, files in listings.items():
            try:
                if not self.retain(path, listed=files):
                    LOG.warning("Retention pending for %s", path)
            except Exception as exc:
                LOG.warning("Retention skipped for %s: %s", path, type(exc).__name__)

    def upload(self, file, path, token, max_files):
        if path not in ALLOWED:
            raise RuntimeError("Unexpected upload destination")
        with file.open("rb") as audio:
            result = self.request("UploadFile", {"path": path, "autoNumbering": "true", "convertAudio": "1"},
                                  files={"file": ("news.wav", audio, "audio/wav")}, timeout=(15, 240))
        if result.get("responseStatus") != "OK":
            return False
        parts = bot._yemot_path_parts(result.get("path"))
        if not parts or (parts[:-1] != bot._yemot_path_parts(path) or not re.fullmatch(r"[0-9]+\.wav", parts[-1], re.I)):
            LOG.warning("Yemot accepted upload but did not return an exact audio path; cleanup skipped")
            return True
        try:
            if not self.record_and_limit(path, parts[-1], max_files):
                LOG.warning("Retention pending for %s", path)
        except Exception as exc:
            # Never retry an already-confirmed upload because maintenance failed.
            LOG.warning("Retention skipped after confirmed upload: %s", type(exc).__name__)
        return True

    def record_and_limit(self, path, uploaded, max_files):
        return self.retain(path, max_files)

    def _retention_inventory(self, path, *, listed=None):
        if path not in ALLOWED:
            raise RuntimeError("Unexpected retention route")
        return {f["name"]:f for f in (self.list_exact(path) if listed is None else listed)
                if isinstance(f,dict) and isinstance(f.get("name"),str) and f.get("exists",True)}

    @staticmethod
    def _retention_numbered(files):
        result = sorted((int(n.split(".")[0]),n) for n in files if re.fullmatch(r"[0-9]+\.wav",n,re.I))
        if len({i for i,_ in result}) != len(result):
            raise RuntimeError("Ambiguous numeric slots")
        return result

    def retain(self, folder, max_files=150, *, nightly=False, listed=None):
        """Keep at most 150 newest numbered article recordings after uploads, plus a daily safeguard.
        At slot 950 the same rollover executes immediately. Only numeric WAVs are eligible.
        """
        if folder not in ALLOWED or max_files != 150:
            raise RuntimeError('Invalid retention scope')
        files=self._retention_inventory(folder, listed=listed)
        numbered=self._retention_numbered(files)
        if not numbered:
            return True
        high=numbered[-1][0]
        if nightly:
            if len(numbered)<=max_files and high<700:
                return True
        elif len(numbered)<=max_files and high<950-1:
            return True
        if any(not bot._yemot_audio_identity(files[n]) for _,n in numbered):
            LOG.warning('Retention identity unavailable in %s', folder)
            return False
        keep=numbered[-max_files:]
        keep_names={name for _,name in keep}
        old=[name for _,name in numbered if name not in keep_names]
        protected={n:bot._yemot_audio_identity(f) for n,f in files.items()
                   if not re.fullmatch(r"\d+\.wav",n,re.IGNORECASE)}
        for i in range(0,len(old),15):
            batch=old[i:i+15]
            # Do not delete a name that was overwritten after the original listing.
            current=self._retention_inventory(folder)
            safe=[n for n in batch if bot._yemot_audio_identity(files[n])
                  and n in current and bot._yemot_audio_identity(current[n])==bot._yemot_audio_identity(files[n])]
            if safe:
                try:
                    result=self.request("FileAction", {"action": "delete", **{f"what{i}": folder+n for i,n in enumerate(safe)}})
                    if result.get("responseStatus")!="OK":
                        LOG.warning("News retention: deletion batch not fully confirmed in %s",folder)
                        return False
                except Exception as e:
                    LOG.warning("News retention: batch error %s (%s)",folder,type(e).__name__)
                    return False
        current=self._retention_inventory(folder)
        if any(n in current for n in old):
            LOG.warning("News retention: old audio remains in %s; no renumbering attempted.",folder)
            return False
        # New external uploads or modified files abort renumbering instead of risking collisions.
        current_numbered=self._retention_numbered(current)
        if set(n for _,n in current_numbered)!=keep_names:
            LOG.warning("News retention: folder changed during cleanup %s; no renumbering attempted.",folder)
            return False
        if any(bot._yemot_audio_identity(files[n])!=bot._yemot_audio_identity(current[n]) for n in keep_names):
            LOG.warning("News retention: a kept recording changed in %s; skipped moves.",folder)
            return False
        should_renumber=high>=700
        if should_renumber:
            occupied=set(current)
            for slot,(_,name) in enumerate(keep):
                dest=f"{slot:03d}.wav"
                if name==dest:
                    continue
                # Never overwrite a surviving recording or a protected filename.
                if dest in occupied:
                    LOG.warning("News retention: occupied target in %s; stopping safely.",folder)
                    return False
                try:
                    d=self.request("FileAction", {"action": "move", "what0": folder+name, "target": folder+dest})
                    reports=d.get("reports") or []
                    if d.get("responseStatus")!="OK" or d.get("success") is False or any(
                        isinstance(report,dict) and report.get("success") is False for report in reports
                    ):
                        LOG.warning("News retention: move not confirmed in %s; original retained.",folder)
                        return False
                except Exception as e:
                    LOG.warning("News retention: move failed in %s (%s); original retained.",folder,type(e).__name__)
                    return False
                occupied.remove(name);occupied.add(dest)
        final=self._retention_inventory(folder)
        final_wavs=self._retention_numbered(final)
        protected_ok=all(name in final and bot._yemot_audio_identity(final[name])==identity for name,identity in protected.items())
        expected_names={f"{i:03d}.wav" for i in range(len(keep))} if should_renumber else keep_names
        expected_sizes={f"{i:03d}.wav" if should_renumber else name: str(files[name].get("size",""))
                        for i,(_,name) in enumerate(keep)}
        sizes_ok=all(name in final and str(final[name].get("size",""))==size
                     for name,size in expected_sizes.items())
        if not protected_ok or not sizes_ok or set(n for _,n in final_wavs)!=expected_names:
            LOG.warning("News retention: final verification not confirmed in %s.",folder)
            return False
        LOG.info("News retention verified: %s, before=%d, deleted=%d, kept=%d, renumbered=%s",
                    folder,len(numbered),len(old),len(keep),should_renumber)
        return True



def pending(state):
    return state["queue"] + state["retry_queue"] + ([state["in_flight"]] if state.get("in_flight") else [])


def still_recent(item, now):
    return now - item.get("published", 0) <= LOOKBACK or now - item.get("startup_selected_at", 0) <= bot.DAY


def c14_full_article(item):
    from urllib.parse import urlsplit
    body = str(item.get("body") or "").strip()
    normalized = bot.normalize(body)
    host = (urlsplit(item.get("url", "")).hostname or "").lower()
    return (
        host in {"c14.co.il", "www.c14.co.il"}
        and len(body) >= 250 and len(normalized.split()) >= 40
        and len([line for line in body.splitlines() if line.strip()]) >= 2
        and normalized not in {bot.normalize(str(item.get("title") or "")),
                               bot.normalize(str(item.get("summary") or ""))}
        and not body.endswith(("...", "…"))
    )


def scan_once(settings, state):
    now = time.time()
    state["sent"] = [row for row in state["sent"] if now - row.get("sent_at", 0) < 7 * bot.DAY]
    deferred = state.setdefault("deferred", [])
    def remember_deferred(row, reason):
        item = {k:v for k,v in row.items() if k not in ("body","summary")}
        deferred.append(dict(item, deferred_at=now, deferred_reason=reason))
        LOG.warning("Deferred article %s: %s", row.get("source"), reason)
    for key in ("queue", "retry_queue"):
        keep = []
        for row in state[key]:
            if now - row.get("detected_at", row.get("published",0)) <= RECOVERY_SECONDS or (
                row.get("startup_selected_at") and now-row["startup_selected_at"] <= bot.DAY):
                keep.append(row)
            else:
                remember_deferred(row, "pending-expired")
        state[key] = keep
    gaps = state.setdefault("source_gap_since", {})
    previous_scan = state.get("last_scan_at", now)
    if now-previous_scan > LOOKBACK:
        for sid in state["initialized"]:
            gaps.setdefault(sid, previous_scan)
    def age_for_source(sid):
        return min(RECOVERY_SECONDS/60, 35+max(0, now-gaps[sid])/60) if sid in gaps else 35
    old_revision = state.get("bootstrap_revision")
    current_revision = revision()
    if old_revision != current_revision:
        state["bootstrap_revision"] = current_revision
        # Keep existing source checkpoints when only code or speech changes.
        active_source_ids = {source["id"] for source in settings["sources"]}
        state["initialized"] = [sid for sid in state["initialized"] if sid in active_source_ids]
        LOG.info("New code/feed revision; preserving existing source checkpoints")
    known = state["sent"] + pending(state)
    initialized = set(state["initialized"])

    def read(source):
        seen = {bot.story_identity(row) for row in known if row["source"] == source["id"]}
        seen.update(state.get("telegram_published", ()))
        first = source["id"] not in initialized
        opts = dict(settings, max_story_age_minutes=float("inf") if first else age_for_source(source["id"]),
                    startup_latest_per_source=1)
        # C14 must be a full article from the publisher site, never a short social post.
        if source["id"] == "c14":
            source = dict(source, social_fallback=False)
        # For C14, inspect more than one candidate so a short latest item does not block a full initial article.
        result = bot.scan_source(source, opts, seen, not first or source["id"] == "c14", now)
        if source["id"] == "c14" and not result[3]:
            sid, items, checked, error, reasons, listing = result
            valid = [item for item in items if c14_full_article(item)]
            if len(valid) != len(items):
                LOG.warning("C14: skipped %d non-full article(s)", len(items) - len(valid))
            return sid, valid, checked, error, reasons, listing
        return result

    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = [pool.submit(read, source) for source in settings["sources"]]
        healthy = 0
        added = 0
        for source, future in zip(settings["sources"], futures):
            sid = source["id"]
            try:
                _, items, _, error, reasons, listing = future.result()
            except Exception as exc:
                gaps.setdefault(sid, now)
                LOG.warning("Source %s unavailable: %s", sid, type(exc).__name__)
                continue
            if error:
                gaps.setdefault(sid, now)
                LOG.warning("Source %s unavailable: %s", sid, error)
                continue
            if any(reasons.get(r) for r in ("unavailable","body-unavailable","scan-cap")):
                gaps.setdefault(sid, now)
            else:
                gaps.pop(sid, None)
            healthy += 1
            first = sid not in initialized
            for item in sorted(items, key=lambda row: row["published"], reverse=True):
                if bot.already_telegram(state, item) or any(bot.similar(item, other) for other in known):
                    if first:
                        initialized.add(sid)
                    continue
                item["detected_at"] = now
                item["attempts"] = 0
                if first:
                    item["startup_selected_at"] = now
                state["queue"].append(item)
                known.append(item)
                added += 1
                if first:
                    initialized.add(sid)
                    break
            LOG.info("Source %s OK (%s), candidates=%d", sid, listing.split(" ", 1)[0], len(items))
        state["initialized"] = sorted(initialized)
        # Preserve bounded backlog, newest first, while protecting the initial one-per-source round.
        state["queue"].sort(key=lambda row: (bool(row.get("startup_selected_at")), row["published"]), reverse=True)
        for row in state["queue"][150:]:
            remember_deferred(row, "queue-cap")
        state["queue"] = state["queue"][:150]
        state["deferred"] = deferred[-150:]
        state["last_scan_at"] = now
        LOG.info("Scan complete: sources %d/5 OK | +%d detected | waiting=%d | retry=%d | bootstrap=%d/5",
                 healthy, added, len(state["queue"]), len(state["retry_queue"]), len(initialized))
        save_state(STATE_PATH, state)
        return healthy


def choose(state, counts, remaining=MAX_BATCH):
    if state.get("tts_resume_at", 0) > time.time():
        return None
    if state.get("in_flight"):
        return state["in_flight"]
    now = time.time()
    ready = [("queue", x) for x in state["queue"]]
    ready += [("retry_queue", x) for x in state["retry_queue"] if x.get("retry_after", 0) <= now]
    if not ready:
        return None
    virtual = counts.copy()
    selected = []
    pool = list(ready)
    while pool and len(selected) < remaining:
        preferred = [p for p in pool if virtual[p[1]["source"]] < PREFERRED_PER_SOURCE]
        p = max(preferred or pool, key=lambda p: (bool(p[1].get("startup_selected_at") and not p[1].get("attempts")), p[1]["published"]))
        selected.append(p)
        pool.remove(p)
        virtual[p[1]["source"]] += 1
    if not selected:
        return None
    route = selected[0][1]["source"]
    key, item = min((p for p in selected if p[1]["source"]==route), key=lambda p:p[1]["published"])
    state[key].remove(item)
    item["is_retry"] = key == "retry_queue"
    state["in_flight"] = item
    save_state(STATE_PATH, state)
    return item


def main(check_only=False):
    settings = dict(bot.config(), max_queue_size=150, max_files_per_folder=150,
                    max_story_age_minutes=35, startup_latest_per_source=1)
    bot.ROOT = ROOT
    actual = {bot.source_route(s) for s in settings["sources"]}
    if actual != ALLOWED or len(settings["sources"]) != 5:
        raise RuntimeError("Unexpected news configuration: refusing to run")
    if check_only:
        import check_sources
        with ThreadPoolExecutor(max_workers=5) as pool:
            checks = list(pool.map(lambda src: check_sources.probe(src, dict(settings, max_story_age_minutes=float("inf"))), settings["sources"]))
        for src, (ok, detail) in zip(settings["sources"], checks):
            LOG.info("%s: %s | %s", src["id"], "OK" if ok else "FAIL", detail)
        return 0 if all(ok for ok, _ in checks) else 1
    bot.save_state = save_state
    if bot.DRY_RUN:
        raise RuntimeError("Do not use a production state for preview")
    state = bot.load_state(STATE_PATH)
    yemot = ScheduledYemot()
    yemot.preflight()
    started = time.monotonic()
    healthy = scan_once(settings, state)
    counts = Counter()
    attempted = 0
    while attempted < MAX_BATCH and time.monotonic() - started < MAX_WORK_SECONDS:
        item = choose(state, counts, MAX_BATCH-attempted)
        if not item:
            break
        counts[item["source"]] += 1
        attempted += 1
        if not bot.publish_step(settings, state, STATE_PATH, yemot):
            break
        save_state(STATE_PATH, state)
    LOG.info("SCHEDULED BATCH COMPLETE | attempted=%d | waiting=%d | retry=%d", attempted, len(state["queue"]), len(state["retry_queue"]))
    return 0 if healthy > 0 else 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", stream=sys.stdout)
    sys.exit(main("--check-only" in sys.argv))
