"""Watch real scanner/publisher progress and recover an unresponsive worker."""
import json
import logging
import os
from pathlib import Path
from threading import Lock, Thread
import time

LOG = logging.getLogger("runtime-watchdog")


class Watchdog:
    def __init__(self):
        self.lock = Lock()
        self.tasks = {}
        self.failure = ""
        self.started_at = int(time.time())

    def progress(self, task, stage, timeout):
        """Call only from the operation being monitored, at a real progress point."""
        with self.lock:
            self.tasks[task] = (stage, time.monotonic(), timeout, int(time.time()))

    def fail(self, reason):
        with self.lock:
            self.failure = reason

    def snapshot(self):
        now = time.monotonic()
        with self.lock:
            tasks = {
                name: {
                    "stage": stage,
                    "last_progress_at": timestamp,
                    "age_seconds": round(max(0, now - changed), 1),
                    "timeout_seconds": limit,
                    "stalled": now - changed > limit,
                }
                for name, (stage, changed, limit, timestamp) in self.tasks.items()
            }
            failure = self.failure
        stalled = [name for name, info in tasks.items() if info["stalled"]]
        return {
            "pid": os.getpid(),
            "started_at": self.started_at,
            "checked_at": int(time.time()),
            "ok": bool(tasks) and not failure and not stalled,
            "failure": failure,
            "stalled": stalled,
            "tasks": tasks,
        }

    def run(self, target, name, *args):
        try:
            target(*args)
        except BaseException:
            LOG.exception("Unexpected exit of %s", name)
            self.fail(f"{name} crashed")
            os._exit(1)
        else:
            LOG.error("%s exited unexpectedly", name)
            if not self.snapshot()["failure"]:
                self.fail(f"{name} exited")
                os._exit(1)

    def start(self, status_file=None):
        Thread(target=self._monitor, args=(status_file,), daemon=True,
               name="runtime-watchdog").start()

    def _monitor(self, status_file):
        last_log = 0
        while True:
            snapshot = self.snapshot()
            if status_file is not None:
                try:
                    path = Path(status_file)
                    temporary = path.with_suffix(".tmp")
                    temporary.write_text(json.dumps(snapshot), encoding="utf-8")
                    temporary.replace(path)
                except OSError:
                    LOG.exception("Could not write worker heartbeat")
            if snapshot["stalled"] and not snapshot["failure"]:
                LOG.critical("WATCHDOG: stalled progress: %s; restarting process", snapshot["tasks"])
                os._exit(1)
            if time.monotonic() - last_log >= 60:
                LOG.info("WATCHDOG | %s | %s", "OK" if snapshot["ok"] else "ERROR", snapshot["tasks"])
                last_log = time.monotonic()
            time.sleep(5)
