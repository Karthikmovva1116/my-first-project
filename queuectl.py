#!/usr/bin/env python3
"""
queuectl.py - Minimal job queue CLI (single-file, no external deps)

Usage examples:
  python queuectl.py init-db
  python queuectl.py enqueue '{"id":"job1","command":"echo hi"}'
  python queuectl.py enqueue job.json
  python queuectl.py worker start --count 2
  python queuectl.py worker stop
  python queuectl.py list --state pending
  python queuectl.py status
  python queuectl.py dlq list
  python queuectl.py dlq retry job1
  python queuectl.py config set backoff_base 2
  python queuectl.py config get
"""
import argparse
import json
import os
import sqlite3
import signal
import shlex
import subprocess
import sys
import time
from datetime import datetime
from uuid import uuid4

DB_PATH = os.environ.get("QUEUECTL_DB", "queuectl.db")
PIDFILE = os.environ.get("QUEUECTL_PID", "queuectl.pid")


# -------------------------
# Storage / persistence
# -------------------------
class Storage:
    def __init__(self, path=DB_PATH):
        self.path = path
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.commit()

    def init_db(self):
        cur = self.conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                command TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL,
                max_retries INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                locked_by TEXT
            );

            CREATE TABLE IF NOT EXISTS config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )
        # defaults
        cur.execute("INSERT OR IGNORE INTO config(key, value) VALUES(?, ?)", ("backoff_base", "2"))
        cur.execute("INSERT OR IGNORE INTO config(key, value) VALUES(?, ?)", ("max_retries", "3"))
        self.conn.commit()

    def insert_job(self, job):
        now = datetime.utcnow().isoformat() + "Z"
        self.conn.execute(
            "INSERT INTO jobs(id,command,state,attempts,max_retries,created_at,updated_at,locked_by) VALUES(?,?,?,?,?,?,?,?)",
            (job["id"], job["command"], job.get("state", "pending"), job.get("attempts", 0), job.get("max_retries", 3), job.get("created_at", now), job.get("updated_at", now), None),
        )
        self.conn.commit()

    def list_jobs(self, state=None):
        cur = self.conn.cursor()
        if state:
            cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,locked_by FROM jobs WHERE state=? ORDER BY created_at", (state,))
        else:
            cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,locked_by FROM jobs ORDER BY created_at")
        rows = cur.fetchall()
        cols = ["id", "command", "state", "attempts", "max_retries", "created_at", "updated_at", "locked_by"]
        return [dict(zip(cols, r)) for r in rows]

    def fetch_and_lock_next(self, worker_id):
        """
        Atomically pick an oldest pending job and mark as processing by worker_id.
        Returns job dict or None.
        """
        cur = self.conn.cursor()
        now = datetime.utcnow().isoformat() + "Z"
        try:
            cur.execute("BEGIN IMMEDIATE")
            cur.execute("SELECT id FROM jobs WHERE state='pending' ORDER BY created_at LIMIT 1")
            row = cur.fetchone()
            if not row:
                self.conn.commit()
                return None
            job_id = row[0]
            cur.execute("UPDATE jobs SET state='processing', updated_at=?, locked_by=? WHERE id=? AND state='pending'", (now, worker_id, job_id))
            if cur.rowcount == 0:
                self.conn.commit()
                return None
            cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,locked_by FROM jobs WHERE id=?", (job_id,))
            r = cur.fetchone()
            self.conn.commit()
            cols = ["id", "command", "state", "attempts", "max_retries", "created_at", "updated_at", "locked_by"]
            return dict(zip(cols, r))
        except sqlite3.OperationalError:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return None

    def update_job_after_attempt(self, job_id, attempts, success, to_dead=False):
        now = datetime.utcnow().isoformat() + "Z"
        if success:
            self.conn.execute("UPDATE jobs SET state='completed', attempts=?, updated_at=?, locked_by=NULL WHERE id=?", (attempts, now, job_id))
        else:
            if to_dead:
                self.conn.execute("UPDATE jobs SET state='dead', attempts=?, updated_at=?, locked_by=NULL WHERE id=?", (attempts, now, job_id))
            else:
                self.conn.execute("UPDATE jobs SET state='failed', attempts=?, updated_at=?, locked_by=NULL WHERE id=?", (attempts, now, job_id))
        self.conn.commit()

    def mark_pending(self, job_id):
        now = datetime.utcnow().isoformat() + "Z"
        self.conn.execute("UPDATE jobs SET state='pending', updated_at=? WHERE id=?", (now, job_id))
        self.conn.commit()

    def retry_dead_job(self, job_id):
        cur = self.conn.cursor()
        cur.execute("SELECT state FROM jobs WHERE id=?", (job_id,))
        row = cur.fetchone()
        if not row or row[0] != "dead":
            return False
        now = datetime.utcnow().isoformat() + "Z"
        cur.execute("UPDATE jobs SET state='pending', attempts=0, updated_at=? WHERE id=?", (now, job_id))
        self.conn.commit()
        return True

    def get_config(self, key, default=None):
        cur = self.conn.cursor()
        cur.execute("SELECT value FROM config WHERE key=?", (key,))
        r = cur.fetchone()
        return r[0] if r else default

    def set_config(self, key, value):
        cur = self.conn.cursor()
        cur.execute("INSERT OR REPLACE INTO config(key,value) VALUES(?,?)", (key, str(value)))
        self.conn.commit()

    def get_all_config(self):
        cur = self.conn.cursor()
        cur.execute("SELECT key,value FROM config")
        return {k: v for k, v in cur.fetchall()}

    def summary(self):
        cur = self.conn.cursor()
        cur.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")
        rows = cur.fetchall()
        out = {r[0]: r[1] for r in rows}
        cur.execute("SELECT key, value FROM config")
        crows = cur.fetchall()
        out["config"] = {k: v for k, v in crows}
        return out


# -------------------------
# Worker logic
# -------------------------
class Worker:
    def __init__(self, db_path=DB_PATH):
        self.storage = Storage(db_path)
        self.worker_id = str(uuid4())[:8]
        self.backoff_base = int(self.storage.get_config("backoff_base", "2"))

    def run_once(self):
        job = self.storage.fetch_and_lock_next(self.worker_id)
        if not job:
            return False
        print(f"[{self.worker_id}] picked job {job['id']} (attempts={job['attempts']})")
        success = self._execute(job["command"])
        attempts = job["attempts"] + (1 if not success else 0)
        if success:
            self.storage.update_job_after_attempt(job["id"], attempts, True)
            print(f"[{self.worker_id}] job {job['id']} completed")
        else:
            # if max_retries reached, move to dead; else mark failed and schedule retry (simple sleep-based)
            if attempts >= job["max_retries"]:
                self.storage.update_job_after_attempt(job["id"], attempts, False, to_dead=True)
                print(f"[{self.worker_id}] job {job['id']} moved to DLQ (attempts={attempts})")
            else:
                # mark failed now (will be requeued after sleep)
                self.storage.update_job_after_attempt(job["id"], attempts, False, to_dead=False)
                delay = self.backoff_base ** attempts
                print(f"[{self.worker_id}] job {job['id']} failed; retrying after {delay}s (attempts={attempts})")
                # Sleep here to approximate delayed retries (simple approach)
                time.sleep(delay)
                self.storage.mark_pending(job["id"])
        return True

    def _execute(self, command):
        try:
            # use shlex.split to avoid shell=True; supports simple commands
            args = shlex.split(command)
            p = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            out = p.stdout.decode().strip()
            err = p.stderr.decode().strip()
            if out:
                print(out)
            if p.returncode == 0:
                return True
            else:
                if err:
                    print(err)
                return False
        except FileNotFoundError:
            print(f"Command not found: {command}")
            return False
        except Exception as e:
            print(f"Error executing command {command}: {e}")
            return False


# -------------------------
# CLI Implementation (argparse)
# -------------------------
def cmd_init_db(args):
    s = Storage()
    s.init_db()
    print("DB initialized ->", s.path)


def parse_json_input(maybe_path_or_json):
    """
    Accept either:
      - a path to a file (absolute or relative) containing JSON
      - a JSON string
    Returns Python dict or raises Exception.
    """
    # first try as file path
    if os.path.exists(maybe_path_or_json):
        with open(maybe_path_or_json, "r", encoding="utf-8") as f:
            return json.load(f)
    # otherwise try to parse as JSON string
    return json.loads(maybe_path_or_json)


def cmd_enqueue(args):
    try:
        data = parse_json_input(args.payload)
    except Exception as e:
        print("❌ Error parsing JSON or file:", e)
        sys.exit(2)
    if "id" not in data or "command" not in data:
        print("Job JSON must include 'id' and 'command'")
        sys.exit(2)
    job = {
        "id": str(data["id"]),
        "command": data["command"],
        "state": data.get("state", "pending"),
        "attempts": int(data.get("attempts", 0)),
        "max_retries": int(data.get("max_retries", 3)),
        "created_at": data.get("created_at", datetime.utcnow().isoformat() + "Z"),
        "updated_at": data.get("updated_at", datetime.utcnow().isoformat() + "Z"),
    }
    s = Storage()
    s.insert_job(job)
    print("Enqueued job", job["id"])


def cmd_worker_start(args):
    # write pidfile for manager
    pid = os.getpid()
    with open(PIDFILE, "w") as f:
        f.write(str(pid))
    print(f"Starting worker manager (pid={pid}) with {args.count} worker slot(s). Press Ctrl+C to stop.")
    workers = [Worker() for _ in range(args.count)]
    stop_requested = False

    def _signal(signum, frame):
        nonlocal stop_requested
        print("Signal received: stopping after current job(s)...")
        stop_requested = True

    signal.signal(signal.SIGINT, _signal)
    signal.signal(signal.SIGTERM, _signal)
    try:
        while not stop_requested:
            progress = False
            for w in workers:
                did = w.run_once()
                progress = progress or did
            # if nothing to do, sleep a bit
            if not progress:
                time.sleep(0.5)
    finally:
        print("Shutting down manager, removing pidfile...")
        try:
            if os.path.exists(PIDFILE):
                os.remove(PIDFILE)
        except Exception:
            pass
        print("Stopped.")


def cmd_worker_stop(args):
    if not os.path.exists(PIDFILE):
        print("No pidfile found; manager not running (or pidfile missing).")
        return
    with open(PIDFILE, "r") as f:
        pid = int(f.read().strip())
    print(f"Signaling manager pid {pid} to stop (SIGINT)")
    try:
        # os.kill works on Windows and Unix
        os.kill(pid, signal.SIGINT)
        print("Signal sent.")
    except Exception as e:
        print("Failed to signal process:", e)


def cmd_list(args):
    s = Storage()
    rows = s.list_jobs(args.state)
    if not rows:
        print("No jobs found.")
        return
    for r in rows:
        print(json.dumps(r, indent=2))


def cmd_status(args):
    s = Storage()
    print(json.dumps(s.summary(), indent=2))
    if os.path.exists(PIDFILE):
        print("Manager PID file exists:", PIDFILE)


def cmd_dlq_list(args):
    s = Storage()
    rows = s.list_jobs("dead")
    if not rows:
        print("DLQ is empty.")
        return
    for r in rows:
        print(json.dumps(r, indent=2))


def cmd_dlq_retry(args):
    s = Storage()
    ok = s.retry_dead_job(args.job_id)
    if ok:
        print("Job moved back to pending:", args.job_id)
    else:
        print("Job not found in DLQ or not dead:", args.job_id)


def cmd_config_set(args):
    s = Storage()
    s.set_config(args.key, args.value)
    print("Config set:", args.key, "=", args.value)


def cmd_config_get(args):
    s = Storage()
    print(json.dumps(s.get_all_config(), indent=2))


def build_parser():
    p = argparse.ArgumentParser(prog="queuectl", description="QueueCTL - minimal job queue CLI")
    sub = p.add_subparsers(dest="cmd")

    # init-db
    sp = sub.add_parser("init-db", help="Initialize database")
    sp.set_defaults(func=cmd_init_db)

    # enqueue
    sp = sub.add_parser("enqueue", help="Enqueue job (JSON string or filename)")
    sp.add_argument("payload", help='JSON string or path to JSON file (e.g. \'{"id":"job1","command":"echo hi"}\' or job.json)')
    sp.set_defaults(func=cmd_enqueue)

    # worker
    spw = sub.add_parser("worker", help="Worker commands")
    sw = spw.add_subparsers(dest="subcmd")
    sws = sw.add_parser("start", help="Start workers")
    sws.add_argument("--count", type=int, default=1, help="Number of worker slots")
    sws.set_defaults(func=cmd_worker_start)
    sws2 = sw.add_parser("stop", help="Stop worker manager (use pidfile)")
    sws2.set_defaults(func=cmd_worker_stop)

    # list
    sl = sub.add_parser("list", help="List jobs by state")
    sl.add_argument("--state", choices=["pending", "processing", "failed", "completed", "dead"], help="Filter by state")
    sl.set_defaults(func=cmd_list)

    # status
    sst = sub.add_parser("status", help="Show summary/status")
    sst.set_defaults(func=cmd_status)

    # dlq
    sdlq = sub.add_parser("dlq", help="Dead letter queue")
    sdlq_sub = sdlq.add_subparsers(dest="subcmd")
    sdlq_list = sdlq_sub.add_parser("list", help="List DLQ jobs")
    sdlq_list.set_defaults(func=cmd_dlq_list)
    sdlq_retry = sdlq_sub.add_parser("retry", help="Retry DLQ job")
    sdlq_retry.add_argument("job_id")
    sdlq_retry.set_defaults(func=cmd_dlq_retry)

    # config
    sc = sub.add_parser("config", help="Config get/set")
    sc_sub = sc.add_subparsers(dest="subcmd")
    sc_set = sc_sub.add_parser("set", help="Set config key")
    sc_set.add_argument("key")
    sc_set.add_argument("value")
    sc_set.set_defaults(func=cmd_config_set)
    sc_get = sc_sub.add_parser("get", help="Get all config")
    sc_get.set_defaults(func=cmd_config_get)

    return p


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if not hasattr(args, "func"):
        parser.print_help()
        return 2
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
