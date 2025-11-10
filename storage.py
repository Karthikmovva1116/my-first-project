"""Storage layer using SQLite"""
import sqlite3
from dataclasses import dataclass, asdict
from datetime import datetime
from typing import Optional

@dataclass
class Job:
    id: str
    command: str
    state: str = "pending"
    attempts: int = 0
    max_retries: int = 3
    created_at: str = ""
    updated_at: str = ""
    locked_by: Optional[str] = None

    def to_dict(self):
        return asdict(self)

    @staticmethod
    def from_row(row):
        if row is None:
            return None
        return Job(
            id=row[0],
            command=row[1],
            state=row[2],
            attempts=row[3],
            max_retries=row[4],
            created_at=row[5],
            updated_at=row[6],
            locked_by=row[7],
        )

    @staticmethod
    def from_dict(d):
        now = datetime.utcnow().isoformat() + "Z"
        return Job(
            id=d["id"],
            command=d.get("command", ""),
            state=d.get("state", "pending"),
            attempts=int(d.get("attempts", 0)),
            max_retries=int(d.get("max_retries", 3)),
            created_at=d.get("created_at", now),
            updated_at=d.get("updated_at", now),
        )

class Storage:
    def __init__(self, path="queuectl.db"):
        self.path = path
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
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
        # default config
        cur.execute("INSERT OR IGNORE INTO config(key, value) VALUES(?,?)", ("backoff_base", "2"))
        cur.execute("INSERT OR IGNORE INTO config(key, value) VALUES(?,?)", ("max_retries", "3"))
        self.conn.commit()

    def insert_job(self, job: Job):
        now = datetime.utcnow().isoformat() + "Z"
        self.conn.execute(
            "INSERT INTO jobs(id,command,state,attempts,max_retries,created_at,updated_at,locked_by) VALUES(?,?,?,?,?,?,?,?)",
            (job.id, job.command, job.state, job.attempts, job.max_retries, job.created_at or now, job.updated_at or now, job.locked_by),
        )
        self.conn.commit()

    def list_jobs(self, state=None):
        cur = self.conn.cursor()
        if state:
            cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,locked_by FROM jobs WHERE state=? ORDER BY created_at", (state,))
        else:
            cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,locked_by FROM jobs ORDER BY created_at")
        rows = cur.fetchall()
        return [Job.from_row(r) for r in rows]

    def fetch_and_lock_next(self, worker_id: str):
        """Atomically pick a pending job and mark it processing by this worker. Returns Job or None."""
        cur = self.conn.cursor()
        now = datetime.utcnow().isoformat() + "Z"
        try:
            cur.execute("BEGIN IMMEDIATE")
            cur.execute("SELECT id FROM jobs WHERE state=? ORDER BY created_at LIMIT 1", ("pending",))
            row = cur.fetchone()
            if row is None:
                self.conn.commit()
                return None
            job_id = row[0]
            cur.execute(
                "UPDATE jobs SET state=?, updated_at=?, locked_by=? WHERE id=? AND state=?",
                ("processing", now, worker_id, job_id, "pending"),
            )
            if cur.rowcount == 0:
                self.conn.commit()
                return None
            cur.execute("SELECT id,command,state,attempts,max_retries,created_at,updated_at,locked_by FROM jobs WHERE id=?", (job_id,))
            r = cur.fetchone()
            self.conn.commit()
            return Job.from_row(r)
        except sqlite3.OperationalError:
            try:
                self.conn.rollback()
            except Exception:
                pass
            return None

    def update_job_after_attempt(self, job: Job, success: bool, now=None, error_msg: Optional[str] = None):
        now = now or (datetime.utcnow().isoformat() + "Z")
        if success:
            self.conn.execute(
                "UPDATE jobs SET state=?, attempts=?, updated_at=?, locked_by=NULL WHERE id=?",
                ("completed", job.attempts, now, job.id),
            )
        else:
            job.attempts += 1
            if job.attempts >= job.max_retries:
                self.conn.execute(
                    "UPDATE jobs SET state=?, attempts=?, updated_at=?, locked_by=NULL WHERE id=?",
                    ("dead", job.attempts, now, job.id),
                )
            else:
                self.conn.execute(
                    "UPDATE jobs SET state=?, attempts=?, updated_at=?, locked_by=NULL WHERE id=?",
                    ("failed", job.attempts, now, job.id),
                )
        self.conn.commit()

    def mark_pending(self, job_id: str):
        now = datetime.utcnow().isoformat() + "Z"
        self.conn.execute("UPDATE jobs SET state=?, updated_at=? WHERE id=?", ("pending", now, job_id))
        self.conn.commit()

    def retry_dead_job(self, job_id: str) -> bool:
        cur = self.conn.cursor()
        cur.execute("SELECT state FROM jobs WHERE id=?", (job_id,))
        row = cur.fetchone()
        if not row:
            return False
        if row[0] != "dead":
            return False
        now = datetime.utcnow().isoformat() + "Z"
        cur.execute("UPDATE jobs SET state=?, attempts=0, updated_at=? WHERE id=?", ("pending", now, job_id))
        self.conn.commit()
        return True

    def summary(self):
        cur = self.conn.cursor()
        cur.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")
        rows = cur.fetchall()
        out = {r[0]: r[1] for r in rows}
        cur.execute("SELECT key, value FROM config")
        crows = cur.fetchall()
        out["config"] = {k: v for k, v in crows}
        return out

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
        cur.execute("SELECT key, value FROM config")
        return {k: v for k, v in cur.fetchall()}
