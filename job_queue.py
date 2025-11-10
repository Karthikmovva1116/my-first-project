import sqlite3
import subprocess
import shlex
import time
from datetime import datetime


class JobQueue:
    def __init__(self, db_name="queuectl.db"):
        self.db_name = db_name
        self.conn = sqlite3.connect(self.db_name, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.commit()

    def init_db(self):
        """Initialize the database schema."""
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                command TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
        """)
        self.conn.commit()

    def enqueue(self, job_id, command, max_retries=3):
        """Add a job to the queue."""
        now = datetime.utcnow().isoformat()
        self.conn.execute(
            "INSERT OR REPLACE INTO jobs (id, command, state, attempts, max_retries, created_at, updated_at) VALUES (?, ?, 'pending', 0, ?, ?, ?)",
            (job_id, command, max_retries, now, now),
        )
        self.conn.commit()

    def fetch_job(self):
        """Fetch the next pending job."""
        cur = self.conn.cursor()
        cur.execute("SELECT id, command, attempts, max_retries FROM jobs WHERE state='pending' ORDER BY created_at LIMIT 1")
        row = cur.fetchone()
        if not row:
            return None
        job_id, command, attempts, max_retries = row
        self.conn.execute("UPDATE jobs SET state='processing', updated_at=? WHERE id=?", (datetime.utcnow().isoformat(), job_id))
        self.conn.commit()
        return {"id": job_id, "command": command, "attempts": attempts, "max_retries": max_retries}

    def run_command(self, command):
        """Execute the job command."""
        try:
            result = subprocess.run(shlex.split(command), capture_output=True)
            return result.returncode == 0
        except Exception:
            return False

    def process_jobs(self, worker_count=1):
        """Process pending jobs."""
        for _ in range(worker_count):
            job = self.fetch_job()
            if not job:
                continue
            success = self.run_command(job["command"])
            self.update_job(job, success)

    def update_job(self, job, success):
        """Update job state after execution."""
        now = datetime.utcnow().isoformat()
        if success:
            self.conn.execute(
                "UPDATE jobs SET state='completed', updated_at=? WHERE id=?",
                (now, job["id"]),
            )
        else:
            job["attempts"] += 1
            if job["attempts"] >= job["max_retries"]:
                self.conn.execute(
                    "UPDATE jobs SET state='dead', attempts=?, updated_at=? WHERE id=?",
                    (job["attempts"], now, job["id"]),
                )
            else:
                delay = 2 ** job["attempts"]
                time.sleep(delay)
                self.conn.execute(
                    "UPDATE jobs SET state='pending', attempts=?, updated_at=? WHERE id=?",
                    (job["attempts"], now, job["id"]),
                )
        self.conn.commit()

    def list_jobs(self, state=None):
        """List jobs by state."""
        cur = self.conn.cursor()
        if state:
            cur.execute("SELECT * FROM jobs WHERE state=?", (state,))
        else:
            cur.execute("SELECT * FROM jobs")
        columns = [c[0] for c in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]

    def get_summary(self):
        """Get counts of jobs by state."""
        cur = self.conn.cursor()
        cur.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state")
        data = {state: count for state, count in cur.fetchall()}
        return data

    def retry_job(self, job_id):
        """Move DLQ job back to pending."""
        cur = self.conn.cursor()
        cur.execute("SELECT state FROM jobs WHERE id=?", (job_id,))
        row = cur.fetchone()
        if not row or row[0] != "dead":
            return False
        self.conn.execute("UPDATE jobs SET state='pending', attempts=0, updated_at=? WHERE id=?", (datetime.utcnow().isoformat(), job_id))
        self.conn.commit()
        return True
