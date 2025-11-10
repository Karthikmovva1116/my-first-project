"""Worker logic: pick, execute, retry with exponential backoff"""
import shlex
import subprocess
import time
from datetime import datetime
from uuid import uuid4

from storage import Storage, Job

class Worker:
    def __init__(self, db_path="queuectl.db"):
        self.db = Storage(db_path)
        self.worker_id = str(uuid4())[:8]
        self._stop_flag = False
        self.backoff_base = int(self.db.get_config("backoff_base", "2"))

    def pump_once(self):
        job = self.db.fetch_and_lock_next(self.worker_id)
        if job is None:
            return
        start = datetime.utcnow().isoformat() + "Z"
        print(f"Worker {self.worker_id} picked job {job.id} (attempt {job.attempts})")
        success = self._execute_command(job.command)
        if success:
            job.attempts = job.attempts
            self.db.update_job_after_attempt(job, True)
            print(f"Job {job.id} completed")
        else:
            job.attempts += 1
            if job.attempts >= job.max_retries:
                self.db.update_job_after_attempt(job, False)
                print(f"Job {job.id} moved to DLQ (attempts={job.attempts})")
            else:
                delay = self.backoff_base ** job.attempts
                self.db.update_job_after_attempt(job, False)
                print(f"Job {job.id} failed; will retry after {delay}s (attempts={job.attempts})")
                time.sleep(delay)
                self.db.mark_pending(job.id)

    def stop(self):
        self._stop_flag = True

    def _execute_command(self, command: str) -> bool:
        args = None
        try:
            args = shlex.split(command)
            result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            out = result.stdout.decode().strip()
            if out:
                print(out)
            if result.returncode == 0:
                return True
            else:
                print(f"Command failed exit={result.returncode}; stderr={result.stderr.decode().strip()}")
                return False
        except FileNotFoundError:
            print(f"Command not found: {command}")
            return False
        except Exception as e:
            print(f"Error executing command: {e}")
            return False
