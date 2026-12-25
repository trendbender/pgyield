"""Runner: runs one attempt of one job and records the result.

The dispatcher claims the job (conditional UPDATE … RETURNING) and starts `python -m pgyield run ID ATTEMPT`
in its own session, so a restart of the dispatcher does not kill running jobs. The runner:

1. starts the command of the job kind (argv, no shell) with PGYIELD_JOB, PGYIELD_ARGS and PGYIELD_DSN;
2. writes the heartbeat every PGYIELD_BEAT_S seconds (30). The heartbeat is a lease: it only succeeds while the row
   still has this attempt number. If the dispatcher has given the job away (no heartbeat for minutes, then
   restarted it), the old runner sees zero rows, stops its command and exits without touching the row;
3. sends its own SIGTERM and SIGINT on to the command;
4. records the result: 0 — done; 75 — stopped at a checkpoint (paused, or stopped when a person or the time limit
   asked); anything else — error with the tail of the log.
"""
from __future__ import annotations

import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any

import psycopg

from . import db
from .job import ENV_ARGS, ENV_JOB, PAUSED_RC

SELF_RETRY_S = 60       # the job exited 75 by itself (no one asked): wait this long before the next attempt


def beat_s() -> float:
    return float(os.environ.get("PGYIELD_BEAT_S", "30"))


def log_dir() -> str:
    return os.environ.get("PGYIELD_LOG_DIR") or os.path.join(tempfile.gettempdir(), f"pgyield-{os.getuid()}")


def open_log(path: str) -> int:
    """Log file of the job. The folder is ours and 0700, the file 0600, and we never follow a symlink:
    a predictable name like 12.log in a shared /tmp could otherwise be replaced by a link."""
    d = os.path.dirname(path)
    os.makedirs(d, mode=0o700, exist_ok=True)
    st = os.lstat(d)
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
        raise PermissionError(f"{d}: not a directory of this user")
    if stat.S_IMODE(st.st_mode) & 0o077:
        os.chmod(d, 0o700)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0), 0o600)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise PermissionError(f"{path}: not a regular file")
    return fd


def tail(path: str | None, lines: int = 15, limit: int = 1500) -> str:
    if not path:
        return ""
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            f.seek(max(0, f.tell() - 20000))
            text = f.read().decode(errors="replace").splitlines()
    except OSError:
        return ""
    return "\n".join(text[-lines:])[-limit:]


def event(conn: psycopg.Connection, jid: int, kind: str, text: str, notify: bool = False) -> None:
    conn.execute("INSERT INTO pgyield.job_event (job_id, kind, text, notify) VALUES (%s, %s, %s, %s)",
                 (jid, kind, text, notify))


class Lease:
    """Heartbeat bound to the attempt number. ok() is False once the job was given away."""

    def __init__(self, dsn: str | None, jid: int, attempt: int) -> None:
        self.dsn, self.jid, self.attempt = dsn, jid, attempt
        self.conn: psycopg.Connection | None = None

    def _c(self) -> psycopg.Connection:
        if self.conn is None or self.conn.closed:
            self.conn = db.connect(self.dsn)
        return self.conn

    def beat(self) -> bool | None:
        """True — ours; False — the job is no longer ours; None — the database did not answer (try again later)."""
        try:
            row = self._c().execute(
                "UPDATE pgyield.job_queue SET heartbeat = now() "
                "WHERE id = %s AND attempts = %s AND status IN ('running', 'pausing') RETURNING id",
                (self.jid, self.attempt)).fetchone()
        except psycopg.Error as e:
            print(f"pgyield: heartbeat not written: {e}"[:200], file=sys.stderr, flush=True)
            self.conn = None
            return None
        return row is not None


def run(jid: int, attempt: int | None = None, dsn: str | None = None) -> int:
    conn = db.connect(dsn)
    job = conn.execute("""SELECT j.*, k.command FROM pgyield.job_queue j JOIN pgyield.job_kind k ON k.kind = j.kind
                           WHERE j.id = %s""", (jid,)).fetchone()
    if not job:
        print(f"pgyield: job #{jid} not found", file=sys.stderr)
        return 2
    if job["status"] not in ("running", "pausing") or (attempt is not None and job["attempts"] != attempt):
        print(f"pgyield: job #{jid} is {job['status']} (attempt {job['attempts']}), not claimed for this runner",
              file=sys.stderr)
        return 2
    attempt = job["attempts"]
    log_path = os.path.join(log_dir(), f"{jid}.log")
    try:
        log_fd = open_log(log_path)
    except OSError as e:
        return finish(conn, job, rc=None, error=f"cannot open log: {e}")
    conn.execute("UPDATE pgyield.job_queue SET log_path = %s, heartbeat = now(), progress_at = now() WHERE id = %s",
                 (log_path, jid))
    env = {**os.environ, ENV_JOB: str(jid), ENV_ARGS: json.dumps(job["args"] or {}, ensure_ascii=False),
           db.ENV_DSN: db.dsn_of(dsn), "PYTHONUNBUFFERED": "1"}
    with os.fdopen(log_fd, "ab") as log:
        log.write(f"\n=== {time.strftime('%Y-%m-%d %H:%M:%S')} attempt {attempt}: {' '.join(job['command'])}\n".encode())
        log.flush()
        try:
            proc = subprocess.Popen(list(job["command"]), stdout=log, stderr=subprocess.STDOUT, env=env)
        except OSError as e:
            return finish(conn, job, rc=None, error=f"cannot start {job['command'][0]}: {e}")

    def forward(sig: int, _frame: Any) -> None:
        try:
            proc.send_signal(sig)
        except ProcessLookupError:
            pass
    signal.signal(signal.SIGTERM, forward)
    signal.signal(signal.SIGINT, forward)

    lease = Lease(dsn, jid, attempt)
    while True:
        try:
            rc = proc.wait(timeout=beat_s())
            break
        except subprocess.TimeoutExpired:
            if lease.beat() is False:
                print(f"pgyield: job #{jid} attempt {attempt} was given away — stopping the command", file=sys.stderr)
                proc.terminate()
                try:
                    proc.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    proc.kill()
                return 3
    return finish(conn, job, rc=rc, log_path=log_path)


def finish(conn: psycopg.Connection, job: dict, rc: int | None, log_path: str | None = None,
           error: str | None = None) -> int:
    jid, attempt = job["id"], job["attempts"]
    cur = conn.execute("SELECT stop_requested FROM pgyield.job_queue WHERE id = %s AND attempts = %s",
                       (jid, attempt)).fetchone()
    if cur is None:
        return 3                                   # given away meanwhile: the new attempt owns the row
    why = cur["stop_requested"]
    owned = "WHERE id = %(id)s AND attempts = %(a)s"
    p: dict[str, Any] = {"id": jid, "a": attempt, "rc": rc}
    if rc == 0:
        conn.execute(f"""UPDATE pgyield.job_queue SET status = 'done', rc = 0, finished_at = now(), heartbeat = now(),
                                stop_requested = NULL, hold_reason = NULL {owned}""", p)
        last = [x for x in tail(log_path, 20).splitlines() if x.strip() and not x.startswith("=== ")][-2:]
        event(conn, jid, "end", "\n".join(last)[-400:] or "done", notify=True)
    elif rc == PAUSED_RC:
        if why in ("user", "limit"):
            status, text, not_before = "stopped", {"user": "stopped by a person at a checkpoint",
                                                   "limit": "stopped at a checkpoint: time limit exceeded"}[why], None
        elif why in ("deploy", "yield"):
            status, not_before = "paused", None
            text = {"deploy": "paused at a checkpoint so that a deploy can go first",
                    "yield": "paused at a checkpoint: gave the slot to a job with higher priority"}[why]
        else:
            status, not_before = "paused", SELF_RETRY_S
            text = f"exited 75 by itself (temporary failure): next attempt in {SELF_RETRY_S} s"
        p.update(st=status, nb=not_before)
        conn.execute(f"""UPDATE pgyield.job_queue SET status = %(st)s, rc = %(rc)s, heartbeat = now(), hold_reason = NULL,
                                not_before = CASE WHEN %(nb)s::int IS NULL THEN NULL
                                                  ELSE now() + make_interval(secs => %(nb)s::int) END,
                                stop_requested = CASE WHEN %(st)s = 'paused' THEN NULL ELSE stop_requested END
                          {owned}""", p)
        event(conn, jid, "pause", text, notify=(status == "stopped"))
    else:
        msg = error or tail(log_path) or f"exit code {rc}"
        p["e"] = msg
        conn.execute(f"""UPDATE pgyield.job_queue SET status = 'error', rc = %(rc)s, error = %(e)s, finished_at = now(),
                                heartbeat = now(), stop_requested = NULL {owned}""", p)
        event(conn, jid, "error", (f"exit code {rc}\n" if rc is not None else "") + msg[-600:], notify=True)
    return 0
