"""The side of the job: progress, checkpoint and the answer "time to stop".

A resumable job calls tick() after each part it has written. When tick() returns True, the queue wants the slot
(a deploy is waiting, a person pressed stop, the time limit is over, or a job with higher priority waits).
The job saves nothing more, raises Paused or calls exit_paused(), and the runner records exit code 75
(EX_TEMPFAIL from sysexits.h). Next time the dispatcher starts it, saved_state() returns the last checkpoint.

    import pgyield

    state = pgyield.saved_state()            # {} on the first attempt
    start = state.get("next", 0)
    for i in range(start, total):
        with conn.transaction():
            write_part(conn, i)
            stop = pgyield.tick(i + 1, total, note=f"part {i}", state={"next": i + 1}, conn=conn)
        if stop:
            pgyield.exit_paused()

With conn=, the checkpoint is written in the same transaction as the work: either both are committed or neither.
That gives exactly-once parts on resume. Without conn=, tick() uses its own connection and is throttled to one write
every PGYIELD_TICK_S seconds (10 by default); then put in state only what is already committed.

Outside the queue (no PGYIELD_JOB in the environment) tick() does nothing and returns False, saved_state() returns {}:
the same script runs by hand without changes.
"""
from __future__ import annotations

import json
import os
import sys
import time
from typing import Any

import psycopg

from . import db

ENV_JOB = "PGYIELD_JOB"
ENV_ARGS = "PGYIELD_ARGS"
PAUSED_RC = 75          # EX_TEMPFAIL: stopped at a checkpoint, continue later from it


class Paused(Exception):
    """Raise it when tick() returned True. main() catches it and exits with PAUSED_RC (see exit_paused)."""


def current_job() -> int | None:
    """Id of the job this process runs for, or None outside the queue."""
    v = os.environ.get(ENV_JOB, "")
    return int(v) if v.isdigit() else None


def args() -> dict[str, Any]:
    """Job arguments (job_queue.args) passed by the runner."""
    raw = os.environ.get(ENV_ARGS, "")
    return json.loads(raw) if raw else {}


def exit_paused() -> None:
    sys.stdout.flush()
    sys.exit(PAUSED_RC)


_conn: psycopg.Connection | None = None
_last_write = 0.0
_stop = False


def _own_conn() -> psycopg.Connection:
    global _conn
    if _conn is None or _conn.closed:
        _conn = db.connect()
    return _conn


_TICK_SQL = """
UPDATE pgyield.job_queue
   SET done = coalesce(%(d)s::bigint, done),
       total = coalesce(%(t)s::bigint, total),
       note = coalesce(%(n)s::text, note),
       state = coalesce(%(s)s::jsonb, state),
       progress_at = CASE WHEN (%(d)s::bigint IS NOT NULL AND done IS DISTINCT FROM %(d)s::bigint)
                            OR (%(n)s::text IS NOT NULL AND note IS DISTINCT FROM %(n)s::text)
                          THEN now() ELSE progress_at END
 WHERE id = %(id)s
RETURNING stop_requested
"""


def tick(done: int | None = None, total: int | None = None, note: str | None = None,
         state: dict[str, Any] | None = None, force: bool = False,
         conn: psycopg.Connection | None = None) -> bool:
    """Write progress and checkpoint. Returns True if the queue asks the job to stop now.

    done=None keeps the counter (only the note and the question "stop?"). state is the checkpoint: everything
    needed to continue from here. conn — write it in the caller's transaction (no throttling, caller commits)."""
    global _last_write, _stop
    jid = current_job()
    if jid is None:
        return False
    now = time.monotonic()
    every = float(os.environ.get("PGYIELD_TICK_S", "10"))
    if conn is None and not force and now - _last_write < every and not (_stop and state is not None):
        return _stop
    params = {"id": jid, "d": done, "t": total, "n": note,
              "s": json.dumps(state, ensure_ascii=False, default=str) if state is not None else None}
    try:
        if conn is not None:
            row = conn.execute(_TICK_SQL, params).fetchone()
        else:
            row = _own_conn().execute(_TICK_SQL, params).fetchone()
            _last_write = now
    except psycopg.Error as e:
        if conn is not None:
            raise                       # the caller's transaction is broken anyway: let the caller decide
        print(f"pgyield: progress not written: {type(e).__name__}: {e}"[:300], file=sys.stderr, flush=True)
        return _stop
    value = row[0] if row is not None and not isinstance(row, dict) else (row or {}).get("stop_requested")
    _stop = bool(value)
    return _stop


def saved_state() -> dict[str, Any]:
    """Checkpoint of the previous attempt of this job; {} means start from the beginning."""
    jid = current_job()
    if jid is None:
        return {}
    row = _own_conn().execute("SELECT state FROM pgyield.job_queue WHERE id = %s", (jid,)).fetchone()
    return dict((row or {}).get("state") or {})
