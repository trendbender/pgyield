"""pgyield — a job queue on PostgreSQL where deploys go first and heavy jobs yield at checkpoints."""
from __future__ import annotations

import json
from typing import Any

from .job import PAUSED_RC, Paused, args, current_job, exit_paused, saved_state, tick

__version__ = "0.1.0"
__all__ = ["PAUSED_RC", "Paused", "args", "current_job", "exit_paused", "saved_state", "tick", "enqueue",
           "__version__"]


def enqueue(conn: Any, kind: str, title: str, args: dict[str, Any] | None = None, priority: int = 0,
            by: str | None = None, after: int | None = None) -> int:
    """Put a job in the queue from your own code, in your transaction. Returns the job id.

    An identical active job (same kind and args) is not queued twice: its id is returned instead."""
    row = conn.execute("SELECT pgyield.enqueue(%s, %s, %s::jsonb, %s, %s, %s)",
                       (kind, title, json.dumps(args or {}, ensure_ascii=False), priority, by, after)).fetchone()
    value = row[0] if not isinstance(row, dict) else next(iter(row.values()))
    return abs(int(value))
