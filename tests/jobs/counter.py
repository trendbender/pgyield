"""Resumable test job: writes rows 0..n-1 into test_items, one per transaction, checkpoint in the same transaction.

args: n (rows), sleep (seconds per row), tempfail (exit 75 by itself once, at the first row).
A row written twice breaks the primary key and the job fails: that is the exactly-once check.
"""
import os
import sys
import time

import psycopg

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
import pgyield  # noqa: E402

a = pgyield.args()
n, pause = int(a.get("n", 10)), float(a.get("sleep", 0.05))
jid = pgyield.current_job()
start = int(pgyield.saved_state().get("next", 0))
if a.get("tempfail") and not pgyield.saved_state().get("failed_once"):
    pgyield.tick(0, n, note="temporary failure", state={"next": 0, "failed_once": True}, force=True)
    pgyield.exit_paused()
with psycopg.connect(os.environ["PGYIELD_DSN"]) as conn:
    for i in range(start, n):
        with conn.transaction():
            conn.execute("INSERT INTO test_items (job_id, i) VALUES (%s, %s)", (jid, i))
            stop = pgyield.tick(i + 1, n, note=f"row {i}", state={"next": i + 1, "failed_once": True}, conn=conn)
        time.sleep(pause)
        if stop:
            print(f"checkpoint at {i + 1}")
            pgyield.exit_paused()
print(f"done {n}")
