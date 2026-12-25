"""Example of a resumable heavy job: fill a table in parts of 1 000 rows.

Each part and its checkpoint are committed in one transaction (tick(..., conn=conn)). If the queue asks the job to
stop (a deploy is waiting, a person pressed stop), the job exits with code 75 after the part it is on. The next
attempt reads the checkpoint and goes on from the next part: no part is written twice and none is lost.

    pgyield kind backfill --class heavy --resumable --stall-min 10 -- python examples/backfill.py
    pgyield add backfill --title "demo backfill" --args '{"rows": 200000}'
"""
import time

import psycopg

import pgyield

PART = 1000


def main() -> None:
    rows = int(pgyield.args().get("rows", 100_000))
    start = int(pgyield.saved_state().get("next", 0))
    with psycopg.connect() as conn:          # PGYIELD_DSN is passed by the runner; plain libpq variables work too
        conn.execute("CREATE TABLE IF NOT EXISTS demo_backfill (n bigint PRIMARY KEY, square bigint NOT NULL)")
        conn.commit()
        for first in range(start, rows, PART):
            last = min(first + PART, rows)
            with conn.transaction():
                conn.execute("INSERT INTO demo_backfill SELECT n, n * n FROM generate_series(%s::bigint, %s::bigint - 1) n",
                             (first, last))
                stop = pgyield.tick(last, rows, note=f"rows {first}–{last - 1}", state={"next": last}, conn=conn)
            time.sleep(0.2)                  # pretend each part is heavy
            if stop:
                print(f"stopping at a checkpoint: next part starts at {last}")
                pgyield.exit_paused()
    print(f"done: {rows} rows")


if __name__ == "__main__":
    main()
