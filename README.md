# pgyield

A job queue on PostgreSQL where **deploys go first** and **heavy jobs yield at checkpoints**.

[Русская версия](README.ru.md)

A long job that writes to your database (a rebuild of a derived table, a backfill, a re-index) and a deploy that
restarts the service or migrates the schema get in each other's way. The deploy kills the job half way, or the
job holds a lock and the migration waits for hours. pgyield puts both into one queue in the same PostgreSQL and
lets one small dispatcher decide what runs when:

1. A deploy waits → running resumable jobs are asked to stop at their next checkpoint.
2. They save their place and exit with code **75** (`EX_TEMPFAIL` from `sysexits.h`).
3. The deploy runs on a quiet database.
4. The paused jobs start again by themselves and continue from the checkpoint.

No broker, no extra service: three tables, two SQL functions, one Python process. The only dependency is
[psycopg 3](https://www.psycopg.org/).

## When it fits, and when you need a broker

pgyield fits when:

- you run tens to a few thousand jobs a day, and many of them are long (minutes to hours);
- the jobs write to the same PostgreSQL they are scheduled in, so ordering matters more than throughput;
- you want simple, visible rules: one heavy job at a time, deploys first, a few light jobs in parallel;
- you want to see in one `SELECT` what runs, what waits and why.

It grew out of a production site with about 80 jobs a day on one database: deploys, multi-hour rebuilds,
backfills, nightly checks. For that load a broker would be one more thing to run and watch.

Take a broker (RabbitMQ, Kafka, Redis-based queues) or a high-throughput PostgreSQL queue
(`SELECT … FOR UPDATE SKIP LOCKED` with many workers) when:

- you need hundreds of jobs per second or sub-second latency;
- many workers on many hosts take jobs at the same time (pgyield has one dispatcher and claims with a conditional
  `UPDATE`, not `SKIP LOCKED`);
- jobs are short messages, not long writes, or consumers are written in different languages;
- you need fan-out, routing or retention of a message stream.

## How it works

```
 pgyield add …  ──►  job_queue (PostgreSQL)  ◄── tick every 10 s ──  dispatcher (pgyield serve, one process)
                         ▲      ▲                                        │ claim: UPDATE … WHERE status IN
                         │      │ heartbeat every 30 s                   │        ('queued','paused') RETURNING
                 tick()  │      │ result: exit code 0 / 75 / other       ▼
             your job ───┘      └──────────────────────────────  runner (pgyield run ID) ──► your command
```

**Classes.** Each job kind has a class:

| Class | Runs | Example |
|---|---|---|
| `deploy` | first; only when no heavy or light job runs | deploy, schema migration, maintenance script |
| `heavy` | one at a time | rebuild of a derived table, backfill |
| `light` | up to `--light-max` (3) in parallel | checks, reports, small imports |

**Statuses.** `queued` → `running` → `done` or `error`. A stop request turns `running` into `pausing`; the job exits
75 and becomes `paused` (it will continue by itself) or `stopped` (a person or the time limit asked; continue with
`pgyield resume`).

**Rules of the dispatcher.**

1. *Claim.* A job is started only if the conditional `UPDATE … WHERE status IN ('queued','paused') RETURNING`
   returned its row. A job stopped a moment ago, or claimed by someone else, is not started.
2. *Deploy first.* While a deploy waits, nothing new starts. Resumable jobs are asked to stop at a checkpoint;
   jobs that cannot stop are waited for. The waiting deploy shows why it waits (`hold_reason`).
3. *Priority with aging.* Waiting jobs get +1 priority for every 30 minutes of waiting, so a low-priority job is not
   starved. A waiting heavy job with a higher priority makes a running resumable one yield. In its first 30 minutes a
   job keeps the priority it got its slot with, so two jobs do not push each other out in a loop.
4. *Fair turns.* A kind with `yield_min` gives the slot to another waiting heavy job after that many minutes.
5. *No duplicates.* `enqueue` with the same kind and args as an active job returns that job's id (the SQL function
   returns minus the id) instead of a second copy.
6. *Heartbeat and lease.* The runner writes a heartbeat every 30 s. No heartbeat for 3 minutes: a resumable job goes
   back to `paused` and continues from its checkpoint, any other job becomes `error`. The heartbeat is bound to the
   attempt number: a runner that lost its job stops its command instead of running next to the new attempt.
7. *Watchdog.* Progress unchanged for `stall_min` → "stalled" alert. Attempt longer than `limit_min` → alert, and a
   resumable job is stopped at its checkpoint. Alerts repeat at most once an hour.
8. *Hold.* `pgyield hold "reason"` is a maintenance window: no new heavy jobs or deploys, light jobs go on.
9. *Dependencies.* `--after ID` starts a job only after job ID is done.

**Exit codes of a job.**

| Code | Meaning |
|---|---|
| 0 | done |
| 75 | stopped at a checkpoint; continue from `state` later |
| anything else | error; the tail of the log goes to `job_queue.error` and to the notify command |

A job that exits 75 when nobody asked (a temporary failure, for example a remote API is down) is retried after 60 s.

## Quick start

```bash
pip install git+https://github.com/trendbender/pgyield    # or: pip install -e . in a clone
export PGYIELD_DSN="postgresql://app@localhost/app"

pgyield init                   # schema "pgyield": tables and functions, safe to run again

# what can run: the command is fixed per kind, job arguments come as JSON in PGYIELD_ARGS
pgyield kind backfill --class heavy --resumable --stall-min 10 -- python examples/backfill.py
pgyield kind deploy   --class deploy --limit-min 30           -- sh examples/deploy.sh

pgyield serve --notify-cmd "sh examples/notify-stdout.sh" &   # the dispatcher (systemd in production)

pgyield add backfill --title "demo backfill" --args '{"rows": 40000}'
pgyield add deploy   --title "release 1.2.3" --args '{"version": "1.2.3"}'
pgyield list
```

What you will see:

```
#1  running  heavy  p0  20% 8000/40000    backfill  demo backfill  — rows 7000–7999
#2  running  deploy p0                    deploy    release 1.2.3
#1  paused   heavy  p0  32% 13000/40000   backfill  demo backfill  — deploy #2 goes first
#1  done     heavy  p0  100% 40000/40000  backfill  demo backfill
```

The backfill stopped after row 13 000, the deploy ran, the backfill continued from row 13 000. Every row was written
once.

## Writing a resumable job

```python
import psycopg
import pgyield

rows = pgyield.args()["rows"]
start = pgyield.saved_state().get("next", 0)          # {} on the first attempt

with psycopg.connect() as conn:
    for first in range(start, rows, 1000):
        last = min(first + 1000, rows)
        with conn.transaction():
            write_part(conn, first, last)
            # the checkpoint goes into the same transaction as the work: both or neither
            stop = pgyield.tick(last, rows, note=f"rows {first}–{last - 1}", state={"next": last}, conn=conn)
        if stop:
            pgyield.exit_paused()                     # exit code 75
```

Rules that make it safe:

1. Put into `state` only what is already written. With `conn=` the checkpoint is committed together with the part,
   so a crash between the two is impossible.
2. Keep each part short (seconds to a few minutes). The part size is how long a deploy waits.
3. Without `conn=`, `tick()` uses its own connection and writes at most every 10 s (`PGYIELD_TICK_S`).
4. Outside the queue `tick()` does nothing and returns `False`: the same script runs by hand.

From your own code you can enqueue in your transaction:

```python
job_id = pgyield.enqueue(conn, "backfill", "rebuild after import", {"rows": 200000}, priority=5, by="admin")
```

## Command line

```
pgyield init
pgyield kind NAME --class deploy|heavy|light [--resumable] [--limit-min N] [--stall-min N] [--yield-min N] -- CMD…
pgyield kinds
pgyield add KIND --title "…" [--args JSON] [--priority N] [--after ID] [--by NAME]
pgyield list [--all]
pgyield show ID                  job, events, tail of the log
pgyield stop|resume|retry|up ID  the same rules as the SQL function pgyield.action()
pgyield hold "reason" | unhold
pgyield wait ID [--timeout S]    exit 0 when done, 1 on error or stop, 124 on timeout
pgyield serve [--tick S] [--light-max N] [--notify-cmd "CMD"]
```

`stop`, `resume`, `retry` and `up` are one SQL function, `pgyield.action(id, action, by)`. An admin page or a chat
bot that calls it follows the same rules as the command line.

## Running it in production

`examples/pgyield.service` is a systemd unit for the dispatcher. Runners start in their own session: restarting the
dispatcher does not stop running jobs, the new dispatcher picks them up by heartbeat. A second dispatcher on the same
database exits at once (session advisory lock).

Alerts: `--notify-cmd` gets every alert on stdin (start of a deploy, end, error, stalled, limit), with
`PGYIELD_EVENT_KIND`, `PGYIELD_EVENT_JOB` and `PGYIELD_EVENT_TITLE` in the environment. Send it to your chat or pager.

Cron: let cron run `pgyield add …` instead of the job itself. The queue then keeps the rules, and a second copy of
a job that is still running is not queued.

## Security

- The command of a job comes only from `job_kind`. Job arguments are data (JSON in `PGYIELD_ARGS`) and never reach a
  shell. Whoever can write `pgyield.job_kind` can run commands as the dispatcher user: grant it like you grant
  deploy rights.
- All SQL is parameterised.
- Logs are written to a 0700 directory of the dispatcher user, files 0600, symlinks are not followed.

## What is not included

- One dispatcher per database, on one host: runners start on the dispatcher's host. A restart is fine, high
  availability is not a goal.
- The dispatcher polls every 10 s; there is no `LISTEN/NOTIFY`. With minutes-long jobs this does not matter.
- No scheduler (use cron or systemd timers to enqueue) and no web UI (the tables are the API).

## Tests

```bash
pip install -e ".[test]"
pytest                          # starts a temporary PostgreSQL with initdb/pg_ctl from PATH
PGYIELD_TEST_DSN="postgresql://…/scratch" pytest   # or use a disposable database
```

## License

MIT, see [LICENSE](LICENSE).
