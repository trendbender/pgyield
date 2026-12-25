"""pgyield command line.

    pgyield init                                         create or upgrade the schema
    pgyield kind NAME --class heavy [--resumable] [--limit-min N] [--stall-min N] [--yield-min N] -- CMD ARG…
    pgyield kinds                                        list job kinds
    pgyield add KIND --title "…" [--args JSON] [--priority N] [--after ID] [--by NAME]
    pgyield list [--all]                                 active jobs (with --all: the last 50 of any status)
    pgyield show ID                                      job, events, tail of the log
    pgyield stop|resume|retry|up ID [--by NAME]
    pgyield hold "reason" | unhold                       maintenance window: no new heavy jobs or deploys
    pgyield wait ID [--timeout S]                        exit 0 when done, 1 on error or stop, 124 on timeout
    pgyield serve [--tick S] [--light-max N] [--notify-cmd "CMD"]
    pgyield run ID [ATTEMPT]                             (started by the dispatcher)

Connection: --dsn, or PGYIELD_DSN, or the usual libpq variables (PGHOST, PGDATABASE, …).
"""
from __future__ import annotations

import argparse
import json
import sys
import time

import psycopg

from . import db, dispatcher, runner


def _conn(a: argparse.Namespace) -> psycopg.Connection:
    return db.connect(a.dsn)


def cmd_init(a: argparse.Namespace) -> int:
    db.init(_conn(a))
    print("pgyield: schema is ready")
    return 0


def cmd_kind(a: argparse.Namespace) -> int:
    command = a.command
    if not command:
        print("pgyield kind: give the command after --", file=sys.stderr)
        return 2
    _conn(a).execute("""
        INSERT INTO pgyield.job_kind (kind, class, command, resumable, limit_min, stall_min, yield_min, about)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (kind) DO UPDATE SET class = EXCLUDED.class, command = EXCLUDED.command,
            resumable = EXCLUDED.resumable, limit_min = EXCLUDED.limit_min, stall_min = EXCLUDED.stall_min,
            yield_min = EXCLUDED.yield_min, about = EXCLUDED.about""",
        (a.name, a.cls, command, a.resumable, a.limit_min, a.stall_min, a.yield_min, a.about or ""))
    print(f"kind {a.name}: {a.cls}{', resumable' if a.resumable else ''} → {' '.join(command)}")
    return 0


def cmd_kinds(a: argparse.Namespace) -> int:
    for k in _conn(a).execute("SELECT * FROM pgyield.job_kind ORDER BY kind").fetchall():
        lim = ", ".join(f"{n} {k[n]}" for n in ("limit_min", "stall_min", "yield_min") if k[n])
        print(f"{k['kind']:<24} {k['class']:<6} {'resumable' if k['resumable'] else '         '} "
              f"{' '.join(k['command'])}" + (f"  ({lim})" if lim else ""))
    return 0


def cmd_add(a: argparse.Namespace) -> int:
    try:
        args = json.loads(a.args) if a.args else {}
    except json.JSONDecodeError as e:
        print(f"pgyield add: --args is not JSON: {e}", file=sys.stderr)
        return 2
    jid = _conn(a).execute("SELECT pgyield.enqueue(%s, %s, %s::jsonb, %s, %s, %s) AS id",
                           (a.kind, a.title, json.dumps(args), a.priority, a.by, a.after)).fetchone()["id"]
    if jid < 0:
        print(f"#{-jid}: an identical job is already active — not queued twice", file=sys.stderr)
        print(-jid)
        return 0
    print(jid)
    return 0


def progress(j: dict) -> str:
    if j.get("total"):
        return f"{int(100 * (j['done'] or 0) / j['total'])}% {j['done'] or 0}/{j['total']}"
    return str(j["done"]) if j.get("done") is not None else ""


def line(j: dict) -> str:
    why = j.get("hold_reason") or j.get("note") or ""
    return (f"#{j['id']:<6} {j['status']:<8} {j['class']:<6} p{j['priority']:<3} {progress(j):<16} "
            f"{j['kind']:<20} {j['title'][:60]}" + (f"  — {why[:100]}" if why else ""))


def cmd_list(a: argparse.Namespace) -> int:
    conn = _conn(a)
    if a.all:
        rows = conn.execute("SELECT * FROM pgyield.job_queue ORDER BY id DESC LIMIT 50").fetchall()
    else:
        rows = conn.execute("""SELECT * FROM pgyield.job_queue WHERE status IN ('queued','running','pausing','paused')
                                ORDER BY CASE status WHEN 'running' THEN 0 WHEN 'pausing' THEN 0 ELSE 1 END, id""").fetchall()
    hold = conn.execute("SELECT value FROM pgyield.setting WHERE key = 'hold'").fetchone()
    if hold:
        print(f"ON HOLD: {hold['value'].get('reason')}")
    for j in rows:
        print(line(j))
    if not rows:
        print("queue is empty")
    return 0


def cmd_show(a: argparse.Namespace) -> int:
    conn = _conn(a)
    j = conn.execute("SELECT * FROM pgyield.job_queue WHERE id = %s", (a.id,)).fetchone()
    if not j:
        print(f"job #{a.id} not found", file=sys.stderr)
        return 1
    print(line(j))
    for k in ("args", "state", "attempts", "created_at", "started_at", "finished_at", "heartbeat", "rc", "error", "log_path"):
        if j.get(k) not in (None, {}, ""):
            print(f"  {k}: {json.dumps(j[k], ensure_ascii=False, default=str) if isinstance(j[k], dict) else j[k]}")
    print("events:")
    for e in conn.execute("SELECT * FROM pgyield.job_event WHERE job_id = %s ORDER BY id", (a.id,)).fetchall():
        print(f"  {e['at']:%Y-%m-%d %H:%M:%S} {e['kind']:<7} {e['text']}")
    t = runner.tail(j.get("log_path"), 20)
    if t:
        print("log:\n" + t)
    return 0


def cmd_action(a: argparse.Namespace) -> int:
    try:
        msg = _conn(a).execute("SELECT pgyield.action(%s, %s, %s) AS m", (a.id, a.action, a.by)).fetchone()["m"]
    except psycopg.errors.RaiseException as e:
        print(str(e).split("\n")[0], file=sys.stderr)
        return 1
    print(f"#{a.id}: {msg}")
    return 0


def cmd_hold(a: argparse.Namespace) -> int:
    _conn(a).execute("""INSERT INTO pgyield.setting (key, value) VALUES ('hold', %s::jsonb)
                        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()""",
                     (json.dumps({"reason": a.reason, "by": a.by}),))
    print(f"on hold: {a.reason}")
    return 0


def cmd_unhold(a: argparse.Namespace) -> int:
    _conn(a).execute("DELETE FROM pgyield.setting WHERE key = 'hold'")
    print("hold released")
    return 0


def cmd_wait(a: argparse.Namespace) -> int:
    conn = _conn(a)
    end = time.monotonic() + a.timeout if a.timeout else None
    while True:
        j = conn.execute("SELECT status FROM pgyield.job_queue WHERE id = %s", (a.id,)).fetchone()
        if not j:
            print(f"job #{a.id} not found", file=sys.stderr)
            return 1
        if j["status"] == "done":
            return 0
        if j["status"] in ("error", "stopped"):
            print(f"#{a.id}: {j['status']}", file=sys.stderr)
            return 1
        if end and time.monotonic() > end:
            return 124
        time.sleep(a.poll)


def cmd_serve(a: argparse.Namespace) -> int:
    s = dispatcher.Settings(tick_s=a.tick, light_max=a.light_max, notify_cmd=a.notify_cmd)
    return dispatcher.serve(a.dsn, s)


def cmd_run(a: argparse.Namespace) -> int:
    return runner.run(a.id, a.attempt, a.dsn)


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="pgyield", description="Job queue on PostgreSQL where deploys go first and "
                                                             "heavy jobs yield at checkpoints.")
    p.add_argument("--dsn", default=None, help="connection string (default: PGYIELD_DSN or libpq PG* variables)")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init").set_defaults(f=cmd_init)
    k = sub.add_parser("kind")
    k.add_argument("name")
    k.add_argument("--class", dest="cls", required=True, choices=("deploy", "heavy", "light"))
    k.add_argument("--resumable", action="store_true")
    k.add_argument("--limit-min", type=int)
    k.add_argument("--stall-min", type=int)
    k.add_argument("--yield-min", type=int)
    k.add_argument("--about")
    k.set_defaults(f=cmd_kind)
    sub.add_parser("kinds").set_defaults(f=cmd_kinds)
    ad = sub.add_parser("add")
    ad.add_argument("kind")
    ad.add_argument("--title", required=True)
    ad.add_argument("--args")
    ad.add_argument("--priority", type=int, default=0)
    ad.add_argument("--after", type=int)
    ad.add_argument("--by")
    ad.set_defaults(f=cmd_add)
    ls = sub.add_parser("list")
    ls.add_argument("--all", action="store_true")
    ls.set_defaults(f=cmd_list)
    sh = sub.add_parser("show")
    sh.add_argument("id", type=int)
    sh.set_defaults(f=cmd_show)
    for name in ("stop", "resume", "retry", "up"):
        x = sub.add_parser(name)
        x.add_argument("id", type=int)
        x.add_argument("--by")
        x.set_defaults(f=cmd_action, action=name)
    h = sub.add_parser("hold")
    h.add_argument("reason")
    h.add_argument("--by")
    h.set_defaults(f=cmd_hold)
    sub.add_parser("unhold").set_defaults(f=cmd_unhold)
    w = sub.add_parser("wait")
    w.add_argument("id", type=int)
    w.add_argument("--timeout", type=float)
    w.add_argument("--poll", type=float, default=2.0)
    w.set_defaults(f=cmd_wait)
    sv = sub.add_parser("serve")
    sv.add_argument("--tick", type=float, default=10.0)
    sv.add_argument("--light-max", type=int, default=3)
    sv.add_argument("--notify-cmd", help='command that gets each alert on stdin, e.g. "./notify-chat.sh"')
    sv.set_defaults(f=cmd_serve)
    r = sub.add_parser("run")
    r.add_argument("id", type=int)
    r.add_argument("attempt", type=int, nargs="?")
    r.set_defaults(f=cmd_run)
    return p


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    command: list[str] = []
    if "--" in argv:                          # `pgyield kind NAME … -- CMD ARG…`: everything after -- is the command
        i = argv.index("--")
        argv, command = argv[:i], argv[i + 1:]
    a = parser().parse_args(argv)
    a.command = command
    try:
        return a.f(a)
    except psycopg.OperationalError as e:
        print(f"pgyield: cannot reach the database: {e}".strip(), file=sys.stderr)
        return 1
