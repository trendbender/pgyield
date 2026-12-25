"""Dispatcher: one process that decides what runs when.

Every tick (10 s) it reads the active jobs and goes through five steps:

1. Liveness. A running job without heartbeat for NOLIFE_S (180 s) has lost its runner (host restart, OOM kill).
   A resumable job goes back to paused and continues from its checkpoint; any other job becomes error.
2. Dependencies. A job with after_job waits until that job is done.
3. Deploy first. While a deploy waits, nothing new starts. Running resumable jobs are asked to stop at the next
   checkpoint (stop_requested = 'deploy'); jobs that cannot stop are waited for. When the floor is clear the deploy
   gets the green light. After it, paused jobs continue from their checkpoints by themselves.
4. Start. Heavy jobs one at a time, light jobs up to light_max. Order: priority plus aging (+1 for every
   age_step_min minutes of waiting), then the longest waiting. A waiting heavy job with higher priority makes a
   running resumable one yield at its checkpoint. In its first keep_place_min minutes a job keeps the priority
   it got the slot with, so two jobs do not keep pushing each other out.
   A hold (maintenance window: `pgyield hold "reason"`) stops new heavy jobs and deploys; light jobs go on.
5. Watchdog and notify. Progress unchanged for stall_min — "stalled"; attempt longer than limit_min — alert and,
   for a resumable job, stop at a checkpoint. Events with notify = true go to the notify command.

Claiming is a conditional UPDATE … WHERE status IN ('queued', 'paused') RETURNING: the runner is started only if the
row came back. A session advisory lock keeps a second dispatcher on the same database from running.
"""
from __future__ import annotations

import json
import os
import shlex
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from typing import Any, Callable

import psycopg

from . import db

ACTIVE = ("queued", "running", "pausing", "paused")
LOCK_KEY = "pgyield.dispatcher"


@dataclass
class Settings:
    tick_s: float = 10.0
    light_max: int = 3
    nolife_s: int = 180              # runner writes a heartbeat every 30 s; 3 min of silence — it is gone
    age_step_min: int = 30           # +1 priority for every 30 min of waiting
    keep_place_min: int = 30         # a fresh job keeps the priority it got the slot with
    alert_repeat_min: int = 60       # "stalled" and "limit" repeat no more than once an hour
    deploy_wait_alert_min: int = 30  # a deploy waits longer — one alert with the reason
    notify_cmd: str | None = None    # command that gets each notify event on stdin (env PGYIELD_EVENT_*)


def log(*a: Any) -> None:
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


class Dispatcher:
    def __init__(self, conn: psycopg.Connection, settings: Settings | None = None,
                 spawn: Callable[[int, int], Any] | None = None, dsn: str | None = None) -> None:
        self.conn = conn
        self.s = settings or Settings()
        self.dsn = dsn
        self.spawn = spawn or self._spawn
        self.children: list[subprocess.Popen] = []

    # ── helpers ──────────────────────────────────────────────────────────────────────────────────────────────────

    def q(self, sql: str, params: Any = None) -> list[dict]:
        cur = self.conn.execute(sql, params)
        return cur.fetchall() if cur.description else []

    def event(self, jid: int, kind: str, text: str, notify: bool = False) -> None:
        self.conn.execute("INSERT INTO pgyield.job_event (job_id, kind, text, notify) VALUES (%s, %s, %s, %s)",
                          (jid, kind, text, notify))

    def set_reason(self, j: dict, reason: str) -> None:
        reason = reason[:500]
        if reason != (j.get("hold_reason") or ""):
            self.conn.execute("UPDATE pgyield.job_queue SET hold_reason = %s WHERE id = %s AND status IN ('queued','paused')",
                              (reason, j["id"]))
            j["hold_reason"] = reason

    def ask_stop(self, j: dict, why: str, text: str) -> None:
        """Ask a running resumable job to stop at its next checkpoint. No-op if someone already asked."""
        r = self.q("""UPDATE pgyield.job_queue SET status = 'pausing', stop_requested = %s
                       WHERE id = %s AND status = 'running' AND stop_requested IS NULL RETURNING id""", (why, j["id"]))
        if r:
            j["status"], j["stop_requested"] = "pausing", why
            self.event(j["id"], "info", text, notify=(why == "yield"))
            log(f"#{j['id']}: {text}")

    def mark(self, j: dict, key: str) -> None:
        self.conn.execute("UPDATE pgyield.job_queue SET alerts = alerts || jsonb_build_object(%s::text, %s::text) WHERE id = %s",
                          (key, str(int(time.time())), j["id"]))

    def since_alert_min(self, j: dict, key: str) -> float:
        v = (j.get("alerts") or {}).get(key)
        return (time.time() - float(v)) / 60 if v else 1e9

    def hold(self) -> str:
        r = self.q("SELECT value FROM pgyield.setting WHERE key = 'hold'")
        return str((r[0]["value"] or {}).get("reason") or "on hold") if r else ""

    def active(self) -> list[dict]:
        return self.q("""
            SELECT j.*,
                   extract(epoch FROM now() - j.heartbeat)::int                              AS hb_age,
                   extract(epoch FROM now() - j.progress_at)::int                            AS progress_age,
                   extract(epoch FROM now() - j.started_at)::int                             AS run_age,
                   extract(epoch FROM now() - coalesce(j.waiting_since, j.created_at))::int  AS waiting_age,
                   (j.priority + CASE WHEN j.class <> 'deploy' AND j.status IN ('queued', 'paused')
                        THEN floor(extract(epoch FROM now() - coalesce(j.waiting_since, j.created_at))
                                   / (%(step)s * 60))::int
                        ELSE 0 END)                                                          AS eff_priority,
                   coalesce(j.not_before > now(), false)                                     AS not_yet,
                   a.status                                                                  AS after_status
              FROM pgyield.job_queue j
              LEFT JOIN pgyield.job_queue a ON a.id = j.after_job
             WHERE j.status IN ('queued', 'running', 'pausing', 'paused')
             ORDER BY CASE WHEN j.class = 'deploy' THEN 0 ELSE 1 END,
                      CASE WHEN j.class = 'deploy' THEN -j.priority END,
                      CASE WHEN j.class = 'deploy' THEN j.id END,
                      eff_priority DESC, coalesce(j.waiting_since, j.created_at), j.id""",
                      {"step": max(1, self.s.age_step_min)})

    # ── claim and start ──────────────────────────────────────────────────────────────────────────────────────────

    def claim(self, j: dict) -> int | None:
        """Conditional UPDATE: the job is ours only if the row came back. Returns the attempt number (lease)."""
        r = self.q("""UPDATE pgyield.job_queue
                         SET status = 'running', started_at = now(), first_started_at = coalesce(first_started_at, now()),
                             heartbeat = now(), progress_at = now(), attempts = attempts + 1, start_priority = %s,
                             hold_reason = NULL, stop_requested = NULL, not_before = NULL, rc = NULL, error = NULL,
                             finished_at = NULL
                       WHERE id = %s AND status IN ('queued', 'paused')
                   RETURNING attempts""", (int(j.get("eff_priority") or j.get("priority") or 0), j["id"]))
        return r[0]["attempts"] if r else None

    def start(self, j: dict) -> bool:
        attempt = self.claim(j)
        if attempt is None:
            log(f"#{j['id']}: no longer waiting (stopped or claimed elsewhere) — not starting")
            return False
        first = attempt == 1 or not j.get("first_started_at")
        self.event(j["id"], "start", ("start" if first else "continues from its checkpoint") + f" (attempt {attempt})")
        log(f"#{j['id']} {j['kind']}: {'start' if first else 'continue'} — {j['title']}")
        try:
            self.spawn(int(j["id"]), attempt)
        except OSError as e:
            self.conn.execute("""UPDATE pgyield.job_queue SET status = CASE WHEN resumable THEN 'paused' ELSE 'queued' END,
                                        hold_reason = %s WHERE id = %s AND attempts = %s""",
                              (f"runner did not start: {e}"[:300], j["id"], attempt))
            return False
        j["status"] = "running"
        return True

    def _spawn(self, jid: int, attempt: int) -> None:
        env = dict(os.environ)
        if self.dsn is not None:
            env[db.ENV_DSN] = self.dsn
        p = subprocess.Popen([sys.executable, "-m", "pgyield", "run", str(jid), str(attempt)],
                             env=env, start_new_session=True, stdin=subprocess.DEVNULL)
        self.children.append(p)

    def reap(self) -> None:
        self.children = [p for p in self.children if p.poll() is None]

    # ── the tick ─────────────────────────────────────────────────────────────────────────────────────────────────

    def tick(self) -> dict:
        self.reap()
        hold = self.hold()
        self.liveness()
        jobs = self.active()

        # 2. dependencies
        ready: list[dict] = []
        for j in jobs:
            if j["status"] in ("queued", "paused"):
                if j.get("after_job") and j.get("after_status") not in (None, "done"):
                    st = j["after_status"]
                    self.set_reason(j, f"waits for #{j['after_job']} ({st})" if st in ACTIVE else
                                    f"dependency #{j['after_job']} ended as {st}: retry it or stop this job")
                    continue
                if j.get("not_yet"):
                    self.set_reason(j, "exited 75 by itself: waits before the next attempt")
                    continue
            ready.append(j)

        running = [j for j in ready if j["status"] in ("running", "pausing")]
        deploy_run = [j for j in running if j["class"] == "deploy"]
        heavy_run = [j for j in running if j["class"] == "heavy"]
        light_run = [j for j in running if j["class"] == "light"]
        waiting = [j for j in ready if j["status"] in ("queued", "paused")]
        deploy_wait = [j for j in waiting if j["class"] == "deploy"]

        # 3. deploy first
        gate = None
        if deploy_run:
            gate = deploy_run[0]["id"]
            for d in deploy_wait:
                self.set_reason(d, f"waits for deploy #{gate}")
        elif deploy_wait and hold:
            for d in deploy_wait:                       # parked by the hold: does not clear the floor
                self.set_reason(d, f"on hold: {hold}")
        elif deploy_wait:
            d = deploy_wait[0]
            gate = d["id"]
            blockers = heavy_run + light_run
            why = []
            for b in blockers:
                if b["resumable"]:
                    self.ask_stop(b, "deploy", f"deploy #{d['id']} waits — stopping at the next checkpoint")
                    why.append(f"#{b['id']} stops at its checkpoint")
                else:
                    why.append(f"#{b['id']} cannot stop at a checkpoint — waiting for it to finish")
            if not blockers:
                self.start(d)
            else:
                self.set_reason(d, "; ".join(why))
            for other in deploy_wait[1:]:
                self.set_reason(other, f"waits for deploy #{d['id']}")

        if gate is not None:
            for j in waiting:
                if j["class"] != "deploy":
                    self.set_reason(j, f"deploy #{gate} goes first")
        else:
            # 4a. yield to a waiting heavy job with higher priority, or after yield_min minutes of work
            top = next((j for j in waiting if j["class"] == "heavy"), None)
            if top and not hold:
                for h in heavy_run:
                    if not h["resumable"] or h.get("stop_requested"):
                        continue
                    fresh = (h.get("run_age") or 0) < self.s.keep_place_min * 60
                    own = (h.get("start_priority") if fresh and h.get("start_priority") is not None else h["priority"]) or 0
                    by_prio = own < (top["priority"] or 0)
                    by_turn = bool(h.get("yield_min")) and (h.get("run_age") or 0) >= int(h["yield_min"]) * 60 \
                        and (top.get("eff_priority") or 0) >= (h["priority"] or 0)
                    if by_prio or by_turn:
                        how = "by priority" if by_prio else f"after {h['yield_min']} min of work"
                        self.ask_stop(h, "yield", f"gives the slot to #{top['id']} ({top['title'][:80]}) {how}; "
                                                  f"continues from its checkpoint after it")
            # 4b. start: heavy one at a time, light up to light_max
            for j in waiting:
                if j["class"] == "heavy":
                    if hold:
                        self.set_reason(j, f"on hold: {hold}")
                    elif heavy_run:
                        self.set_reason(j, f"heavy job #{heavy_run[0]['id']} is running")
                    elif self.start(j):
                        heavy_run.append(j)
                elif j["class"] == "light":
                    same = next((r for r in light_run if r["kind"] == j["kind"] and r["args"] == j["args"]), None)
                    if same:
                        self.set_reason(j, f"identical job #{same['id']} is running")
                    elif len(light_run) >= self.s.light_max:
                        self.set_reason(j, f"{len(light_run)} light jobs are running (limit {self.s.light_max})")
                    elif self.start(j):
                        light_run.append(j)

        # 5. watchdog and notify
        self.watch(self.active())
        self.notify()
        self.conn.execute("""INSERT INTO pgyield.setting (key, value, updated_at) VALUES ('dispatcher', %s::jsonb, now())
                             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()""",
                          (json.dumps({"pid": os.getpid(), "gate": gate, "hold": hold or None}),))
        return {"gate": gate, "hold": hold}

    def liveness(self) -> None:
        for r in self.q("""UPDATE pgyield.job_queue
                              SET status = CASE WHEN resumable THEN 'paused' ELSE 'error' END,
                                  finished_at = CASE WHEN resumable THEN NULL ELSE now() END,
                                  error = CASE WHEN resumable THEN error ELSE 'runner disappeared: no heartbeat' END,
                                  stop_requested = NULL
                            WHERE status IN ('running', 'pausing')
                              AND heartbeat < now() - make_interval(secs => %s)
                        RETURNING id, status""", (self.s.nolife_s,)):
            if r["status"] == "paused":
                self.event(r["id"], "info", "runner disappeared (no heartbeat) — continues from its checkpoint", True)
            else:
                self.event(r["id"], "error", f"runner disappeared without a result (no heartbeat). "
                                             f"Retry: pgyield retry {r['id']}", True)

    def watch(self, jobs: list[dict]) -> None:
        rep = self.s.alert_repeat_min
        for j in jobs:
            if j["class"] == "deploy" and j["status"] == "queued" \
                    and (j.get("waiting_age") or 0) > self.s.deploy_wait_alert_min * 60 and not (j.get("alerts") or {}).get("wait"):
                self.event(j["id"], "stall", f"deploy waits {(j['waiting_age'] or 0) // 60} min: {j.get('hold_reason') or '?'}", True)
                self.mark(j, "wait")
            if j["status"] not in ("running", "pausing"):
                continue
            if j.get("stall_min") and j.get("total") is not None \
                    and (j.get("progress_age") or 0) > j["stall_min"] * 60 and self.since_alert_min(j, "stall") > rep:
                self.event(j["id"], "stall", f"stalled: progress {j.get('done') or 0} of {j['total']} unchanged for "
                                             f"{(j['progress_age'] or 0) // 60} min (threshold {j['stall_min']} min)", True)
                self.mark(j, "stall")
            if j.get("limit_min") and (j.get("run_age") or 0) > j["limit_min"] * 60 and self.since_alert_min(j, "limit") > rep:
                act = ""
                if j["resumable"] and not j.get("stop_requested"):
                    self.ask_stop(j, "limit", "time limit exceeded — stopping at the next checkpoint")
                    act = f"; stopping at the next checkpoint, continue with: pgyield resume {j['id']}"
                self.event(j["id"], "limit", f"time limit {j['limit_min']} min exceeded: running "
                                             f"{(j['run_age'] or 0) // 60} min{act}", True)
                self.mark(j, "limit")

    def notify(self) -> None:
        for e in self.q("""SELECT e.id, e.job_id, e.kind, e.text, j.title, j.kind AS job_kind,
                                  extract(epoch FROM now() - e.at)::int AS age
                             FROM pgyield.job_event e JOIN pgyield.job_queue j ON j.id = e.job_id
                            WHERE e.notify AND e.sent_at IS NULL ORDER BY e.id LIMIT 50"""):
            line = f"#{e['job_id']} {e['title']} [{e['kind']}] {e['text']}"
            log("notify:", line.replace("\n", " | ")[:500])
            ok = True
            if self.s.notify_cmd:
                env = {**os.environ, "PGYIELD_EVENT_KIND": e["kind"], "PGYIELD_EVENT_JOB": str(e["job_id"]),
                       "PGYIELD_EVENT_TITLE": e["title"]}
                try:
                    ok = subprocess.run(shlex.split(self.s.notify_cmd), input=line, text=True, env=env,
                                        capture_output=True, timeout=30).returncode == 0
                except (OSError, subprocess.TimeoutExpired) as ex:
                    log(f"notify command failed: {ex}")
                    ok = False
            if ok or (e["age"] or 0) > 3600:          # give up after an hour, or the outbox grows forever
                self.conn.execute("UPDATE pgyield.job_event SET sent_at = now() WHERE id = %s", (e["id"],))


def serve(dsn: str | None = None, settings: Settings | None = None) -> int:
    conn = db.connect(dsn)
    got = conn.execute("SELECT pg_try_advisory_lock(hashtext(%s)) AS ok", (LOCK_KEY,)).fetchone()
    if not got["ok"]:
        print("pgyield: another dispatcher already serves this database", file=sys.stderr)
        return 1
    d = Dispatcher(conn, settings, dsn=dsn)
    stop = {"now": False}

    def on_signal(_sig: int, _frame: Any) -> None:
        stop["now"] = True
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    log(f"pgyield dispatcher: pid {os.getpid()}, tick {d.s.tick_s} s, light jobs up to {d.s.light_max}")
    while not stop["now"]:
        try:
            d.tick()
        except psycopg.OperationalError as e:      # database restarts: reconnect and keep the lock
            log(f"database: {e}"[:300])
            time.sleep(d.s.tick_s)
            try:
                d.conn = db.connect(dsn)
                if not d.conn.execute("SELECT pg_try_advisory_lock(hashtext(%s)) AS ok", (LOCK_KEY,)).fetchone()["ok"]:
                    log("another dispatcher took over — exiting")
                    return 1
            except psycopg.OperationalError:
                pass
            continue
        for _ in range(int(d.s.tick_s * 10)):
            if stop["now"]:
                break
            time.sleep(0.1)
    log("pgyield dispatcher: stopped; running jobs continue on their own")
    return 0
