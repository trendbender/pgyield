"""Dispatcher rules, end to end with real runner processes where it matters."""
import sys
import time

from pgyield import db, dispatcher
from conftest import add, drive, events, job, kind


def items(conn, jid):
    return [r["i"] for r in conn.execute("SELECT i FROM test_items WHERE job_id = %s ORDER BY i", (jid,)).fetchall()]


def test_job_runs_to_done(disp, conn):
    kind(conn, "count", "heavy", "counter.py", resumable=True)
    a = add(conn, "count", args={"n": 5, "sleep": 0.01})
    drive(disp, lambda: job(conn, a)["status"] == "done")
    j = job(conn, a)
    assert j["rc"] == 0 and j["done"] == 5 and j["total"] == 5 and items(conn, a) == list(range(5))
    assert any(e["kind"] == "end" and e["notify"] for e in events(conn, a))


def test_error_keeps_log_tail(disp, conn):
    kind(conn, "sleep", "heavy", "sleeper.py")
    a = add(conn, "sleep", args={"sleep": 0, "rc": 3})
    drive(disp, lambda: job(conn, a)["status"] == "error")
    j = job(conn, a)
    assert j["rc"] == 3 and "slept" in j["error"]


def test_deploy_goes_first_and_heavy_continues_from_checkpoint(disp, conn):
    kind(conn, "count", "heavy", "counter.py", resumable=True)
    kind(conn, "deploy", "deploy", "sleeper.py")
    h = add(conn, "count", args={"n": 40, "sleep": 0.05})
    drive(disp, lambda: (job(conn, h)["done"] or 0) >= 5)
    d = add(conn, "deploy", args={"sleep": 0.3})
    drive(disp, lambda: job(conn, d)["status"] == "done" and job(conn, h)["status"] == "done", timeout=60)

    assert items(conn, h) == list(range(40))         # every row exactly once across two attempts
    assert job(conn, h)["attempts"] == 2
    ev_h, ev_d = events(conn, h), events(conn, d)
    pause = next(e for e in ev_h if e["kind"] == "pause")
    start_d = next(e for e in ev_d if e["kind"] == "start")
    resume = [e for e in ev_h if e["kind"] == "start"][1]
    assert "deploy" in pause["text"]
    assert pause["id"] < start_d["id"] < resume["id"]   # heavy stopped, then deploy, then heavy again


def test_deploy_waits_for_job_that_cannot_stop(disp, conn):
    kind(conn, "sleep", "heavy", "sleeper.py")
    kind(conn, "deploy", "deploy", "sleeper.py")
    h = add(conn, "sleep", args={"sleep": 2})
    drive(disp, lambda: job(conn, h)["status"] == "running")
    d = add(conn, "deploy", args={"sleep": 0.1})
    disp.tick()
    assert job(conn, d)["status"] == "queued" and "cannot stop" in job(conn, d)["hold_reason"]
    other = add(conn, "sleep", args={"sleep": 0.1, "x": 2})
    disp.tick()
    assert "goes first" in job(conn, other)["hold_reason"]       # nothing new starts while a deploy waits
    drive(disp, lambda: job(conn, d)["status"] == "done")
    assert job(conn, h)["status"] == "done" and job(conn, h)["attempts"] == 1


def test_heavy_one_at_a_time_light_in_parallel(fake, conn):
    kind(conn, "h", "heavy", "sleeper.py")
    kind(conn, "l", "light", "sleeper.py")
    hs = [add(conn, "h", args={"x": i}) for i in range(2)]
    ls = [add(conn, "l", args={"x": i}) for i in range(3)]
    fake.tick()
    assert [job(conn, x)["status"] for x in hs] == ["running", "queued"]
    assert [job(conn, x)["status"] for x in ls] == ["running", "running", "queued"]   # light_max = 2
    assert "is running" in job(conn, hs[1])["hold_reason"]


def test_aging_lets_old_low_priority_job_go_first(fake, conn):
    kind(conn, "h", "heavy", "sleeper.py")
    old = add(conn, "h", args={"x": "old"}, priority=0)
    new = add(conn, "h", args={"x": "new"}, priority=1)
    conn.execute("UPDATE pgyield.job_queue SET waiting_since = now() - interval '61 minutes' WHERE id = %s", (old,))
    fake.tick()                                     # old: 0 + 2 steps of 30 min = 2 > 1
    assert job(conn, old)["status"] == "running" and job(conn, new)["status"] == "queued"


def test_yield_to_higher_priority(disp, conn):
    kind(conn, "count", "heavy", "counter.py", resumable=True)
    kind(conn, "urgent", "heavy", "sleeper.py")
    h = add(conn, "count", args={"n": 30, "sleep": 0.05})
    drive(disp, lambda: (job(conn, h)["done"] or 0) >= 3)
    u = add(conn, "urgent", args={"sleep": 0.2}, priority=5)
    drive(disp, lambda: job(conn, h)["status"] == "done", timeout=60)
    assert job(conn, u)["status"] == "done"
    assert items(conn, h) == list(range(30))
    assert any(e["kind"] == "pause" and "higher priority" in e["text"] for e in events(conn, h))


def test_yield_after_turn(fake, conn):
    kind(conn, "long", "heavy", "counter.py", resumable=True, yield_min=60)
    kind(conn, "h", "heavy", "sleeper.py")
    a = add(conn, "long")
    fake.tick()
    b = add(conn, "h")
    fake.tick()
    assert job(conn, a)["status"] == "running"      # not its turn yet
    conn.execute("UPDATE pgyield.job_queue SET started_at = now() - interval '61 minutes' WHERE id = %s", (a,))
    fake.tick()
    assert job(conn, a)["status"] == "pausing" and job(conn, a)["stop_requested"] == "yield"
    assert job(conn, b)["status"] == "queued"


def test_fresh_job_keeps_its_place(fake, conn):
    kind(conn, "r", "heavy", "counter.py", resumable=True)
    a = add(conn, "r", args={"x": 1}, priority=-1)
    conn.execute("UPDATE pgyield.job_queue SET waiting_since = now() - interval '61 minutes' WHERE id = %s", (a,))
    fake.tick()                                     # got the slot with priority -1 + 2 = 1
    assert job(conn, a)["status"] == "running" and job(conn, a)["start_priority"] == 1
    b = add(conn, "r", args={"x": 2}, priority=0)
    fake.tick()
    assert job(conn, a)["status"] == "running"      # 1 is not below 0: no ping-pong in the first 30 min
    conn.execute("UPDATE pgyield.job_queue SET started_at = now() - interval '31 minutes' WHERE id = %s", (a,))
    fake.tick()
    assert job(conn, a)["stop_requested"] == "yield"   # after that its own -1 counts
    assert job(conn, b)["status"] == "queued"


def test_lost_runner_resumable_pauses_other_fails(fake, conn):
    kind(conn, "r", "heavy", "counter.py", resumable=True)
    kind(conn, "n", "light", "sleeper.py")
    r, n = add(conn, "r"), add(conn, "n")
    fake.tick()
    conn.execute("UPDATE pgyield.job_queue SET heartbeat = now() - interval '10 minutes'")
    fake.tick()
    assert job(conn, n)["status"] == "error" and "no heartbeat" in job(conn, n)["error"]
    assert job(conn, r)["attempts"] == 2 and job(conn, r)["status"] == "running"   # paused, then started again


def test_old_runner_gives_up_when_job_was_given_away(disp, conn):
    kind(conn, "count", "heavy", "counter.py", resumable=True)
    h = add(conn, "count", args={"n": 200, "sleep": 0.05})
    drive(disp, lambda: (job(conn, h)["done"] or 0) >= 2)
    conn.execute("UPDATE pgyield.job_queue SET attempts = attempts + 1 WHERE id = %s", (h,))   # someone else's now
    p = disp.children[0]
    assert p.wait(timeout=20) == 3
    done_then = job(conn, h)["done"]
    time.sleep(1)
    assert job(conn, h)["done"] == done_then        # the command was stopped, it writes nothing more


def test_watchdog_stall_and_limit(fake, conn):
    kind(conn, "r", "heavy", "counter.py", resumable=True, limit_min=1, stall_min=1)
    a = add(conn, "r")
    fake.tick()
    conn.execute("""UPDATE pgyield.job_queue SET total = 10, done = 2, progress_at = now() - interval '5 minutes',
                           started_at = now() - interval '5 minutes' WHERE id = %s""", (a,))
    fake.tick()
    kinds = [e["kind"] for e in events(conn, a)]
    assert "stall" in kinds and "limit" in kinds
    assert job(conn, a)["stop_requested"] == "limit"
    fake.tick()
    assert [e["kind"] for e in events(conn, a)].count("stall") == 1    # not repeated within the hour


def test_hold_stops_heavy_and_deploy_not_light(fake, conn):
    kind(conn, "h", "heavy", "sleeper.py")
    kind(conn, "l", "light", "sleeper.py")
    kind(conn, "d", "deploy", "sleeper.py")
    conn.execute("""INSERT INTO pgyield.setting (key, value) VALUES ('hold', '{"reason": "db maintenance"}')""")
    h, l, d = add(conn, "h"), add(conn, "l"), add(conn, "d")
    fake.tick()
    assert job(conn, h)["status"] == "queued" and "db maintenance" in job(conn, h)["hold_reason"]
    assert job(conn, d)["status"] == "queued" and "db maintenance" in job(conn, d)["hold_reason"]
    assert job(conn, l)["status"] == "running"
    conn.execute("DELETE FROM pgyield.setting WHERE key = 'hold'")
    conn.execute("UPDATE pgyield.job_queue SET status = 'done' WHERE id = %s", (l,))
    fake.tick()
    assert job(conn, d)["status"] == "running" and job(conn, h)["status"] == "queued"


def test_after_dependency(fake, conn):
    kind(conn, "h", "light", "sleeper.py")
    a = add(conn, "h", args={"x": 1})
    b = add(conn, "h", args={"x": 2}, after=a)
    conn.execute("SELECT pgyield.action(%s, 'stop')", (a,))
    fake.tick()
    assert job(conn, b)["status"] == "queued" and "ended as stopped" in job(conn, b)["hold_reason"]
    conn.execute("UPDATE pgyield.job_queue SET status = 'done' WHERE id = %s", (a,))
    fake.tick()
    assert job(conn, b)["status"] == "running"


def test_exit_75_by_itself_waits_before_retry(disp, conn):
    kind(conn, "count", "heavy", "counter.py", resumable=True)
    a = add(conn, "count", args={"n": 3, "sleep": 0.01, "tempfail": True})
    drive(disp, lambda: job(conn, a)["status"] == "paused")
    j = job(conn, a)
    assert j["not_before"] is not None and j["rc"] == 75
    disp.tick()
    assert job(conn, a)["status"] == "paused" and "waits before" in job(conn, a)["hold_reason"]
    conn.execute("UPDATE pgyield.job_queue SET not_before = now() WHERE id = %s", (a,))
    drive(disp, lambda: job(conn, a)["status"] == "done")
    assert items(conn, a) == [0, 1, 2]


def test_notify_command_gets_events(fake, conn, tmp_path):
    out = tmp_path / "out.txt"
    script = tmp_path / "notify.py"
    script.write_text(f"import sys\nopen({str(out)!r}, 'a').write(sys.stdin.read() + '\\n')\n")
    fake.s.notify_cmd = f"{sys.executable} {script}"
    kind(conn, "h", "heavy", "sleeper.py")
    a = add(conn, "h", title="nightly rebuild")
    conn.execute("INSERT INTO pgyield.job_event (job_id, kind, text, notify) VALUES (%s, 'error', 'boom', true)", (a,))
    fake.tick()
    assert "nightly rebuild [error] boom" in out.read_text()
    assert conn.execute("SELECT count(*) AS c FROM pgyield.job_event WHERE notify AND sent_at IS NULL").fetchone()["c"] == 0


def test_second_dispatcher_is_refused(conn, dsn):
    holder = db.connect(dsn)
    holder.execute("SELECT pg_advisory_lock(hashtext(%s))", (dispatcher.LOCK_KEY,))
    try:
        assert dispatcher.serve(dsn, dispatcher.Settings(tick_s=0.1)) == 1
    finally:
        holder.close()
