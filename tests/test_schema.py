"""Schema rules: enqueue without duplicates, actions, conditional claim, aging trigger."""
import psycopg
import pytest

from pgyield import db
from conftest import add, events, job, kind


def test_init_is_idempotent(conn):
    db.init(conn)
    db.init(conn)


def test_enqueue_returns_existing_id_for_duplicate(conn):
    kind(conn, "k", "heavy", "sleeper.py")
    a = add(conn, "k", args={"x": 1})
    b = add(conn, "k", args={"x": 1})
    c = add(conn, "k", args={"x": 2})
    assert a == b and c != a
    raw = conn.execute("SELECT pgyield.enqueue('k', 't', '{\"x\": 1}'::jsonb) AS id").fetchone()["id"]
    assert raw == -a                                 # SQL function: minus the id of the active job
    assert any("duplicate" in e["text"] for e in events(conn, a))


def test_duplicate_allowed_after_first_is_done(conn):
    kind(conn, "k", "heavy", "sleeper.py")
    a = add(conn, "k", args={"x": 1})
    conn.execute("UPDATE pgyield.job_queue SET status = 'done' WHERE id = %s", (a,))
    assert add(conn, "k", args={"x": 1}) != a


def test_unknown_kind_is_refused(conn):
    with pytest.raises(psycopg.errors.RaiseException):
        add(conn, "nope")


def test_stop_resume_retry_up(conn):
    kind(conn, "r", "heavy", "counter.py", resumable=True)
    kind(conn, "n", "heavy", "sleeper.py")
    r, n = add(conn, "r"), add(conn, "n")
    act = lambda jid, a: conn.execute("SELECT pgyield.action(%s, %s, 'test') AS m", (jid, a)).fetchone()["m"]  # noqa: E731

    assert "stopped" in act(r, "stop") and job(conn, r)["status"] == "stopped"
    assert "checkpoint" in act(r, "resume") and job(conn, r)["status"] == "queued"

    conn.execute("UPDATE pgyield.job_queue SET status = 'running' WHERE id IN (%s, %s)", (r, n))
    act(r, "stop")
    assert job(conn, r)["status"] == "pausing" and job(conn, r)["stop_requested"] == "user"
    with pytest.raises(psycopg.errors.RaiseException, match="not resumable"):
        act(n, "stop")

    conn.execute("UPDATE pgyield.job_queue SET status = 'error', state = '{\"next\": 5}', done = 5 WHERE id = %s", (n,))
    act(n, "retry")
    j = job(conn, n)
    assert j["status"] == "queued" and j["state"] == {} and j["done"] is None

    act(n, "up")
    assert job(conn, n)["priority"] == 1


def test_claim_is_conditional(fake, conn):
    kind(conn, "k", "heavy", "sleeper.py")
    a = add(conn, "k")
    j = job(conn, a)
    assert fake.claim(j) == 1
    assert fake.claim(j) is None                     # already running: second claim gets no row
    b = add(conn, "k", args={"x": 2})
    conn.execute("SELECT pgyield.action(%s, 'stop')", (b,))
    assert fake.claim(job(conn, b)) is None          # stopped meanwhile: not started


def test_waiting_since_resets_on_pause(conn):
    kind(conn, "k", "heavy", "sleeper.py")
    a = add(conn, "k")
    conn.execute("UPDATE pgyield.job_queue SET waiting_since = now() - interval '1 hour' WHERE id = %s", (a,))
    conn.execute("UPDATE pgyield.job_queue SET status = 'running' WHERE id = %s", (a,))
    conn.execute("UPDATE pgyield.job_queue SET status = 'paused' WHERE id = %s", (a,))
    age = conn.execute("SELECT extract(epoch FROM now() - waiting_since) AS s FROM pgyield.job_queue WHERE id = %s",
                       (a,)).fetchone()["s"]
    assert age < 60
