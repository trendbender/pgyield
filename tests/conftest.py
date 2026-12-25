"""Test setup: a throwaway PostgreSQL.

PGYIELD_TEST_DSN — use this database (it must be disposable: the pgyield schema is dropped before each test).
Otherwise initdb + pg_ctl from PATH start a temporary server on a free port.
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import pgyield  # noqa: E402
from pgyield import db  # noqa: E402
from pgyield.dispatcher import Dispatcher, Settings  # noqa: E402

JOBS = ROOT / "tests" / "jobs"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def dsn():
    if os.environ.get("PGYIELD_TEST_DSN"):
        yield os.environ["PGYIELD_TEST_DSN"]
        return
    if not shutil.which("initdb") or not shutil.which("pg_ctl"):
        pytest.skip("no PostgreSQL: put initdb and pg_ctl in PATH or set PGYIELD_TEST_DSN")
    base = Path(tempfile.mkdtemp(prefix="pgyield-test-"))
    data, port = base / "data", _free_port()
    env = {**os.environ, "LC_ALL": "C", "LANG": "C"}      # the server refuses to start without a valid locale
    subprocess.run(["initdb", "-D", str(data), "-U", "postgres", "-A", "trust", "--no-sync",
                    "--locale=C", "--encoding=UTF8"],
                   check=True, capture_output=True, env=env)
    started = subprocess.run(["pg_ctl", "-D", str(data), "-l", str(base / "pg.log"), "-w", "start",
                              "-o", f"-p {port} -k {base} -c listen_addresses=127.0.0.1 -c fsync=off"],
                             capture_output=True, env=env)
    if started.returncode != 0:
        raise RuntimeError("test PostgreSQL did not start:\n" + (base / "pg.log").read_text(errors="replace")[-2000:])
    try:
        yield f"host=127.0.0.1 port={port} user=postgres dbname=postgres"
    finally:
        subprocess.run(["pg_ctl", "-D", str(data), "-m", "immediate", "stop"], capture_output=True, env=env)
        shutil.rmtree(base, ignore_errors=True)


@pytest.fixture()
def conn(dsn, tmp_path, monkeypatch):
    monkeypatch.setenv("PGYIELD_DSN", dsn)
    monkeypatch.setenv("PGYIELD_BEAT_S", "0.5")
    monkeypatch.setenv("PGYIELD_TICK_S", "0")
    monkeypatch.setenv("PGYIELD_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("PYTHONPATH", str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", ""))
    c = db.connect(dsn)
    c.execute("DROP SCHEMA IF EXISTS pgyield CASCADE")
    c.execute("DROP TABLE IF EXISTS test_items")
    c.execute("CREATE TABLE test_items (job_id bigint NOT NULL, i int NOT NULL, PRIMARY KEY (job_id, i))")
    db.init(c)
    yield c
    c.close()


def kind(conn, name, cls, script, resumable=False, **limits):
    conn.execute("""INSERT INTO pgyield.job_kind (kind, class, command, resumable, limit_min, stall_min, yield_min)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                 (name, cls, [sys.executable, str(JOBS / script)], resumable,
                  limits.get("limit_min"), limits.get("stall_min"), limits.get("yield_min")))


def add(conn, kind_name, title="t", args=None, priority=0, after=None):
    return pgyield.enqueue(conn, kind_name, title, args or {}, priority=priority, by="test", after=after)


def job(conn, jid):
    return conn.execute("SELECT * FROM pgyield.job_queue WHERE id = %s", (jid,)).fetchone()


def events(conn, jid):
    return conn.execute("SELECT * FROM pgyield.job_event WHERE job_id = %s ORDER BY id", (jid,)).fetchall()


def drive(d: Dispatcher, until, timeout=30.0, step=0.2):
    """Tick the dispatcher until until() is true."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        d.tick()
        if until():
            return
        time.sleep(step)
    raise AssertionError("condition not reached in time")


@pytest.fixture()
def disp(conn, dsn):
    d = Dispatcher(conn, Settings(tick_s=0.2, light_max=2), dsn=dsn)
    yield d
    for p in d.children:
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()


@pytest.fixture()
def fake(conn):
    """Dispatcher that claims jobs but starts no runner: for rules that do not need a real process."""
    started: list[tuple[int, int]] = []
    d = Dispatcher(conn, Settings(tick_s=0.2, light_max=2), spawn=lambda jid, att: started.append((jid, att)))
    d.started = started
    return d
