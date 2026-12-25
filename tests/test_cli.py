"""Command line: the whole cycle through main()."""
import sys

from pgyield.cli import main
from conftest import JOBS, job


def test_cli_cycle(conn, dsn, capsys):
    assert main(["--dsn", dsn, "init"]) == 0
    assert main(["--dsn", dsn, "kind", "sleep", "--class", "heavy", "--limit-min", "5", "--",
                 sys.executable, str(JOBS / "sleeper.py")]) == 0
    assert main(["--dsn", dsn, "kinds"]) == 0
    assert "sleeper.py" in capsys.readouterr().out
    assert main(["--dsn", dsn, "add", "sleep", "--title", "one", "--args", '{"sleep": 0}']) == 0
    jid = int(capsys.readouterr().out.strip())
    assert main(["--dsn", dsn, "add", "sleep", "--title", "one again", "--args", '{"sleep": 0}']) == 0
    cap = capsys.readouterr()
    assert int(cap.out.strip()) == jid and "already active" in cap.err
    assert main(["--dsn", dsn, "hold", "maintenance"]) == 0
    assert main(["--dsn", dsn, "list"]) == 0
    assert "ON HOLD: maintenance" in capsys.readouterr().out
    assert main(["--dsn", dsn, "unhold"]) == 0
    assert main(["--dsn", dsn, "stop", str(jid)]) == 0
    assert job(conn, jid)["status"] == "stopped"
    assert main(["--dsn", dsn, "retry", str(jid)]) == 0
    assert main(["--dsn", dsn, "show", str(jid)]) == 0
    assert "retry by" in capsys.readouterr().out
    assert main(["--dsn", dsn, "up", "999999"]) == 1
    assert main(["--dsn", dsn, "wait", str(jid), "--timeout", "0.2", "--poll", "0.1"]) == 124
