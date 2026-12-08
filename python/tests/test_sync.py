import socket
import subprocess
import sys
import threading
import time

import pytest

from waiter import (InvalidArgument, WaitClosed, WaitTimeout, wait_for_condition, wait_for_duration, wait_for_exit,
                    wait_for_file, wait_for_port, wait_for_ready)


def py(code, **kw):
    return subprocess.Popen([sys.executable, "-c", code], **kw)


def test_ready_after_200ms_returns_in_about_200ms():
    p = py("import time;time.sleep(.2);print(\"READY=1\",flush=True);time.sleep(30)", stdout=subprocess.PIPE)
    t = time.monotonic()
    try:
        wait_for_ready(p.stdout, 10, "child ready")
        assert 0.15 < time.monotonic() - t < 1.0
    finally:
        p.kill(); p.wait(); p.stdout.close()


def test_child_exiting_before_ready_fails_at_once():
    p = py("print(\"starting\",flush=True)", stdout=subprocess.PIPE)
    t = time.monotonic()
    with pytest.raises(WaitClosed) as e:
        wait_for_ready(p.stdout, 30, "child ready")
    assert time.monotonic() - t < 5 and "starting" in str(e.value)
    p.wait(); p.stdout.close()


def test_ready_timeout_names_what_bound_elapsed_last():
    p = py("print(\"booting\",flush=True);import time;time.sleep(30)", stdout=subprocess.PIPE)
    try:
        with pytest.raises(WaitTimeout) as e:
            wait_for_ready(p.stdout, 0.3, "the db")
    finally:
        p.kill(); p.wait(); p.stdout.close()
    err = e.value
    assert (err.what, err.bound, err.last) == ("the db", 0.3, "booting") and 0.3 <= err.elapsed < 2
    assert "the db" in str(err) and "booting" in str(err)


def test_exit_returns_code_and_reaps():
    p = py("import time;time.sleep(.2);raise SystemExit(3)")
    t = time.monotonic()
    assert wait_for_exit(p, 10, "child") == 3
    assert 0.15 < time.monotonic() - t < 1.0


def test_exit_by_pid_and_timeout():
    p = py("import time;time.sleep(30)")
    try:
        with pytest.raises(WaitTimeout) as e:
            wait_for_exit(p.pid, 0.2, "sleeper")
        assert "still running" in e.value.last
        threading.Timer(0.2, p.kill).start()
        assert wait_for_exit(p.pid, 10, "sleeper") is None
    finally:
        p.kill(); p.wait()


def test_exit_already_exited_child():
    p = py("pass"); p.wait()
    assert wait_for_exit(p, 1, "done") == 0


def test_port_opens_late():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
    threading.Timer(0.3, s.listen).start()
    t = time.monotonic()
    assert wait_for_port(("127.0.0.1", port), 10, "port")
    assert 0.25 < time.monotonic() - t < 1.5
    s.close()


def test_port_timeout_reports_last_error():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    with pytest.raises(WaitTimeout) as e:
        wait_for_port(("127.0.0.1", port), 0.2, "closed port")
    assert "ConnectionRefusedError" in e.value.last


def test_file_appears(tmp_path):
    target = tmp_path / "x.txt"
    threading.Timer(0.2, target.write_text, ["hi"]).start()
    t = time.monotonic()
    wait_for_file(target, 10, "file")
    assert 0.15 < time.monotonic() - t < 1.0
    wait_for_file(target, 0.1, "already there")


def test_file_timeout(tmp_path):
    with pytest.raises(WaitTimeout) as e:
        wait_for_file(tmp_path / "no", 0.2, "missing")
    assert "does not exist" in e.value.last


def test_condition_returns_value_and_uses_given_interval():
    calls = []
    def check():
        calls.append(time.monotonic())
        return len(calls) >= 3 and "ok"
    assert wait_for_condition(check, 5, "c", interval=0.1) == "ok"
    assert 0.09 < calls[1] - calls[0] < 0.3


def test_condition_default_backoff_doubles():
    calls = []
    def check():
        calls.append(time.monotonic())
        return len(calls) >= 5
    wait_for_condition(check, 10, "c")
    gaps = [b - a for a, b in zip(calls, calls[1:])]
    assert [round(g, 1) for g in gaps] == [0.1, 0.1, 0.2, 0.4] or gaps[3] > gaps[0]


def test_condition_timeout_keeps_bound_and_last_error():
    def check():
        raise RuntimeError("nope")
    with pytest.raises(WaitTimeout) as e:
        wait_for_condition(check, 0.3, "never", interval=0.05)
    assert "RuntimeError" in e.value.last and e.value.bound == 0.3 and e.value.elapsed < 1


def test_duration_needs_reason():
    with pytest.raises(InvalidArgument):
        wait_for_duration(0.01, "  ")
    wait_for_duration(0.01, "cooldown")
