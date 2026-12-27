import socket
import subprocess
import sys
import threading
import time

import pytest

from waiter import (InvalidArgument, WaitClosed, WaitSystemError, WaitTimeout, wait_for_condition, wait_for_duration,
                    wait_for_exit, wait_for_file, wait_for_pid_exit, wait_for_port, wait_for_ready,
                    wait_for_stream)


def py(code, **kw):
    return subprocess.Popen([sys.executable, "-c", code], **kw)


def test_ready_after_200ms_returns_in_about_200ms():
    p = py("import time;time.sleep(.2);print(\"READY=1\",flush=True);time.sleep(30)", stdout=subprocess.PIPE)
    t = time.monotonic()
    try:
        wait_for_ready(p.stdout, 10, "child ready")
        assert 0.15 < time.monotonic() - t < 5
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
    assert (err.what, err.bound, err.last) == ("the db", 0.3, "booting") and 0.3 <= err.elapsed < 5
    assert "the db" in str(err) and "booting" in str(err)


def test_exit_returns_code_and_reaps():
    p = py("import time;time.sleep(.2);raise SystemExit(3)")
    t = time.monotonic()
    assert wait_for_exit(p, 10, "child") == 3
    assert 0.15 < time.monotonic() - t < 5


def test_exit_by_pid_and_timeout():
    p = py("import time;time.sleep(30)")
    try:
        with pytest.raises(WaitTimeout) as e:
            wait_for_pid_exit(p.pid, 0.2, "sleeper")
        assert "still running" in e.value.last
        threading.Timer(0.2, p.kill).start()
        assert wait_for_pid_exit(p.pid, 10, "sleeper") is None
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
    assert 0.25 < time.monotonic() - t < 5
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
    assert 0.15 < time.monotonic() - t < 5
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


def test_condition_requires_interval():
    with pytest.raises(TypeError):
        wait_for_condition(lambda: True, 1, "c")


def test_condition_non_retryable_error_raises_at_once():
    def check():
        raise NameError("typo")
    t = time.monotonic()
    with pytest.raises(NameError):
        wait_for_condition(check, 30, "c", interval=0.05)
    assert time.monotonic() - t < 5


def test_condition_retry_on_can_be_widened():
    calls = []
    def check():
        calls.append(1)
        if len(calls) < 3:
            raise KeyError("later")
        return "ok"
    assert wait_for_condition(check, 5, "c", interval=0.01, retry_on=(KeyError,)) == "ok"


def test_ready_without_trailing_newline_before_eof():
    p = py("import sys;sys.stdout.write(\"hello\\nREADY=1\");sys.stdout.flush()", stdout=subprocess.PIPE)
    try:
        wait_for_ready(p.stdout, 10, "child ready")
    finally:
        p.wait(); p.stdout.close()


def test_pid_permission_error_is_a_wait_error(monkeypatch):
    def denied(pid, timeout):
        raise PermissionError(1, "Operation not permitted")
    monkeypatch.setattr("waiter._platform.exit_wait", denied)
    with pytest.raises(WaitSystemError) as e:
        wait_for_pid_exit(1, 1, "init")
    assert isinstance(e.value.__cause__, OSError)


def test_file_in_missing_directory_is_a_wait_error(tmp_path):
    with pytest.raises(WaitSystemError):
        wait_for_file(tmp_path / "no-dir" / "x", 0.2, "file")


def test_condition_timeout_keeps_bound_and_last_error():
    def check():
        raise ConnectionError("nope")
    with pytest.raises(WaitTimeout) as e:
        wait_for_condition(check, 0.3, "never", interval=0.05)
    assert "ConnectionError" in e.value.last and e.value.bound == 0.3 and e.value.elapsed < 5


def test_duration_needs_reason():
    with pytest.raises(InvalidArgument):
        wait_for_duration(0.01, "  ")
    wait_for_duration(0.01, "cooldown")


def test_stream_returns_on_match_end_and_quiet_without_reading_further():
    a, b = socket.socketpair()
    with a, b:
        b.sendall(b"ab")
        got = wait_for_stream(lambda: a.recv(1), 10, "b", until=lambda items: items[-1] == b"a")
        assert got == ("matched", [b"a"])
        assert wait_for_stream(lambda: a.recv(65536), 10, "silence", quiet=0.1) == ("quiet", [b"b"])
    a, b = socket.socketpair()
    with a, b:
        b.sendall(b"bye")
        b.shutdown(socket.SHUT_WR)
        assert wait_for_stream(lambda: a.recv(65536), 10, "close") == ("ended", [b"bye"])
    assert wait_for_stream(iter([1, 2]), 10, "iterable") == ("ended", [1, 2])


def test_stream_times_out_on_a_blocked_receive_and_on_endless_data():
    release = threading.Event()
    try:
        with pytest.raises(WaitTimeout) as e:
            wait_for_stream(release.wait, 0.2, "blocked", quiet=5)
        assert "0 received" in e.value.last
    finally:
        release.set()
    with pytest.raises(WaitTimeout) as e:
        wait_for_stream(lambda: "tick", 0.2, "busy", quiet=0.1)
    assert "tick" in e.value.last


def test_stream_receive_errors_propagate_unless_declared_as_the_end():
    def reset():
        raise ConnectionResetError("reset")
    with pytest.raises(ConnectionResetError):
        wait_for_stream(reset, 5, "reset")
    assert wait_for_stream(reset, 5, "reset", ended=(ConnectionResetError,)) == ("ended", [])
