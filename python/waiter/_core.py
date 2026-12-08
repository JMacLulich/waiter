import os
import selectors
import socket
import subprocess
import threading
import time

from . import _platform

FOREVER = float("inf")  # no deadline: the wait still ends on its event


class WaitError(Exception):
    """Base of every waiter failure."""


class WaitTimeout(WaitError, TimeoutError):
    """The bound passed first. Never retried with a longer bound."""

    def __init__(self, what, bound, elapsed, last):
        self.what, self.bound, self.elapsed, self.last = what, bound, elapsed, last
        super().__init__(f"timed out waiting for {what}: bound {bound:.3f}s, elapsed {elapsed:.3f}s, last state: {last}")


class WaitClosed(WaitError):
    """The reader ended before READY=1."""

    def __init__(self, what, last):
        self.what, self.last = what, last
        super().__init__(f"stream closed before READY=1 while waiting for {what}, last state: {last}")


class InvalidArgument(WaitError, ValueError):
    """A caller error, e.g. an empty reason."""


class _Clock:
    def __init__(self, bound, what):
        self.bound, self.what, self.start = bound, what, time.monotonic()

    def elapsed(self):
        return time.monotonic() - self.start

    def left(self):
        """Seconds left, None when unbounded."""
        return None if self.bound == FOREVER else max(0.0, self.bound - self.elapsed())

    def timeout(self, last):
        return WaitTimeout(self.what, self.bound, self.elapsed(), last)


def _pause(seconds):
    threading.Event().wait(seconds)  # a timer wait, only used by the polling helpers


def wait_for_exit(proc_or_pid, bound, what):
    """Wait for a Popen (reaped, returns returncode) or any pid (returns None) to exit."""
    clock = _Clock(bound, what)
    proc = proc_or_pid if isinstance(proc_or_pid, subprocess.Popen) else None
    pid = proc.pid if proc else int(proc_or_pid)
    if proc and proc.poll() is not None:
        return proc.returncode
    if not _platform.exit_wait(pid, clock.left()):
        raise clock.timeout(f"pid {pid} still running")
    return proc.wait() if proc else None


def wait_for_ready(reader, bound, what):
    """Return when the reader yields a READY=1 line (sd_notify style)."""
    clock, buf, last = _Clock(bound, what), b"", "no output"
    fd = reader.fileno()
    with selectors.DefaultSelector() as sel:
        sel.register(fd, selectors.EVENT_READ)
        while True:
            if not sel.select(clock.left()):
                raise clock.timeout(last)
            data = os.read(fd, 4096)
            if not data:
                raise WaitClosed(what, last)
            buf += data
            *lines, buf = buf.split(b"\n")
            for line in lines:
                last = line.decode(errors="replace").strip() or last
                if last == "READY=1":
                    return


def wait_for_condition(check, bound, what, interval=None):
    """The only polling helper. check() truthy ends the wait; a raise is the last state.
    Polls every interval, or 50 ms doubling to 1 s."""
    clock, step, last = _Clock(bound, what), interval or 0.05, "check not yet true"
    while True:
        try:
            result = check()
            if result:
                return result
            last = f"check returned {result!r}"
        except Exception as e:
            last = repr(e)
        left = clock.left()
        if left == 0:
            raise clock.timeout(last)
        _pause(step if left is None else min(step, left))
        if interval is None:
            step = min(step * 2, 1.0)


def _connect(addr):
    with socket.create_connection(addr, timeout=1):
        return True


def wait_for_port(addr, bound, what):
    """addr is (host, port). A refused connect has no event, so this polls."""
    return wait_for_condition(lambda: _connect(addr), bound, what)


def wait_for_file(path, bound, what):
    """Return when path exists, woken by a kqueue watch on its directory."""
    clock, path = _Clock(bound, what), os.fspath(path)
    watch = _platform.dir_watch(os.path.dirname(os.path.abspath(path)))
    try:
        while not os.path.exists(path):
            if not watch.wait(clock.left()):
                raise clock.timeout(f"{path} does not exist")
    finally:
        watch.close()


def wait_for_duration(d, reason):
    """Only where time itself is the condition; an empty reason is an error."""
    if not reason or not reason.strip():
        raise InvalidArgument("wait_for_duration needs a non-empty reason")
    _pause(d)
