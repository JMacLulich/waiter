import contextlib
import os
import queue
import selectors
import socket
import subprocess
import threading
import time
from typing import NamedTuple

from . import _platform

FOREVER = float("inf")  # no deadline: the wait still ends on its event


class StreamResult(NamedTuple):
    """reason is "matched" (until held), "ended" or "quiet"; items is everything received."""
    reason: str
    items: list


def _window(clock, quiet, items):
    """(seconds to wait for the next item, whether its expiry means "quiet"). Raises once the bound passed."""
    left = clock.left()
    if left == 0:
        raise clock.timeout(_received(items))
    silent = quiet is not None and (left is None or quiet <= left)
    return (quiet if silent else left), silent


def _received(items):
    return f"{len(items)} received" + (f", last {items[-1]!r:.200}" if items else "")


def wait_for_stream(receive, bound, what, *, until=None, quiet=None, ended=()):
    """Receive until until(items) is truthy, the stream ends, or quiet seconds pass with nothing received;
    returns StreamResult. The bound passing first raises WaitTimeout.

    receive is a blocking zero-argument callable giving the next item, or an iterable. The stream ends on b"",
    StopIteration, EOFError or an exception in ended; any other exception propagates.

    receive runs on a helper thread, so it is bounded even if it blocks. After "quiet" or WaitTimeout one call
    may still be blocked: close the source, and do not read it again."""
    clock, items = _Clock(bound, what), []
    if not callable(receive):
        receive = iter(receive).__next__
    asks, inbox = queue.SimpleQueue(), queue.SimpleQueue()

    def reader():
        while asks.get():
            try:
                inbox.put((receive(), None))
            except BaseException as e:  # handed to the waiting thread
                inbox.put((None, e))

    threading.Thread(target=reader, daemon=True, name="waiter-stream").start()
    try:
        while True:
            seconds, silent = _window(clock, quiet, items)
            asks.put(True)
            try:
                item, error = inbox.get(timeout=seconds)
            except queue.Empty:
                if silent:
                    return StreamResult("quiet", items)
                raise clock.timeout(_received(items)) from None
            if isinstance(error, (StopIteration, EOFError, *ended)) or (error is None and item == b""):
                return StreamResult("ended", items)
            if error is not None:
                raise error
            items.append(item)
            if until is not None and until(items):
                return StreamResult("matched", items)
    finally:
        asks.put(False)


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


class WaitSystemError(WaitError):
    """An OS call failed (permission, missing directory, bad fd). The OSError is __cause__."""


class WaitUnsupported(WaitError, NotImplementedError):
    """No event source on this platform. Never retried, never turned into a sleep."""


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


@contextlib.contextmanager
def _os_errors(what):
    """Raw OS errors and NotImplementedError leave as WaitError subclasses; our own errors pass through."""
    try:
        yield
    except WaitError:
        raise  # WaitTimeout is also a TimeoutError (an OSError): never re-wrap it
    except NotImplementedError as e:
        raise WaitUnsupported(f"{what}: {e}") from e
    except OSError as e:
        raise WaitSystemError(f"{what}: {e!r}") from e


def _exit(pid, clock):
    if not _platform.exit_wait(pid, clock.left()):
        raise clock.timeout(f"pid {pid} still running")


def wait_for_exit(proc, bound, what):
    """Wait for a Popen to exit; it is reaped and its returncode returned."""
    clock = _Clock(bound, what)
    with _os_errors(what):
        if proc.poll() is None:
            _exit(proc.pid, clock)
        return proc.wait()


def wait_for_pid_exit(pid, bound, what):
    """Wait for any pid to exit. Returns None: the status of a process that is not our child is unknown.
    A pid that is our own child is not reaped here (use wait_for_exit with its Popen)."""
    clock = _Clock(bound, what)
    with _os_errors(what):
        _exit(int(pid), clock)


def wait_for_ready(reader, bound, what):
    """Return when the reader yields a READY=1 line (pipe protocol: the process prints READY=1, as in the
    Rust twin; not the sd_notify datagram). Pass an unread pipe and do not read it afterwards: this reads the
    raw fd in chunks, so output after READY=1 is consumed, and bytes the caller's own buffer holds are not seen.
    A final READY=1 with no newline before end of stream counts."""
    clock, buf, last = _Clock(bound, what), b"", "no output"
    with _os_errors(what), selectors.DefaultSelector() as sel:
        fd = reader.fileno()
        sel.register(fd, selectors.EVENT_READ)
        while True:
            if not sel.select(clock.left()):
                raise clock.timeout(last)
            data = os.read(fd, 4096)
            *lines, buf = (buf + data).split(b"\n")
            if not data:
                lines.append(buf)  # the unterminated final line
            for line in lines:
                last = line.decode(errors="replace").strip() or last
                if last == "READY=1":
                    return
            if not data:
                raise WaitClosed(what, last)


def wait_for_condition(check, bound, what, interval, retry_on=(OSError, AssertionError)):
    """The only polling helper. A truthy check() ends the wait and is returned. check() is re-run every
    interval (seconds, required, fixed). An exception in retry_on is the last state and is retried until the
    bound; any other exception propagates at once."""
    clock, last = _Clock(bound, what), "check not yet true"
    while True:
        try:
            result = check()
            if result:
                return result
            last = f"check returned {result!r}"
        except retry_on as e:
            last = repr(e)
        left = clock.left()
        if left == 0:
            raise clock.timeout(last)
        _pause(interval if left is None else min(interval, left))


def _connect(addr, deadline):
    with socket.create_connection(addr, timeout=min(1.0, max(deadline - time.monotonic(), 0.001))):
        return True


def wait_for_port(addr, bound, what):
    """addr is (host, port). A refused connect has no event, so this polls every 50 ms; each connect is
    clamped to the time left."""
    deadline = time.monotonic() + bound
    return wait_for_condition(lambda: _connect(addr, deadline), bound, what, 0.05)


def wait_for_file(path, bound, what):
    """Return when path exists, woken by a kqueue watch on its directory."""
    clock, path = _Clock(bound, what), os.fspath(path)
    with _os_errors(what):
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
