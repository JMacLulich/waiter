import asyncio
import sys
import threading
import time

import pytest

from waiter import InvalidArgument, WaitTimeout
from waiter.aio import wait_for_condition, wait_for_duration, wait_for_exit, wait_for_port, wait_for_stream


async def test_condition_sync_and_async_checks():
    n = []
    assert await wait_for_condition(lambda: n.append(1) or len(n) >= 3, 5, "sync", interval=0.05)
    async def ok():
        return "yes"
    assert await wait_for_condition(ok, 5, "async", interval=0.05) == "yes"


async def test_condition_timeout_error_shape():
    t = time.monotonic()
    with pytest.raises(WaitTimeout) as e:
        await wait_for_condition(lambda: False, 0.3, "never", interval=0.05)
    err = e.value
    assert (err.what, err.bound) == ("never", 0.3) and 0.3 <= err.elapsed < 5 and "False" in err.last
    assert time.monotonic() - t < 5


async def test_condition_does_not_block_the_loop():
    ticks = []
    async def ticker():
        for _ in range(5):
            ticks.append(1)
            await asyncio.sleep(0.02)
    task = asyncio.create_task(ticker())
    with pytest.raises(WaitTimeout):
        await wait_for_condition(lambda: False, 0.2, "x", interval=0.05)
    await task
    assert len(ticks) == 5


async def test_port_opens_late():
    s = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0, start_serving=False)
    port = s.sockets[0].getsockname()[1]
    asyncio.get_running_loop().call_later(0.3, lambda: asyncio.ensure_future(s.start_serving()))
    t = time.monotonic()
    assert await wait_for_port(("127.0.0.1", port), 10, "port")
    assert 0.25 < time.monotonic() - t < 5
    s.close()


async def test_port_timeout_reports_refused():
    s = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port = s.sockets[0].getsockname()[1]
    s.close(); await s.wait_closed()
    with pytest.raises(WaitTimeout) as e:
        await wait_for_port(("127.0.0.1", port), 0.2, "closed")
    assert "ConnectionRefusedError" in e.value.last


async def test_hung_async_check_is_cut_off_at_the_bound():
    async def hang():
        await asyncio.sleep(60)
    t = time.monotonic()
    with pytest.raises(WaitTimeout) as e:
        await wait_for_condition(hang, 0.3, "hung", interval=0.05)
    assert 0.3 <= e.value.elapsed < 5 and time.monotonic() - t < 5


async def test_non_retryable_error_raises_at_once():
    async def bad():
        raise NameError("typo")
    with pytest.raises(NameError):
        await wait_for_condition(bad, 30, "c", interval=0.05)


async def test_plain_check_runs_in_a_thread():
    seen = []
    def check():
        seen.append(threading.get_ident())
        return True
    await wait_for_condition(check, 5, "c", interval=0.05)
    assert seen[0] != threading.get_ident()


async def test_port_connect_success_survives_an_immediate_close():
    s = await asyncio.start_server(lambda r, w: w.transport.abort(), "127.0.0.1", 0)
    port = s.sockets[0].getsockname()[1]
    try:
        assert await wait_for_port(("127.0.0.1", port), 5, "port")
    finally:
        s.close()


async def test_exit_returns_code_and_times_out():
    p = await asyncio.create_subprocess_exec(sys.executable, "-c", "import time;time.sleep(.2);raise SystemExit(3)")
    assert await wait_for_exit(p, 10, "child") == 3
    q = await asyncio.create_subprocess_exec(sys.executable, "-c", "import time;time.sleep(30)")
    try:
        with pytest.raises(WaitTimeout) as e:
            await wait_for_exit(q, 0.2, "sleeper")
        assert "still running" in e.value.last
    finally:
        q.kill(); await q.wait()


async def test_duration_needs_reason():
    with pytest.raises(InvalidArgument):
        await wait_for_duration(0.01, " ")
    await wait_for_duration(0.01, "cooldown")


async def test_stream_match_quiet_and_end():
    q = asyncio.Queue()
    for item in ("a", "b"):
        q.put_nowait(item)
    assert await wait_for_stream(q.get, 10, "a", until=lambda items: "a" in items) == ("matched", ["a"])
    assert await wait_for_stream(q.get, 10, "silence", quiet=0.1) == ("quiet", ["b"])

    async def source():
        yield 1
        yield 2
    assert await wait_for_stream(source(), 10, "iterator") == ("ended", [1, 2])
    reader = asyncio.StreamReader()
    reader.feed_data(b"bye")
    reader.feed_eof()
    assert await wait_for_stream(lambda: reader.read(65536), 10, "eof") == ("ended", [b"bye"])


async def test_stream_timeout_and_errors():
    with pytest.raises(WaitTimeout) as e:
        await wait_for_stream(asyncio.Queue().get, 0.2, "silent", quiet=5)
    assert "0 received" in e.value.last

    async def reset():
        raise ConnectionResetError("reset")
    with pytest.raises(ConnectionResetError):
        await wait_for_stream(reset, 5, "reset")
    assert await wait_for_stream(reset, 5, "reset", ended=(ConnectionResetError,)) == ("ended", [])
