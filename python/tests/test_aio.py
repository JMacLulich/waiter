import asyncio
import time

import pytest

from waiter import WaitTimeout
from waiter.aio import wait_for_condition, wait_for_port


async def test_condition_sync_and_async_checks():
    n = []
    assert await wait_for_condition(lambda: n.append(1) or len(n) >= 3, 5, "sync", interval=0.05)
    async def ok():
        return "yes"
    assert await wait_for_condition(ok, 5, "async") == "yes"


async def test_condition_timeout_error_shape():
    t = time.monotonic()
    with pytest.raises(WaitTimeout) as e:
        await wait_for_condition(lambda: False, 0.3, "never", interval=0.05)
    err = e.value
    assert (err.what, err.bound) == ("never", 0.3) and 0.3 <= err.elapsed < 1 and "False" in err.last
    assert time.monotonic() - t < 1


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
    assert 0.25 < time.monotonic() - t < 1.5
    s.close()


async def test_port_timeout_reports_refused():
    s = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port = s.sockets[0].getsockname()[1]
    s.close(); await s.wait_closed()
    with pytest.raises(WaitTimeout) as e:
        await wait_for_port(("127.0.0.1", port), 0.2, "closed")
    assert "ConnectionRefusedError" in e.value.last
