"""asyncio variants for async test code. Same bounds, same WaitTimeout; they never block the loop."""
import asyncio
import inspect

from ._core import _Clock


async def wait_for_condition(check, bound, what, interval=None):
    """check may be a plain or async callable. Truthy ends the wait; a raise is the last state."""
    clock, step, last = _Clock(bound, what), interval or 0.05, "check not yet true"
    while True:
        try:
            result = check()
            if inspect.isawaitable(result):
                result = await result
            if result:
                return result
            last = f"check returned {result!r}"
        except Exception as e:
            last = repr(e)
        left = clock.left()
        if left == 0:
            raise clock.timeout(last)
        await asyncio.sleep(step if left is None else min(step, left))
        if interval is None:
            step = min(step * 2, 1.0)


async def wait_for_port(addr, bound, what):
    """addr is (host, port); retries until a connect succeeds."""
    async def connect():
        _, w = await asyncio.wait_for(asyncio.open_connection(*addr), 1)
        w.close()
        await w.wait_closed()
        return True
    return await wait_for_condition(connect, bound, what)
