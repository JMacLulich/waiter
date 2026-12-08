"""asyncio variants for async test code. Same bounds, same WaitTimeout, same retry_on rule as the sync
helpers. The bound is enforced on every check, even one that hangs.

A plain (non-async) check runs through asyncio.to_thread, so a blocking check cannot stall the loop. If the
bound passes while such a check is running, the wait raises WaitTimeout at once, but the thread itself cannot
be cancelled and runs on until the check returns."""
import asyncio
import contextlib
import inspect

from ._core import InvalidArgument, _Clock


async def _run(check):
    result = check() if inspect.iscoroutinefunction(check) else await asyncio.to_thread(check)
    return await result if inspect.isawaitable(result) else result


async def wait_for_condition(check, bound, what, interval, retry_on=(OSError, AssertionError)):
    """check may be a plain or async callable. Truthy ends the wait and is returned. An exception in
    retry_on is the last state and is retried; any other exception propagates at once."""
    clock, last = _Clock(bound, what), "check not yet true"
    while True:
        try:
            async with asyncio.timeout(clock.left()) as scope:
                result = await _run(check)
            if result:
                return result
            last = f"check returned {result!r}"
        except Exception as e:
            if scope.expired():
                raise clock.timeout(last) from None
            if not isinstance(e, retry_on):
                raise
            last = repr(e)
        left = clock.left()
        if left == 0:
            raise clock.timeout(last)
        await asyncio.sleep(interval if left is None else min(interval, left))


async def wait_for_port(addr, bound, what):
    """addr is (host, port); polls every 50 ms until a connect succeeds. The connect is the result: closing
    the connection afterwards can fail without changing it."""
    async def connect():
        _, w = await asyncio.wait_for(asyncio.open_connection(*addr), 1)
        try:
            return True
        finally:
            w.close()
            with contextlib.suppress(Exception):
                await w.wait_closed()
    return await wait_for_condition(connect, bound, what, 0.05)


async def wait_for_exit(proc, bound, what):
    """Wait for an asyncio.subprocess.Process to exit; returns its returncode."""
    clock = _Clock(bound, what)
    try:
        return await asyncio.wait_for(proc.wait(), clock.left())
    except TimeoutError:
        raise clock.timeout(f"pid {proc.pid} still running") from None


async def wait_for_duration(d, reason):
    """Only where time itself is the condition; an empty reason is an error."""
    if not reason or not reason.strip():
        raise InvalidArgument("wait_for_duration needs a non-empty reason")
    await asyncio.sleep(d)
