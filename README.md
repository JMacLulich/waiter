# waiter

Waits that end on an event, not a clock. A Rust crate (Python twin later) that
blocks on the operating system event queue (kqueue on macOS) and returns the
moment a process exits, a signal arrives or a child says it is ready.

## The one rule

Wait on a signal, never a sleep. A deadline is a bound on the wait, not the
wait itself: a healthy run returns as soon as the event fires, and a breach
fails with an error naming what was waited for and for how long.

## API (macOS)

| Item | Returns when |
|---|---|
| `wait_for_exit(&mut Child, bound, what) -> Result<ExitStatus, WaitError>` | the child exits (kqueue `EVFILT_PROC`) |
| `SignalWatch::new(&[sig])` then `.wait(bound, what) -> Result<i32, WaitError>` | one of the signals arrives (kqueue `EVFILT_SIGNAL`); register first, then act |
| `wait_for_signal(&[sig], bound, what) -> Result<i32, WaitError>` | one-shot `SignalWatch` |
| `wait_for_ready(&mut reader, bound, what) -> Result<(), WaitError>` | the reader yields a `READY=1` line (sd_notify style) |

| `Waiter::new()` then `exit(pid)`, `signal(sig)`, `ready(fd)`, `until(bound, what) -> Fired` | the first registered source fires |
| `spawn_group(cmd) -> GroupChild`, `.wait(bound, what)`, `.wait_with(&mut Waiter, ..)` | the leader exits; on the bound, SIGTERM/SIGINT or drop the whole process group is TERMed, KILLed and reaped |
| `wait_for_port(addr, bound, what)` | a TCP connect succeeds (retries every 50 ms: a refused connect has no event) |
| `wait_for_file(path, bound, what)` | the file exists (kqueue watch on its directory via `notify`) |
| `wait_for_condition(check, bound, interval, what)` | last resort: `check` returns Ok, polled every `interval` (named in the error) |
| `wait_for_duration(d, reason)` | only where time is the condition; empty reason is an error |

`WaitError` is `TimedOut { what, bound, elapsed, last }`, `Closed { what, last }`
(reader ended before READY=1) or `Io`. Linux is not supported yet: the build
fails with a clear error rather than falling back to sleeping.

Design: see the Rigby repo, `docs/design/WAITER.md`.
