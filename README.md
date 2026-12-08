# waiter

Waits that end on an event, not a clock. A Rust crate (Python twin later) that
blocks on the operating system event queue (kqueue on macOS) and returns the
moment a process exits, a signal arrives or a child says it is ready.

## The one rule

Wait on a signal, never a sleep. A deadline is a bound on the wait, not the
wait itself: a healthy run returns as soon as the event fires, and a breach
fails with an error naming what was waited for and for how long.

## API (step 1, macOS)

| Item | Returns when |
|---|---|
| `wait_for_exit(&mut Child, bound, what) -> Result<ExitStatus, WaitError>` | the child exits (kqueue `EVFILT_PROC`) |
| `SignalWatch::new(&[sig])` then `.wait(bound, what) -> Result<i32, WaitError>` | one of the signals arrives (kqueue `EVFILT_SIGNAL`); register first, then act |
| `wait_for_signal(&[sig], bound, what) -> Result<i32, WaitError>` | one-shot `SignalWatch` |
| `wait_for_ready(&mut reader, bound, what) -> Result<(), WaitError>` | the reader yields a `READY=1` line (sd_notify style) |

`WaitError` is `TimedOut { what, bound, elapsed, last }`, `Closed { what, last }`
(reader ended before READY=1) or `Io`. Linux is not supported yet: the build
fails with a clear error rather than falling back to sleeping.

Design: see the Rigby repo, `docs/design/WAITER.md`.
