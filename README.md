# waiter

Waits that end on an event, not a clock. A Rust crate (Python twin later) that
blocks on the operating system event queue (kqueue on macOS) and returns the
moment a process exits, a signal arrives or a child says it is ready.

## Names

The bare name `waiter` is taken on PyPI and crates.io, so the packages are published as `event-waiter` (crate, `crates/waiter`) and `event-waiter-cli` (`crates/waiter-cli`); the Python distribution is `event-waiter` too. The library name stays `waiter` (`use waiter::...`, `import waiter`) and the binary is `waiter`, so call sites do not change. Depend on it as `event-waiter = { git = "...", tag = "..." }`.

## The one rule

Wait on a signal, never a sleep. A deadline is a bound on the wait, not the
wait itself: a healthy run returns as soon as the event fires, and a breach
fails with an error naming what was waited for and for how long.

## Features

| Feature | Default | Gives | Platforms |
|---|---|---|---|
| `process` | yes | `wait_for_exit`, `SignalWatch`, `wait_for_signal`, `Waiter`, `aio::wait_for_exit` | macOS |
| `tokio` | no | `waiter::aio` | macOS, Linux |

Without any feature you get `wait_for_ready`, `wait_for_stream`, `wait_for_port`, `wait_for_file`,
`wait_for_condition` and `wait_for_duration`, on macOS and Linux. To use them on Linux set
`default-features = false`.

## API

| Item | Returns when |
|---|---|
| `wait_for_exit(&mut Child, bound, what) -> Result<ExitStatus, WaitError>` | the child exits (kqueue `EVFILT_PROC`) |
| `SignalWatch::new(&[sig])` then `.wait(bound, what) -> Result<i32, WaitError>` | one of the signals arrives (kqueue `EVFILT_SIGNAL`); register first, then act |
| `wait_for_signal(&[sig], bound, what) -> Result<i32, WaitError>` | one-shot `SignalWatch` |
| `wait_for_ready(&mut reader, bound, what) -> Result<(), WaitError>` | the reader yields a `READY=1` line (sd_notify style) |
| `wait_for_stream(&mut reader, bound, quiet, until, what) -> Result<(StreamEnd, Vec<u8>), WaitError>` | `until(received)` holds (`Matched`), end of stream (`Ended`), or `quiet` passes with nothing received (`Quiet`) |

| `Waiter::new()` then `exit(pid)`, `signal(sig)`, `ready(fd)`, `until(bound, what) -> Fired` | the first registered source fires |
| `wait_for_port(addr, bound, what)` | a TCP connect succeeds (retries every 50 ms: a refused connect has no event) |
| `wait_for_file(path, bound, what)` | the file exists (kqueue watch on its directory via `notify`) |
| `wait_for_condition(check, bound, interval, what)` | last resort: `check` returns Ok, polled every `interval` (named in the error) |
| `wait_for_duration(d, reason)` | only where time is the condition; empty reason is an error |

`WaitError` is `TimedOut { what, bound, elapsed, last }`, `Closed { what, last }`
(reader ended before READY=1), `InvalidArgument` or `Io`. The `process` feature is not supported on Linux yet: the build
fails with a clear error rather than falling back to sleeping.

Design: [docs/DESIGN.md](docs/DESIGN.md).

## Async (tokio)

Enable the `tokio` feature (`event-waiter = { ..., features = ["tokio"] }`) for `waiter::aio`:
`wait_for_stream` (any `AsyncRead`), `wait_for_port`, `wait_for_condition` (async closure, required `interval`; every `Err(state)` is retried until the bound),
`wait_for_exit` (`process` feature, on `tokio::process::Child`; a timeout leaves the child running) and `wait_for_file` (directory watch, no polling).
Each takes a bound and fails with `WaitError::TimedOut`. They use tokio's timer, never a thread sleep, so they do not block the runtime and
`#[tokio::test(start_paused = true)]` fires a timeout without wall time. For waits inside one process use tokio's own `Notify`/`watch`.

## Streams (Python)

`wait_for_stream(receive, bound, what, *, until=None, quiet=None, ended=())` returns `StreamResult(reason, items)`, with `reason` one of `"matched"`, `"ended"`, `"quiet"`. `receive` is a zero-argument callable (`lambda: sock.recv(65536)`, `ws.recv`) or an iterable; `waiter.aio.wait_for_stream` takes async ones. The stream ends on `b""`, end of iteration, `EOFError` or an exception listed in `ended` (e.g. the websocket library's closed error). The sync form calls `receive` on a helper thread, so after `"quiet"` or a timeout close the source.

## The `waiter` command (crates/waiter-cli)

For scripts and other languages. `waiter wait port ADDR | file PATH | pid PID |
ready [--fd N]`, each with `--timeout DUR` and `--what TEXT`. Exit code: 0 done,
124 timed out, 1 failed, 2 usage. See `waiter --help`. waiter only waits; it
never spawns or kills anything.

## Process-tree ownership

Not part of this repo: see https://github.com/JMacLulich/tree-owner (the `tree-owner` crate and command, built on `process-wrap`; it depends on `waiter`).
