# Waiter: waits that end on an event, not a clock

Status: approved 2026-12-08; moved into this repo 2026-12-09. The Rust crate and CLI
are implemented; the Python twin is in review (JMacLulich/waiter#1, #2); process-tree
ownership lives in its own repo, JMacLulich/tree-owner.
Owner rule: deploy directives D7 "Time-boxes" and deploy-audit PE-4
(deploy time-boxes) (system-playbooks v1.7.523).

## Problem

A fixed sleep costs its full length on every healthy run and still flakes on a
slow one. A hand-written poll loop re-checks at a guessed interval. Rigby has
21 sleeps in 15 Rust files (most in `rigby-worktrees` compose supervision and
`rigby-control-plane`) and 103 `time.sleep` calls in 43 Python files under
`lib/` and `tests/`. Neuma and lullafi have their own.

## The model

One `Waiter` per wait. It registers one or more **sources** with the operating
system's event queue (kqueue on macOS, epoll on Linux) and blocks once. It
returns as soon as the first source fires, or fails at the deadline. Nothing
sleeps and nothing re-checks, except the one source that has no OS event
(`condition`, below).

| Source | Fires when | macOS | Linux |
|---|---|---|---|
| `exit(pid)` | the process exits; returns its status | kqueue `EVFILT_PROC` / `NOTE_EXIT` | `pidfd_open` fd readable, then `waitid` |
| `signal(sig)` | SIGTERM, SIGINT, SIGHUP or SIGCHLD arrives | kqueue `EVFILT_SIGNAL` | `signalfd` or a `signal-hook` self-pipe |
| `ready(pipe)` | a process we started prints a `READY=1` line | pipe readable | same |
| `line(pipe, pattern)` | a third-party process prints its ready line | pipe readable | same |
| `port(addr)` | a TCP connect succeeds | non-blocking connect, writable event | same |
| `file(path)` | the file is created or changed | kqueue `EVFILT_VNODE` (via `notify`) | inotify (via `notify`) |
| `condition(fn)` | a check returns true (HTTP 200, a row exists) | re-check at the caller's fixed interval | same |
| deadline | the bound passes | the same blocking call's timeout | same |

`condition` is the only polling source. It exists for things no OS event
covers. When we own the producer, the fix is for the producer to send
`READY=1`, not to poll.

## Readiness protocol

`READY=1` is a line on a pipe, in both twins (Rust `lib.rs`, Python `wait_for_ready`): the
process we started prints `READY=1` on a pipe we read (optionally after other lines). It is
not systemd's `sd_notify` datagram on `NOTIFY_SOCKET`, so third-party tools that speak real
`sd_notify` do not work with it. Every server we own (Rigby daemons, test fakes, the neuma
test stack) prints it. A process we don't own uses `line(pipe, pattern)` on the ready line
it already prints. The Python helper reads the raw fd: pass an unread pipe and do not read
it afterwards. A datagram socket is possible later; it is not implemented.

## API (Rust crate `event-waiter`, library name `waiter`)

The bare name `waiter` is taken on PyPI and crates.io. Cargo packages are `event-waiter` and `event-waiter-cli`, the Python distribution is `event-waiter`; the lib name (`use waiter::`), the Python import (`import waiter`) and the binary (`waiter`) keep the short name.

```rust
let mut w = Waiter::new()?;
let server = w.exit(child.id())?;
let ready = w.ready(&notify_socket)?;
let stop = w.signal(Signal::Term)?;
match w.until(bound, "neuma api ready")? {
    Fired { source, .. } if source == ready => { /* serve */ }
    Fired { source, detail } if source == server => bail!("api exited {detail} before READY"),
    Fired { source, .. } if source == stop => return Ok(()),
}
```

Helpers cover the common shapes. Each takes the bound and a `what` string.

- `wait_for_exit(child, bound, what) -> ExitStatus` (Python: takes a `Popen`; `wait_for_pid_exit(pid, ...)` is the bare-pid form and returns `None`)
- `wait_for_ready(child, bound, what)`: READY=1, or fails at once if the child
  exits first
- `wait_for_stream(reader, bound, quiet, until, what)`: predicate over the data received, end of stream, or a quiet window with nothing received (Python: `wait_for_stream(receive, bound, what, until=, quiet=, ended=)`, over a callable or iterable)
- `wait_for_port(addr, owner, bound, what)`
- `wait_for_file(path, bound, what)`
- `wait_for_condition(check, bound, what, interval)`: `interval` is required and fixed, in both twins. Python retries only `retry_on=(OSError, AssertionError)`; any other exception from the check raises at once
- `wait_for_duration(d, reason)`: only where time is the condition (canary or
  soak window, provider `Retry-After`, rate-limit spacing, a test of timeout
  behaviour). The reason is required and goes to the timing log.

Rigby is synchronous Rust, so the default API is blocking and adds no async
runtime. Neuma's Rust crates run on tokio, where a blocking wait would stall a
runtime thread, so a `tokio` feature gives the same sources, helpers, READY=1
protocol and `WaitTimeout` error as `async fn`s, built on tokio's own
`process::Child::wait`, `signal::unix`, `net::UnixDatagram` and
`time::timeout`. One contract, two front ends; the tests run against both.

## Process-tree ownership (not in this repo)

waiter only waits; it never spawns or kills anything. Owning a process tree (spawn
in its own process group, kill the whole tree on deadline, signal or parent death)
is the separate `tree-owner` crate and command, built on `process-wrap`, in
https://github.com/JMacLulich/tree-owner. It depends on `waiter` through a git
dependency pinned to a tag and uses it for every wait.

## Async (tokio) feature

Cargo feature `tokio` adds `waiter::aio`, the async twin of port, condition, exit and file waits. Same bounds and `WaitError::TimedOut`.
Exit uses `child.wait()` under `tokio::time::timeout` (tokio reaps via its own signal driver, not kqueue). File waits reuse the `notify` watch and wake a `tokio::sync::Notify`.
All timers are tokio's, so paused-clock tests work and the runtime is never blocked. Off by default; the sync API is unchanged.

## Failure semantics

- The bound comes from a measured pass (D7), never a round number.
- At the deadline, the wait fails closed with `WaitTimeout { what, bound,
  elapsed, last }`. `last` is the last observed state: the process alive or its
  exit status, the last line seen, the last HTTP status.
- Nobody retries with a longer bound. A breach is a finding.
- Every top-level wait in a CLI also registers `signal(SIGINT)` and
  `signal(SIGTERM)`, so Ctrl-C ends the wait cleanly and the child is reaped.

## Dependencies

| Crate | Use | Why |
|---|---|---|
| `polling` | the kqueue/epoll queue; process and signal filters on kqueue | maintained by smol-rs; one portable event queue |
| `rustix` | `pidfd_open` on Linux | already the layer under `polling` |
| `notify` | file events | standard cross-platform file watcher |

Not `wait-timeout`: it installs a process-wide SIGCHLD handler with global
state, which clashes with our own signal handling. Before adding each crate we
check its licence, last release and maintainers.

## Python twin

In review as JMacLulich/waiter#1 and #2. Same sources and helper names, standard library only:

- the queue: `selectors.DefaultSelector` (kqueue or epoll)
- process exit: `select.kqueue` with `KQ_FILTER_PROC` / `KQ_NOTE_EXIT` on macOS,
  `os.pidfd_open` on Linux
- signals: `signal.set_wakeup_fd`
- READY=1: a line on a pipe (as in the Rust twin)

Playwright tests need no wrapper. They use web-first assertions,
`expect.poll` and `waitForResponse`, never `waitForTimeout`.

## Keeping it that way

One check in `./run lint` flags `std::thread::sleep`, `time.sleep`,
`sleep <n>` in shell, and `waitForTimeout` anywhere outside `waiter` and
its Python twin. `wait_for_duration` without a reason fails the same check.

## Testing the waiter

The tests use real processes, sockets, signals and files, with no mocks:

- a child that sends READY=1 after 200 ms returns in about 200 ms;
- a child that exits before READY fails at once, not at the deadline;
- the deadline error names what, bound, elapsed and last state;
- SIGTERM to the waiting process ends the wait and reaps the child.

There is no backoff schedule: `condition` polls at the caller's fixed interval, so there is no fake-clock test.

## Rollout

Each step is one PR of 150 lines or fewer.

1. The `waiter` repo and crate on macOS: exit, signal, ready, deadline, with
   tests and the Linux compile-time stub.
2. port, file, condition and duration.
3. The `tokio` feature, against the same tests.
4. The Python twin.
5. Rigby adopts it: move its sleeps one area per PR, compose supervision
   first; report the seconds saved per suite run from the timing log. The lint
   check runs warn-only, then fails the build once none are left.
6. Neuma and lullafi adopt it through their deploy-audit PE-4 units; neuma's
   67 Rust and 54 Python sleeps first.
7. The Linux platform module, tested in a container on pathfinder.

## Where it lives (decided)

This repo, `JMacLulich/waiter` (this document is `docs/DESIGN.md`), holding the Rust crate (`crates/waiter`) and the
Python package (`python/waiter`) under one version tag (Rust `v0.1.0` exists). Process-tree
ownership is not here: it is `JMacLulich/tree-owner`. Rigby, neuma and
lullafi each depend on a pinned tag: a Cargo git dependency, and a `uv` git
dependency for Python.

Why not the Rigby workspace: neuma and lullafi are products and Rigby is the
tooling that builds them. A product depending on Rigby's workspace would tie
its builds to Rigby's release cadence and pull Rigby's internal crates into its
dependency tree. Why not system-playbooks: it ships rules and skills, not
libraries. Current scale: Rigby has 21 Rust and 103 Python sleeps; neuma 67
Rust (48 files), 54 Python (32 files) and 3 Playwright `waitForTimeout`;
lullafi none found by the same search.

Each consumer's `deny.toml` must allow the git source, and the repo carries its
own licence file.

## Platforms (decided)

macOS first: all three hosts are macOS. Linux comes later, so the code is
split from day one:

- `platform/macos.rs`: kqueue process, signal and file filters.
- `platform/linux.rs`: pidfd for process exit, signalfd for signals, inotify
  for files, all on the same `polling` epoll queue. Until it is written, a
  Linux build fails at compile time with a clear "not yet supported" error,
  never a silent fallback to sleeping.
- Everything above the platform module (sources, helpers, READY=1, deadline,
  errors) is shared, and so are the tests.
- When the Linux module lands, the same tests run in a Linux container on
  pathfinder.

Since 0.4.1 only the `process` feature (default) needs the platform module: without it the
condition, duration, port, file, ready and stream waits build on Linux.

The Python twin follows the same split: `select.kqueue` on macOS,
`os.pidfd_open` and `signal.set_wakeup_fd` on Linux.
