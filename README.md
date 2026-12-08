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

## The `waiter` command

Scripts and other languages (Python, shell) use the `waiter` binary
(`crates/waiter-cli`) instead of a library twin. It is the one owner of process
groups: `waiter run [--timeout DUR] [--grace DUR] -- CMD ARGS...` runs CMD as a
group leader and kills the whole group on the deadline, on SIGTERM/SIGINT/SIGHUP,
when the leader exits (stragglers), and when the starter dies even by SIGKILL
(kqueue watch on the parent; `--parent-pipe FD` is the portable alternative).
Exit code: the child code, 128+N for signals, 124 on timeout.
Also `waiter kill-group PGID` and `waiter wait port|file|pid|ready`. See `waiter --help`.

Known limit: a child that calls `setsid` (or `setpgid`) leaves the group and is
not killed. waiter does not sweep for such escapees. One owner per tree: the outermost `waiter run` creates the process group and exports
`WAITER_PGID=<pgid>` to its child. A nested `waiter run` that sees `WAITER_PGID`
equal to its own pgid does not create a group; it runs its command in the same
group and keeps its own deadline and exit handling for that command only (its
timeout TERMs then KILLs its direct child pid, never the group). Killing the
outermost starter therefore kills every level, with no timing dependence.
`--foreground` hands the terminal to the child group for interactive TUIs and
takes it back on exit (not if waiter is SIGKILLed).
