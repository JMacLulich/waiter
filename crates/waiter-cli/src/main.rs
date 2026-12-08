//! The `waiter` command: the one owner of process groups for scripts and other languages.
use std::fs::File;
use std::os::fd::{AsFd, FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Command, ExitCode};
use std::time::Duration;
use waiter::{
    spawn_group, spawn_member, wait_for_file, wait_for_port, wait_for_ready, WaitError, Waiter,
};

const HELP: &str = "waiter: waits that end on an event, and process-group ownership

USAGE
  waiter run [--timeout DUR] [--grace DUR] [--what TEXT] [--parent-pipe FD] -- CMD ARGS...
      Run CMD as the leader of its own process group; stdio passes straight through.
      The whole group is killed (TERM, then KILL after --grace) on: the deadline,
      SIGTERM/SIGINT/SIGHUP to waiter, the starter dying (even by SIGKILL), EOF on
      --parent-pipe FD, and the leader exiting (stragglers are killed).
      Exit code: the child code, 128+N if killed by signal N, 124 on timeout,
      128+N if waiter got signal N, 129 if the starter died, 125 waiter failure,
      126/127 cannot run CMD.
      --foreground: when stdin is a tty, the child group gets the terminal foreground
      (for interactive TUIs) and waiter takes it back when the group is gone.
  waiter kill-group PGID [--grace DUR]
      TERM the group, wait up to --grace for its leader to exit, then KILL the group.
  waiter wait port ADDR [--timeout DUR] [--what TEXT]   TCP connect to ADDR succeeds
  waiter wait file PATH [--timeout DUR] [--what TEXT]   PATH exists
  waiter wait pid PID   [--timeout DUR] [--what TEXT]   process PID exits
  waiter wait ready [--fd N] [--timeout DUR] [--what TEXT]
                                                        a READY=1 line arrives on fd N (default 0)
  Exit code of wait: 0 done, 124 timed out, 1 failed, 2 usage.

DUR is a number with a unit: 500ms, 30s, 2m, 1h (a bare number is seconds).
Defaults: --grace 2s; no --timeout means a 10 year bound (the wait still ends on its event).
";

const FOREVER: Duration = Duration::from_secs(10 * 365 * 86400);

#[derive(Default)]
struct Flags {
    timeout: Option<Duration>,
    grace: Option<Duration>,
    what: Option<String>,
    parent_pipe: Option<i32>,
    fd: Option<i32>,
    foreground: bool,
}

fn parse_dur(s: &str) -> Result<Duration, String> {
    let (num, unit) = match s.find(|c: char| c.is_ascii_alphabetic()) {
        Some(i) => s.split_at(i),
        None => (s, "s"),
    };
    let n: f64 = num.parse().map_err(|_| format!("bad duration {s:?}"))?;
    let secs = match unit {
        "ms" => n / 1000.0,
        "s" => n,
        "m" => n * 60.0,
        "h" => n * 3600.0,
        _ => return Err(format!("bad duration unit in {s:?}")),
    };
    Ok(Duration::from_secs_f64(secs))
}

/// Flags may appear anywhere before `--`; the rest after `--` is returned verbatim.
fn parse(args: &[String]) -> Result<(Flags, Vec<String>, Vec<String>), String> {
    let (mut f, mut pos, mut it) = (Flags::default(), Vec::new(), args.iter());
    while let Some(a) = it.next() {
        if a == "--" {
            return Ok((f, pos, it.cloned().collect()));
        }
        if !a.starts_with("--") {
            pos.push(a.clone());
            continue;
        }
        let mut val = || it.next().cloned().ok_or(format!("{a} needs a value"));
        match a.as_str() {
            "--timeout" => f.timeout = Some(parse_dur(&val()?)?),
            "--grace" => f.grace = Some(parse_dur(&val()?)?),
            "--what" => f.what = Some(val()?),
            "--parent-pipe" => f.parent_pipe = Some(val()?.parse().map_err(|_| "bad fd")?),
            "--foreground" => f.foreground = true,
            "--fd" => f.fd = Some(val()?.parse().map_err(|_| "bad fd")?),
            _ => return Err(format!("unknown flag {a}")),
        }
    }
    Ok((f, pos, Vec::new()))
}

fn fail(msg: &str, code: u8) -> u8 {
    eprintln!("waiter: {msg}");
    code
}

fn run(f: Flags, cmd: Vec<String>) -> u8 {
    if cmd.is_empty() {
        return fail("run needs a command after --", 2);
    }
    let what = f.what.clone().unwrap_or_else(|| cmd.join(" "));
    // Everything that must kill the group is registered before the child exists.
    let parent_pipe = f.parent_pipe.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
    let ppid = unsafe { libc::getppid() };
    let setup = || -> std::io::Result<Waiter<'_>> {
        let mut w = Waiter::new()?;
        for s in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            w.signal(s)?;
        }
        if let Some(p) = &parent_pipe {
            w.ready(p.as_fd())?;
        }
        w.exit(ppid as u32)?;
        Ok(w)
    };
    let mut w = match setup() {
        Ok(w) => w,
        Err(e) => return fail(&format!("cannot watch starter: {e}"), 125),
    };
    if unsafe { libc::getppid() } != ppid {
        return fail("starter already gone", 129);
    }
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    // One owner per tree: inside an owned group (WAITER_PGID is our own pgid) we join it.
    let nested = std::env::var("WAITER_PGID")
        .ok()
        .and_then(|v| v.parse::<i32>().ok())
        == Some(unsafe { libc::getpgrp() });
    if !nested {
        // SAFETY: single-threaded child between fork and exec; exports the new group id.
        unsafe {
            c.pre_exec(|| {
                let mut buf = [0u8; 24];
                let (mut n, mut i) = (libc::getpid() as u32, 23);
                loop {
                    i -= 1;
                    buf[i] = 48 + (n % 10) as u8;
                    n /= 10;
                    if n == 0 {
                        break;
                    }
                }
                libc::setenv(c"WAITER_PGID".as_ptr(), buf[i..].as_ptr().cast(), 1);
                Ok(())
            })
        };
    }
    let fg = !nested && f.foreground && unsafe { libc::isatty(0) } == 1;
    if fg {
        // SAFETY: only async-signal-safe calls between fork and exec. The child takes the
        // terminal in its own pgid before exec, so a TUI never reads it as a background job.
        unsafe {
            c.pre_exec(|| {
                let old = libc::signal(libc::SIGTTOU, libc::SIG_IGN);
                libc::tcsetpgrp(0, libc::getpid());
                libc::signal(libc::SIGTTOU, old);
                Ok(())
            })
        };
    }
    let spawned = if nested {
        spawn_member(&mut c)
    } else {
        spawn_group(&mut c)
    };
    let g = match spawned {
        Ok(g) => g,
        Err(e) => {
            return fail(
                &format!("cannot run {}: {e}", cmd[0]),
                if e.kind() == std::io::ErrorKind::NotFound {
                    127
                } else {
                    126
                },
            )
        }
    };
    let mut g = g.with_grace(f.grace.unwrap_or(Duration::from_secs(2)));
    let result = g.wait_with(&mut w, f.timeout.unwrap_or(FOREVER), &what);
    if fg {
        // The group is dead: give the terminal back to waiter own group.
        unsafe {
            let old = libc::signal(libc::SIGTTOU, libc::SIG_IGN);
            libc::tcsetpgrp(0, libc::getpgrp());
            libc::signal(libc::SIGTTOU, old);
        }
    }
    match result {
        Ok(st) => st
            .code()
            .map(|c| c as u8)
            .unwrap_or_else(|| 128 + st.signal().unwrap_or(0) as u8),
        Err(WaitError::TimedOut { .. }) => fail(&format!("timed out: {what}"), 124),
        Err(WaitError::Interrupted { signal, .. }) => fail(
            &format!("signal {signal}: group killed"),
            128 + signal as u8,
        ),
        Err(WaitError::Aborted { detail, .. }) => fail(&format!("{detail}: group killed"), 129),
        Err(e) => fail(&e.to_string(), 125),
    }
}

fn kill_group(f: Flags, pos: Vec<String>) -> u8 {
    let Some(pgid) = pos
        .first()
        .and_then(|s| s.parse::<i32>().ok())
        .filter(|&p| p > 1)
    else {
        return fail("kill-group needs a PGID greater than 1", 2);
    };
    if pgid == unsafe { libc::getpgrp() } {
        return fail("refusing to kill waiter own process group", 2);
    }
    let grace = f.grace.unwrap_or(Duration::from_secs(2));
    let mut w = match Waiter::new().and_then(|mut w| w.exit(pgid as u32).map(|_| w)) {
        Ok(w) => w,
        Err(e) => return fail(&format!("cannot watch group leader: {e}"), 1),
    };
    if unsafe { libc::killpg(pgid, libc::SIGTERM) } != 0 {
        eprintln!("waiter: group {pgid} already gone");
        return 0;
    }
    // Leader exit or the grace ending both lead to KILL: members may outlive the leader.
    let _ = w.until(grace, "group leader after SIGTERM");
    unsafe { libc::killpg(pgid, libc::SIGKILL) };
    0
}

fn wait_cmd(f: Flags, pos: Vec<String>) -> u8 {
    let bound = f.timeout.unwrap_or(FOREVER);
    let arg = pos.get(1).cloned();
    let what = |d: String| f.what.clone().unwrap_or(d);
    let res = match (pos.first().map(String::as_str), arg) {
        (Some("port"), Some(a)) => match a.parse() {
            Ok(addr) => wait_for_port(addr, bound, &what(format!("port {a}"))),
            Err(_) => return fail("bad ADDR (want host:port as an IP, e.g. 127.0.0.1:8080)", 2),
        },
        (Some("file"), Some(a)) => wait_for_file(Path::new(&a), bound, &what(format!("file {a}"))),
        (Some("pid"), Some(a)) => match a.parse::<u32>() {
            Ok(pid) => Waiter::new()
                .and_then(|mut w| w.exit(pid).map(|_| w))
                .map_err(WaitError::from)
                .and_then(|mut w| w.until(bound, &what(format!("pid {a}"))).map(|_| ())),
            Err(_) => return fail("bad PID", 2),
        },
        (Some("ready"), None) => {
            // SAFETY: the caller names an open fd that this process owns for the wait.
            let mut file = unsafe { File::from_raw_fd(f.fd.unwrap_or(0)) };
            let r = wait_for_ready(&mut file, bound, &what("READY=1".into()));
            std::mem::forget(file);
            r
        }
        _ => {
            return fail(
                "usage: waiter wait port ADDR | file PATH | pid PID | ready [--fd N]",
                2,
            )
        }
    };
    match res {
        Ok(()) => 0,
        Err(e @ WaitError::TimedOut { .. }) => fail(&e.to_string(), 124),
        Err(e) => fail(&e.to_string(), 1),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some((sub, rest)) = args.split_first() else {
        print!("{HELP}");
        return ExitCode::from(2);
    };
    if matches!(sub.as_str(), "--help" | "-h" | "help") {
        print!("{HELP}");
        return ExitCode::SUCCESS;
    }
    let (flags, pos, tail) = match parse(rest) {
        Ok(p) => p,
        Err(m) => return ExitCode::from(fail(&m, 2)),
    };
    ExitCode::from(match sub.as_str() {
        "run" => run(flags, tail),
        "kill-group" => kill_group(flags, pos),
        "wait" => wait_cmd(flags, pos),
        other => fail(&format!("unknown command {other}; try waiter --help"), 2),
    })
}
