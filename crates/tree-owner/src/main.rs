//! The `tree-owner` command: the one owner of process groups for scripts and other languages.
use std::os::fd::{AsFd, FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, ExitCode};
use std::time::Duration;
use tree_owner::{spawn_group, spawn_member, TreeError};
use waiter::{parse_duration, WaitError, Waiter, FOREVER};

/// Exported to the child of the outermost owner; equals the group id it leads.
const PGID_ENV: &str = "TREE_PGID";

const HELP: &str = "tree-owner: process-tree ownership (waiting lives in the `waiter` command)

USAGE
  tree-owner run [--timeout DUR] [--grace DUR] [--what TEXT] [--parent-pipe FD] -- CMD ARGS...
      Run CMD as the leader of its own process group; stdio passes straight through.
      The whole group is killed (TERM, then KILL after --grace) on: the deadline,
      SIGTERM/SIGINT/SIGHUP to tree-owner, the starter dying (even by SIGKILL), EOF on
      --parent-pipe FD, and the leader exiting (stragglers are killed).
      Exit code: the child code, 128+N if killed by signal N, 124 on timeout,
      128+N if tree-owner got signal N, 129 if the starter died, 125 failure,
      126/127 cannot run CMD.
      --foreground: when stdin is a tty, the child group gets the terminal foreground
      (for interactive TUIs) and tree-owner takes it back when the group is gone.
  tree-owner kill-group PGID [--grace DUR]
      TERM the group, wait up to --grace for its leader to exit, then KILL the group.

DUR is a number with a unit: 500ms, 30s, 2m, 1h (a bare number is seconds).
Defaults: --grace 2s; no --timeout means a 10 year bound (the wait still ends on its event).
";

#[derive(Default)]
struct Flags {
    timeout: Option<Duration>,
    grace: Option<Duration>,
    what: Option<String>,
    parent_pipe: Option<i32>,
    foreground: bool,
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
            "--timeout" => f.timeout = Some(parse_duration(&val()?)?),
            "--grace" => f.grace = Some(parse_duration(&val()?)?),
            "--what" => f.what = Some(val()?),
            "--parent-pipe" => f.parent_pipe = Some(val()?.parse().map_err(|_| "bad fd")?),
            "--foreground" => f.foreground = true,
            _ => return Err(format!("unknown flag {a}")),
        }
    }
    Ok((f, pos, Vec::new()))
}

fn fail(msg: &str, code: u8) -> u8 {
    eprintln!("tree-owner: {msg}");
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
    // One owner per tree: inside an owned group (PGID_ENV is our own pgid) we join it.
    let nested = std::env::var(PGID_ENV)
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
                libc::setenv(c"TREE_PGID".as_ptr(), buf[i..].as_ptr().cast(), 1);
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
        spawn_member(c)
    } else {
        spawn_group(c)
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
        // The group is dead: give the terminal back to our own group.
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
        Err(TreeError::Wait(WaitError::TimedOut { .. })) => {
            fail(&format!("timed out: {what}"), 124)
        }
        Err(TreeError::Interrupted { signal, .. }) => fail(
            &format!("signal {signal}: group killed"),
            128 + signal as u8,
        ),
        Err(TreeError::Aborted { detail, .. }) => fail(&format!("{detail}: group killed"), 129),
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
        return fail("refusing to kill our own process group", 2);
    }
    let grace = f.grace.unwrap_or(Duration::from_secs(2));
    let mut w = match Waiter::new().and_then(|mut w| w.exit(pgid as u32).map(|_| w)) {
        Ok(w) => w,
        Err(e) => return fail(&format!("cannot watch group leader: {e}"), 1),
    };
    // An arbitrary pgid is not our child, so there is no process-wrap handle for it.
    if unsafe { libc::killpg(pgid, libc::SIGTERM) } != 0 {
        eprintln!("tree-owner: group {pgid} already gone");
        return 0;
    }
    // Leader exit or the grace ending both lead to KILL: members may outlive the leader.
    let _ = w.until(grace, "group leader after SIGTERM");
    unsafe { libc::killpg(pgid, libc::SIGKILL) };
    0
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
        other => fail(
            &format!("unknown command {other}; try tree-owner --help"),
            2,
        ),
    })
}
