//! The `waiter` command: event-based waits for scripts and other languages.
use std::fs::File;
use std::os::fd::FromRawFd;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;
use waiter::{
    parse_duration, wait_for_file, wait_for_port, wait_for_ready, WaitError, Waiter, FOREVER,
};

const HELP: &str = "waiter: waits that end on an event

USAGE
  waiter wait port ADDR [--timeout DUR] [--what TEXT]   TCP connect to ADDR succeeds
  waiter wait file PATH [--timeout DUR] [--what TEXT]   PATH exists
  waiter wait pid PID   [--timeout DUR] [--what TEXT]   process PID exits
  waiter wait ready [--fd N] [--timeout DUR] [--what TEXT]
                                                        a READY=1 line arrives on fd N (default 0)
  Exit code: 0 done, 124 timed out, 1 failed, 2 usage.

DUR is a number with a unit: 500ms, 30s, 2m, 1h (a bare number is seconds).
No --timeout means a 10 year bound (the wait still ends on its event).
Process-tree ownership (run, kill-group) is the separate tree-owner command (JMacLulich/tree-owner).
";

#[derive(Default)]
struct Flags {
    timeout: Option<Duration>,
    what: Option<String>,
    fd: Option<i32>,
}

fn parse(args: &[String]) -> Result<(Flags, Vec<String>), String> {
    let (mut f, mut pos, mut it) = (Flags::default(), Vec::new(), args.iter());
    while let Some(a) = it.next() {
        if !a.starts_with("--") {
            pos.push(a.clone());
            continue;
        }
        let mut val = || it.next().cloned().ok_or(format!("{a} needs a value"));
        match a.as_str() {
            "--timeout" => f.timeout = Some(parse_duration(&val()?)?),
            "--what" => f.what = Some(val()?),
            "--fd" => f.fd = Some(val()?.parse().map_err(|_| "bad fd")?),
            _ => return Err(format!("unknown flag {a}")),
        }
    }
    Ok((f, pos))
}

fn fail(msg: &str, code: u8) -> u8 {
    eprintln!("waiter: {msg}");
    code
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
    let (flags, pos) = match parse(rest) {
        Ok(p) => p,
        Err(m) => return ExitCode::from(fail(&m, 2)),
    };
    ExitCode::from(match sub.as_str() {
        "wait" => wait_cmd(flags, pos),
        other => fail(&format!("unknown command {other}; try waiter --help"), 2),
    })
}
