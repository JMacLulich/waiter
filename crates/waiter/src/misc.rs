//! port, file, condition, duration.
use crate::{timed_out, WaitError};
use polling::Poller;
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Block for `d` on the event queue with nothing registered. Only for the
/// last-resort polling paths below.
fn pause(d: Duration) -> Result<(), WaitError> {
    let poller = Poller::new()?;
    let mut events = polling::Events::new();
    poller.wait(&mut events, Some(d))?;
    Ok(())
}

/// Last resort for conditions no OS event covers. Re-runs `check` every
/// `interval` (named in the error). `Err(state)` is the last observed state.
pub fn wait_for_condition(
    mut check: impl FnMut() -> Result<(), String>,
    bound: Duration,
    interval: Duration,
    what: &str,
) -> Result<(), WaitError> {
    let start = Instant::now();
    loop {
        let last = match check() {
            Ok(()) => return Ok(()),
            Err(state) => state,
        };
        let left = bound.saturating_sub(start.elapsed());
        if left.is_zero() {
            return Err(timed_out(
                what,
                bound,
                start,
                format!("{last} (polled every {interval:?})"),
            ));
        }
        pause(interval.min(left))?;
    }
}

/// Wait until a TCP connect to `addr` succeeds. A refused connect has no OS
/// event to wait on, so this retries every 50 ms via `wait_for_condition`.
pub fn wait_for_port(addr: SocketAddr, bound: Duration, what: &str) -> Result<(), WaitError> {
    let start = Instant::now();
    wait_for_condition(
        || {
            let left = bound
                .saturating_sub(start.elapsed())
                .max(Duration::from_millis(1));
            TcpStream::connect_timeout(&addr, left)
                .map(drop)
                .map_err(|e| format!("connect {addr}: {e}"))
        },
        bound,
        Duration::from_millis(50),
        what,
    )
}

/// Wait until `path` exists, driven by a kqueue watch on its parent directory.
pub fn wait_for_file(path: &Path, bound: Duration, what: &str) -> Result<(), WaitError> {
    use notify::{RecursiveMode, Watcher};
    let start = Instant::now();
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let (tx, rx) = mpsc::channel();
    let io_err = |e: notify::Error| WaitError::Io(std::io::Error::other(e));
    let mut watcher = notify::recommended_watcher(move |ev| {
        let _ = tx.send(ev);
    })
    .map_err(io_err)?;
    watcher
        .watch(parent, RecursiveMode::NonRecursive)
        .map_err(io_err)?;
    // Check after the watch exists, so a creation in between is not missed.
    while !path.exists() {
        let left = bound.saturating_sub(start.elapsed());
        if rx.recv_timeout(left).is_err() && !path.exists() {
            return Err(timed_out(
                what,
                bound,
                start,
                format!("{} does not exist", path.display()),
            ));
        }
    }
    Ok(())
}

/// Wait for `d` where time itself is the condition. `reason` is required.
pub fn wait_for_duration(d: Duration, reason: &str) -> Result<(), WaitError> {
    if reason.trim().is_empty() {
        return Err(WaitError::InvalidArgument(
            "wait_for_duration requires a reason",
        ));
    }
    pause(d)
}
