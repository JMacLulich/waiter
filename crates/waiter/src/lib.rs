//! Waits that end on an event, never on a sleep. The deadline only bounds the wait.
#[cfg(feature = "tokio")]
pub mod aio;
mod misc;
#[cfg(feature = "process")]
mod platform;
#[cfg(feature = "process")]
mod waiter;

pub use misc::{wait_for_condition, wait_for_duration, wait_for_file, wait_for_port};
#[cfg(feature = "process")]
pub use waiter::{Fired, SourceId, Waiter};

use polling::{Event, Events, PollMode, Poller};
use std::fmt;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, BorrowedFd};
#[cfg(feature = "process")]
use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

/// A bound that means "no deadline": the wait still ends on its event.
pub const FOREVER: Duration = Duration::from_secs(10 * 365 * 86400);

/// Parse `500ms`, `30s`, `2m`, `1h`; a bare number is seconds.
pub fn parse_duration(s: &str) -> Result<Duration, String> {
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

/// Why a wait did not complete.
#[derive(Debug)]
pub enum WaitError {
    /// The bound passed first. `last` is the last observed state.
    TimedOut {
        what: String,
        bound: Duration,
        elapsed: Duration,
        last: String,
    },
    /// The reader ended before READY=1.
    Closed {
        what: String,
        last: String,
    },
    /// A caller error, e.g. an empty reason.
    InvalidArgument(&'static str),
    Io(io::Error),
}

impl fmt::Display for WaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WaitError::TimedOut { what, bound, elapsed, last } => write!(
                f, "timed out waiting for {what}: bound {bound:?}, elapsed {elapsed:?}, last state: {last}"),
            WaitError::Closed { what, last } => {
                write!(f, "stream closed before READY=1 while waiting for {what}, last state: {last}")
            }
            WaitError::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            WaitError::Io(e) => write!(f, "wait failed: {e}"),
        }
    }
}

impl std::error::Error for WaitError {}

impl From<io::Error> for WaitError {
    fn from(e: io::Error) -> Self {
        WaitError::Io(e)
    }
}

/// Block once on the queue until an event fires or `bound` (from `start`) passes.
pub(crate) fn block(poller: &Poller, start: Instant, bound: Duration) -> io::Result<Option<usize>> {
    let mut events = Events::new();
    loop {
        let Some(left) = bound.checked_sub(start.elapsed()) else {
            return Ok(None);
        };
        events.clear();
        match poller.wait(&mut events, Some(left)) {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
        if let Some(ev) = events.iter().next() {
            return Ok(Some(ev.key));
        }
    }
}

pub(crate) fn timed_out(what: &str, bound: Duration, start: Instant, last: String) -> WaitError {
    WaitError::TimedOut {
        what: what.into(),
        bound,
        elapsed: start.elapsed(),
        last,
    }
}

#[cfg(feature = "process")]
/// Wait for `child` to exit and reap it.
pub fn wait_for_exit(
    child: &mut Child,
    bound: Duration,
    what: &str,
) -> Result<ExitStatus, WaitError> {
    let start = Instant::now();
    if let Some(s) = child.try_wait()? {
        return Ok(s);
    }
    let poller = Poller::new()?;
    let added = platform::add_exit(&poller, child.id(), 0);
    // Exit between try_wait and registration: the status is already there.
    if let Some(s) = child.try_wait()? {
        return Ok(s);
    }
    match added {
        Ok(()) => {}
        // ESRCH: already exiting but not yet reapable; wait() returns as soon as it is.
        Err(e) if e.raw_os_error() == Some(libc::ESRCH) => return Ok(child.wait()?),
        Err(e) => return Err(e.into()),
    }
    match block(&poller, start, bound)? {
        Some(_) => Ok(child.wait()?),
        None => Err(timed_out(
            what,
            bound,
            start,
            format!("pid {} still running", child.id()),
        )),
    }
}

#[cfg(feature = "process")]
/// Registers for signals; they are ignored (not fatal) while the watch lives.
/// Register first, then cause the signal, then `wait`: nothing is missed.
pub struct SignalWatch {
    poller: Poller,
    saved: Vec<(i32, libc::sighandler_t)>,
}

#[cfg(feature = "process")]
impl SignalWatch {
    pub fn new(signals: &[i32]) -> io::Result<Self> {
        let poller = Poller::new()?;
        let mut w = SignalWatch {
            poller,
            saved: Vec::new(),
        };
        for &sig in signals {
            // SAFETY: setting a disposition to SIG_IGN; restored in Drop.
            let prev = unsafe { libc::signal(sig, libc::SIG_IGN) };
            if prev == libc::SIG_ERR {
                return Err(io::Error::last_os_error());
            }
            w.saved.push((sig, prev));
            platform::add_signal(&w.poller, sig, sig as usize)?;
        }
        Ok(w)
    }

    /// Wait for one of the watched signals; returns its number.
    pub fn wait(&self, bound: Duration, what: &str) -> Result<i32, WaitError> {
        let start = Instant::now();
        match block(&self.poller, start, bound)? {
            Some(key) => Ok(key as i32),
            None => {
                let names: Vec<_> = self.saved.iter().map(|(s, _)| s.to_string()).collect();
                Err(timed_out(
                    what,
                    bound,
                    start,
                    format!("no signal of [{}] received", names.join(",")),
                ))
            }
        }
    }
}

#[cfg(feature = "process")]
impl Drop for SignalWatch {
    fn drop(&mut self) {
        for &(sig, prev) in &self.saved {
            // SAFETY: restoring the disposition saved in `new`.
            unsafe { libc::signal(sig, prev) };
        }
    }
}

#[cfg(feature = "process")]
/// One-shot: watch `signals` and wait. Prefer `SignalWatch` when the signal is caused after.
pub fn wait_for_signal(signals: &[i32], bound: Duration, what: &str) -> Result<i32, WaitError> {
    SignalWatch::new(signals)?.wait(bound, what)
}

/// Wait for a `READY=1` line (sd_notify style) on `reader`, e.g. a child's stdout.
pub fn wait_for_ready<R: Read + AsRawFd>(
    reader: &mut R,
    bound: Duration,
    what: &str,
) -> Result<(), WaitError> {
    let start = Instant::now();
    let poller = Poller::new()?;
    // SAFETY: the fd is valid for the whole call and the poller is dropped before return.
    unsafe { poller.add_with_mode(reader.as_raw_fd(), Event::readable(0), PollMode::Level)? };
    let (mut pending, mut last) = (Vec::new(), String::from("no output"));
    let mut buf = [0u8; 4096];
    loop {
        if block(&poller, start, bound)?.is_none() {
            return Err(timed_out(what, bound, start, format!("last line: {last}")));
        }
        let n = match reader.read(&mut buf) {
            Ok(n) => n,
            Err(e)
                if e.kind() == io::ErrorKind::Interrupted
                    || e.kind() == io::ErrorKind::WouldBlock =>
            {
                continue
            }
            Err(e) => return Err(e.into()),
        };
        if n == 0 {
            return Err(WaitError::Closed {
                what: what.into(),
                last,
            });
        }
        pending.extend_from_slice(&buf[..n]);
        while let Some(i) = pending.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = pending.drain(..=i).collect();
            let line = String::from_utf8_lossy(&line).trim().to_string();
            if line == "READY=1" {
                // SAFETY: fd still open; detach it from the queue before the poller drops.
                let _ = poller.delete(unsafe { BorrowedFd::borrow_raw(reader.as_raw_fd()) });
                return Ok(());
            }
            last = line;
        }
    }
}

/// How a stream wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamEnd {
    /// `until` returned true.
    Matched,
    /// The stream reached end of file.
    Ended,
    /// The quiet window passed with nothing received.
    Quiet,
}

/// Read until `until(received)` holds, the stream ends, or `quiet` passes with nothing
/// received. Returns which happened and every byte read. The bound passing first is
/// `TimedOut`. Pass an unbuffered reader: bytes held in a user-space buffer raise no event.
pub fn wait_for_stream<R: Read + AsRawFd>(
    reader: &mut R,
    bound: Duration,
    quiet: Option<Duration>,
    mut until: impl FnMut(&[u8]) -> bool,
    what: &str,
) -> Result<(StreamEnd, Vec<u8>), WaitError> {
    let start = Instant::now();
    let poller = Poller::new()?;
    // SAFETY: the fd is valid for the whole call and the poller is dropped before return.
    unsafe { poller.add_with_mode(reader.as_raw_fd(), Event::readable(0), PollMode::Level)? };
    let mut received = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let left = bound.saturating_sub(start.elapsed());
        let silent = quiet.filter(|q| *q <= left);
        if block(&poller, Instant::now(), silent.unwrap_or(left))?.is_none() {
            if silent.is_some() {
                return Ok((StreamEnd::Quiet, received));
            }
            let last = format!("{} bytes received", received.len());
            return Err(timed_out(what, bound, start, last));
        }
        match reader.read(&mut buf) {
            Ok(0) => return Ok((StreamEnd::Ended, received)),
            Ok(n) => {
                received.extend_from_slice(&buf[..n]);
                if until(&received) {
                    return Ok((StreamEnd::Matched, received));
                }
            }
            Err(e)
                if e.kind() == io::ErrorKind::Interrupted
                    || e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e.into()),
        }
        if start.elapsed() >= bound {
            let last = format!("{} bytes received", received.len());
            return Err(timed_out(what, bound, start, last));
        }
    }
}
