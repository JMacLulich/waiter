//! The multi-source wait: register sources, block once, get the first that fires.
use crate::{block, platform, timed_out, WaitError};
use polling::{Event, PollMode, Poller};
use std::io;
use std::marker::PhantomData;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::time::{Duration, Instant};

/// Handle for a registered source; compare it with `Fired::source`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceId(usize);

/// The source that fired first.
#[derive(Debug)]
pub struct Fired {
    pub source: SourceId,
    pub detail: String,
    /// Set when the source is a signal.
    pub signal: Option<i32>,
}

enum Kind {
    Exit(u32),
    Signal(i32),
    Ready(i32),
}

/// One wait over several sources. Signals are ignored (not fatal) while it lives.
pub struct Waiter<'a> {
    poller: Poller,
    kinds: Vec<Kind>,
    immediate: Vec<usize>,
    saved: Vec<(i32, libc::sighandler_t)>,
    _fds: PhantomData<BorrowedFd<'a>>,
}

impl<'a> Waiter<'a> {
    pub fn new() -> io::Result<Self> {
        Ok(Waiter {
            poller: Poller::new()?,
            kinds: Vec::new(),
            immediate: Vec::new(),
            saved: Vec::new(),
            _fds: PhantomData,
        })
    }

    fn push(&mut self, k: Kind) -> usize {
        self.kinds.push(k);
        self.kinds.len() - 1
    }

    /// Fires when process `pid` exits (it does not reap it).
    pub fn exit(&mut self, pid: u32) -> io::Result<SourceId> {
        let key = self.push(Kind::Exit(pid));
        match platform::add_exit(&self.poller, pid, key) {
            Ok(()) => {}
            // Already exited: report it at once.
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => self.immediate.push(key),
            Err(e) => return Err(e),
        }
        Ok(SourceId(key))
    }

    /// Fires when `sig` arrives. Register before causing the signal.
    pub fn signal(&mut self, sig: i32) -> io::Result<SourceId> {
        // SAFETY: SIG_IGN disposition, restored in Drop.
        let prev = unsafe { libc::signal(sig, libc::SIG_IGN) };
        if prev == libc::SIG_ERR {
            return Err(io::Error::last_os_error());
        }
        self.saved.push((sig, prev));
        let key = self.push(Kind::Signal(sig));
        platform::add_signal(&self.poller, sig, key)?;
        Ok(SourceId(key))
    }

    /// Fires when `fd` is readable (data, or EOF), e.g. a READY=1 socket or pipe.
    pub fn ready(&mut self, fd: BorrowedFd<'a>) -> io::Result<SourceId> {
        let key = self.push(Kind::Ready(fd.as_raw_fd()));
        // SAFETY: `fd` outlives the Waiter through the lifetime parameter.
        unsafe {
            self.poller
                .add_with_mode(fd.as_raw_fd(), Event::readable(key), PollMode::Level)?
        };
        Ok(SourceId(key))
    }

    /// True if `id` is a signal source of this waiter.
    pub fn is_signal(&self, id: SourceId) -> bool {
        matches!(self.kinds.get(id.0), Some(Kind::Signal(_)))
    }

    fn fired(&self, key: usize) -> Fired {
        let (detail, signal) = match self.kinds[key] {
            Kind::Exit(p) => (format!("pid {p} exited"), None),
            Kind::Signal(s) => (format!("signal {s}"), Some(s)),
            Kind::Ready(fd) => (format!("fd {fd} readable"), None),
        };
        Fired {
            source: SourceId(key),
            detail,
            signal,
        }
    }

    /// Block until the first source fires or `bound` passes.
    pub fn until(&mut self, bound: Duration, what: &str) -> Result<Fired, WaitError> {
        let start = Instant::now();
        if !self.immediate.is_empty() {
            let key = self.immediate.remove(0);
            return Ok(self.fired(key));
        }
        match block(&self.poller, start, bound)? {
            Some(key) => Ok(self.fired(key)),
            None => {
                let parts: Vec<String> = self
                    .kinds
                    .iter()
                    .map(|k| match k {
                        Kind::Exit(p) => format!("pid {p} running"),
                        Kind::Signal(s) => format!("signal {s} not received"),
                        Kind::Ready(fd) => format!("fd {fd} silent"),
                    })
                    .collect();
                Err(timed_out(what, bound, start, parts.join(", ")))
            }
        }
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        for &(sig, prev) in self.saved.iter().rev() {
            // SAFETY: restoring the disposition saved in `signal`.
            unsafe { libc::signal(sig, prev) };
        }
    }
}
