//! Process-tree ownership. Spawning in a group, killing the group, kill-on-drop and
//! reaping are `process-wrap`; this crate adds the TERM-then-KILL policy and decides
//! when to kill, using `waiter` for every wait (leader exit, signals, starter death).
use process_wrap::std::{ChildWrapper, CommandWrap, KillOnDrop, ProcessGroup};
use std::fmt;
use std::io;
use std::process::{Command, ExitStatus};
use std::time::{Duration, Instant};
use waiter::{WaitError, Waiter};

/// Why an owned wait did not end with the leader exiting by itself. Every variant
/// means the whole tree has been killed.
#[derive(Debug)]
pub enum TreeError {
    /// The deadline passed (or the wait itself failed).
    Wait(WaitError),
    /// A watched signal arrived.
    Interrupted { what: String, signal: i32 },
    /// A non-signal source other than the leader exit fired (the starter died, parent pipe EOF).
    Aborted { what: String, detail: String },
}

impl fmt::Display for TreeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TreeError::Wait(e) => e.fmt(f),
            TreeError::Interrupted { what, signal } => {
                write!(f, "wait for {what} interrupted by signal {signal}")
            }
            TreeError::Aborted { what, detail } => write!(f, "wait for {what} aborted: {detail}"),
        }
    }
}

impl std::error::Error for TreeError {}

impl From<WaitError> for TreeError {
    fn from(e: WaitError) -> Self {
        TreeError::Wait(e)
    }
}

impl From<io::Error> for TreeError {
    fn from(e: io::Error) -> Self {
        TreeError::Wait(e.into())
    }
}

/// A child owned by this handle. Dropping it kills its whole group (process-wrap `KillOnDrop`).
pub struct Owned {
    child: Box<dyn ChildWrapper>,
    grace: Duration,
    done: bool,
}

fn spawn_wrapped(cmd: Command, leader: bool) -> io::Result<Owned> {
    let mut w = CommandWrap::from(cmd);
    if leader {
        w.wrap(ProcessGroup::leader());
    }
    // A nested member has no group of its own: the wrapper then signals only its pid.
    w.wrap(KillOnDrop);
    Ok(Owned {
        child: w.spawn()?,
        grace: Duration::from_secs(1),
        done: false,
    })
}

/// Start `cmd` as the leader of a new process group.
pub fn spawn_group(cmd: Command) -> io::Result<Owned> {
    spawn_wrapped(cmd, true)
}

/// Start `cmd` in the CURRENT group (a nested owner): only its own pid is ever signalled.
pub fn spawn_member(cmd: Command) -> io::Result<Owned> {
    spawn_wrapped(cmd, false)
}

impl Owned {
    /// The leader pid; for `spawn_group` it is also the process group id.
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    pub fn child_mut(&mut self) -> &mut dyn ChildWrapper {
        self.child.as_mut()
    }

    /// How long to wait for the leader after SIGTERM, and after SIGKILL.
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Wait (bounded) for the leader to exit, without reaping it.
    fn await_leader(&mut self, bound: Duration) {
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return;
        }
        if let Ok(mut w) = Waiter::new() {
            if w.exit(self.child.id()).is_ok() {
                let _ = w.until(bound, "leader");
            }
        }
    }

    /// TERM the group, wait for the leader (bounded), KILL the rest, reap.
    pub fn terminate(&mut self) {
        if self.done {
            return;
        }
        let _ = self.child.signal(libc::SIGTERM);
        self.await_leader(self.grace);
        // The leader may be gone while members ignore TERM; KILL leaves none.
        let _ = self.child.start_kill();
        self.await_leader(self.grace);
        let _ = self.child.wait();
        self.done = true;
    }

    /// Wait for the leader to exit. SIGTERM/SIGINT/SIGHUP to this process, or the bound,
    /// ends the wait and kills the whole group.
    pub fn wait(&mut self, bound: Duration, what: &str) -> Result<ExitStatus, TreeError> {
        let mut w = Waiter::new()?;
        for s in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            w.signal(s)?;
        }
        self.wait_with(&mut w, bound, what)
    }

    /// Like `wait`, using the sources already registered on `w`: a signal source ends the wait as
    /// `Interrupted`, any other source as `Aborted`; both kill the whole group.
    pub fn wait_with(
        &mut self,
        w: &mut Waiter<'_>,
        bound: Duration,
        what: &str,
    ) -> Result<ExitStatus, TreeError> {
        let start = Instant::now();
        let exit = w.exit(self.child.id())?;
        let fired = match w.until(bound.saturating_sub(start.elapsed()), what) {
            Ok(f) => f,
            Err(e) => {
                self.terminate();
                return Err(e.into());
            }
        };
        if fired.source == exit {
            // Leader gone: take any stragglers while it still holds the group id.
            let _ = self.child.start_kill();
            let status = self.child.wait()?;
            self.done = true;
            return Ok(status);
        }
        self.terminate();
        match fired.signal {
            Some(signal) => Err(TreeError::Interrupted {
                what: what.into(),
                signal,
            }),
            None => Err(TreeError::Aborted {
                what: what.into(),
                detail: fired.detail,
            }),
        }
    }
}
