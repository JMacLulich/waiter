//! Process-tree ownership: the child leads its own process group, and the whole
//! group is killed on deadline, on SIGTERM/SIGINT, and on drop.
use crate::{wait_for_exit, WaitError, Waiter};
use std::io;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

/// A child that leads its own process group, owned by this handle.
pub struct GroupChild {
    child: Child,
    grace: Duration,
    done: bool,
    /// False for a nested member: it shares the outer group, which the outer owner kills.
    leader: bool,
}

/// Start `cmd` as the leader of a new process group.
pub fn spawn_group(cmd: &mut Command) -> io::Result<GroupChild> {
    let child = cmd.process_group(0).spawn()?;
    Ok(GroupChild {
        child,
        grace: Duration::from_secs(1),
        done: false,
        leader: true,
    })
}

/// Start `cmd` in the CURRENT group (a nested owner): only its own pid is ever signalled.
pub fn spawn_member(cmd: &mut Command) -> io::Result<GroupChild> {
    let child = cmd.spawn()?;
    Ok(GroupChild {
        child,
        grace: Duration::from_secs(1),
        done: false,
        leader: false,
    })
}

impl GroupChild {
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    pub fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }

    /// How long to wait for the group leader after SIGTERM, and after SIGKILL.
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    fn signal_group(&self, sig: i32) {
        // SAFETY: killpg on the group this handle created; ESRCH (gone) is fine.
        let pid = self.child.id() as i32;
        unsafe {
            if self.leader {
                libc::killpg(pid, sig)
            } else {
                libc::kill(pid, sig)
            }
        };
    }

    /// TERM the group, wait for the leader (bounded), KILL the rest, reap.
    pub fn terminate(&mut self) {
        if self.done {
            return;
        }
        self.signal_group(libc::SIGTERM);
        let _ = wait_for_exit(&mut self.child, self.grace, "group leader after SIGTERM");
        // The leader may be gone while members ignore TERM; KILL leaves none.
        self.signal_group(libc::SIGKILL);
        let _ = wait_for_exit(&mut self.child, self.grace, "group leader after SIGKILL");
        self.done = true;
    }

    /// Wait for the leader to exit. SIGTERM/SIGINT/SIGHUP to this process, or the bound,
    /// ends the wait and kills the whole group.
    pub fn wait(&mut self, bound: Duration, what: &str) -> Result<ExitStatus, WaitError> {
        let mut w = Waiter::new()?;
        w.signal(libc::SIGTERM)?;
        w.signal(libc::SIGINT)?;
        w.signal(libc::SIGHUP)?;
        self.wait_with(&mut w, bound, what)
    }

    /// Like `wait`, using the sources already registered on `w`: a signal source ends the wait as
    /// `Interrupted`, any other source as `Aborted`; both kill the whole group.
    pub fn wait_with(
        &mut self,
        w: &mut Waiter<'_>,
        bound: Duration,
        what: &str,
    ) -> Result<ExitStatus, WaitError> {
        let start = Instant::now();
        let exit = w.exit(self.child.id())?;
        {
            let left = bound.saturating_sub(start.elapsed());
            let fired = match w.until(left, what) {
                Ok(f) => f,
                Err(e) => {
                    self.terminate();
                    return Err(e);
                }
            };
            if fired.source == exit {
                // Leader gone: take any stragglers while it still holds the group id.
                self.signal_group(libc::SIGKILL);
                self.done = true;
                return Ok(self.child.wait()?);
            }
            if let (true, Some(signal)) = (w.is_signal(fired.source), fired.signal) {
                self.terminate();
                return Err(WaitError::Interrupted {
                    what: what.into(),
                    signal,
                });
            }
            // Any other source (starter death, parent pipe EOF) also kills the group.
            self.terminate();
            Err(WaitError::Aborted {
                what: what.into(),
                detail: fired.detail,
            })
        }
    }
}

impl Drop for GroupChild {
    fn drop(&mut self) {
        self.terminate();
    }
}
