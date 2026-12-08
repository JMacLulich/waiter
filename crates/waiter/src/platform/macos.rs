//! kqueue filters: process exit and signals.
use polling::os::kqueue::{PollerKqueueExt, Process, ProcessOps, Signal};
use polling::{PollMode, Poller};
use std::io;
use std::num::NonZeroI32;

pub fn add_exit(poller: &Poller, pid: u32, key: usize) -> io::Result<()> {
    let pid =
        NonZeroI32::new(pid as i32).ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    // SAFETY: the pid is a child we hold unreaped, so it cannot be reused.
    let filter = unsafe { Process::from_pid(pid, ProcessOps::Exit) };
    poller.add_filter(filter, key, PollMode::Oneshot)
}

pub fn add_signal(poller: &Poller, sig: i32, key: usize) -> io::Result<()> {
    poller.add_filter(Signal(sig), key, PollMode::Level)
}
