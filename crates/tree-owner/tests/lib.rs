//! Process-tree ownership through the library: real processes, real signals.
use std::io::BufRead;
use std::process::{ChildStdout, Command, Stdio};
use std::time::Duration;
use tree_owner::{spawn_group, Owned, TreeError};
use waiter::{wait_for_ready, WaitError, Waiter};

const BOUND: Duration = Duration::from_secs(30);

/// Group waits register SIGTERM/SIGINT process-wide; serialize the tests that use them.
static SIGTERM_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn sh(script: &str) -> Command {
    let mut c = Command::new("sh");
    c.args(["-c", script]);
    c
}

/// A leader plus a grandchild blocked on stdin, both holding stdout.
fn tree() -> (Owned, ChildStdout) {
    let mut cmd = sh("cat <&0 & echo READY=1; wait");
    cmd.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut g = spawn_group(cmd).unwrap();
    let mut out = g.child_mut().stdout().take().unwrap();
    wait_for_ready(&mut out, BOUND, "tree ready").unwrap();
    (g, out)
}

/// EOF on stdout means every holder (leader and grandchild) is dead.
fn assert_tree_dead(out: &mut ChildStdout) {
    let err = wait_for_ready(out, BOUND, "tree gone").unwrap_err();
    assert!(matches!(err, WaitError::Closed { .. }), "{err:?}");
}

#[test]
fn group_deadline_kills_whole_tree() {
    let _sig = SIGTERM_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (mut g, mut out) = tree();
    let err = g.wait(Duration::from_millis(50), "tree").unwrap_err();
    assert!(
        matches!(err, TreeError::Wait(WaitError::TimedOut { .. })),
        "{err:?}"
    );
    assert_tree_dead(&mut out);
}

#[test]
fn group_sigterm_to_owner_kills_whole_tree() {
    let _sig = SIGTERM_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (mut g, mut out) = tree();
    let mut w = Waiter::new().unwrap();
    w.signal(libc::SIGTERM).unwrap();
    unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
    let err = g.wait_with(&mut w, BOUND, "tree").unwrap_err();
    assert!(
        matches!(err, TreeError::Interrupted { signal, .. } if signal == libc::SIGTERM),
        "{err:?}"
    );
    assert_tree_dead(&mut out);
}

#[test]
fn group_drop_kills_whole_tree() {
    let _sig = SIGTERM_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (g, mut out) = tree();
    drop(g);
    assert_tree_dead(&mut out);
}

#[test]
fn group_normal_exit_reaps_and_kills_stragglers() {
    let _sig = SIGTERM_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut cmd = sh("cat <&0 & exit 0");
    cmd.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut g = spawn_group(cmd).unwrap();
    let mut out = g.child_mut().stdout().take().unwrap();
    assert_eq!(g.wait(BOUND, "leader").unwrap().code(), Some(0));
    assert_tree_dead(&mut out);
}

#[test]
fn group_child_leads_its_own_group() {
    let mut cmd = sh("echo $$ >&2; exec cat");
    cmd.stdin(Stdio::piped()).stderr(Stdio::piped());
    let mut g = spawn_group(cmd).unwrap();
    let mut line = String::new();
    std::io::BufReader::new(g.child_mut().stderr().take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line.trim().parse::<u32>().unwrap(), g.id());
    assert_eq!(unsafe { libc::getpgid(g.id() as i32) } as u32, g.id());
}
