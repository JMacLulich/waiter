use std::process::{Command, Stdio};
use std::time::Duration;
use waiter::{wait_for_exit, wait_for_ready, wait_for_signal, SignalWatch, WaitError};

const BOUND: Duration = Duration::from_secs(30);

fn sh(script: &str) -> Command {
    let mut c = Command::new("sh");
    c.args(["-c", script]);
    c
}

#[test]
fn exit_returns_status() {
    let mut child = sh("exit 3").spawn().unwrap();
    let status = wait_for_exit(&mut child, BOUND, "sh exit 3").unwrap();
    assert_eq!(status.code(), Some(3));
}

#[test]
fn exit_times_out_naming_what_and_bound() {
    let mut child = sh("cat").stdin(Stdio::piped()).spawn().unwrap();
    let bound = Duration::from_millis(50);
    let err = wait_for_exit(&mut child, bound, "blocked cat").unwrap_err();
    match &err {
        WaitError::TimedOut {
            what,
            bound: b,
            elapsed,
            last,
        } => {
            assert_eq!(what, "blocked cat");
            assert_eq!(*b, bound);
            assert!(*elapsed >= bound);
            assert!(last.contains("still running"), "{last}");
        }
        other => panic!("{other:?}"),
    }
    assert!(err.to_string().contains("blocked cat"));
    drop(child.stdin.take()); // EOF ends cat
    child.wait().unwrap();
}

#[test]
fn signal_to_self_ends_wait() {
    let watch = SignalWatch::new(&[libc::SIGUSR1]).unwrap();
    unsafe { libc::kill(libc::getpid(), libc::SIGUSR1) };
    assert_eq!(watch.wait(BOUND, "usr1").unwrap(), libc::SIGUSR1);
}

#[test]
fn signal_times_out() {
    let err = wait_for_signal(&[libc::SIGUSR2], Duration::from_millis(50), "usr2").unwrap_err();
    assert!(matches!(err, WaitError::TimedOut { .. }), "{err:?}");
}

#[test]
fn ready_line_returns_while_child_still_blocked() {
    let mut child = sh("echo starting; echo READY=1; cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = child.stdout.take().unwrap();
    wait_for_ready(&mut out, BOUND, "sh ready").unwrap();
    assert!(
        child.try_wait().unwrap().is_none(),
        "child must still be running"
    );
    drop(child.stdin.take());
    child.wait().unwrap();
}

#[test]
fn child_exit_before_ready_fails_at_once_with_last_line() {
    let mut child = sh("echo booting; exit 1")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = child.stdout.take().unwrap();
    let err = wait_for_ready(&mut out, BOUND, "sh ready").unwrap_err();
    match err {
        WaitError::Closed { last, .. } => assert_eq!(last, "booting"),
        other => panic!("{other:?}"),
    }
    child.wait().unwrap();
}

#[test]
fn ready_times_out_with_last_line() {
    let mut child = sh("echo booting; cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = child.stdout.take().unwrap();
    let err = wait_for_ready(&mut out, Duration::from_millis(100), "sh ready").unwrap_err();
    match err {
        WaitError::TimedOut { last, .. } => assert!(last.contains("booting"), "{last}"),
        other => panic!("{other:?}"),
    }
    drop(child.stdin.take());
    child.wait().unwrap();
}
