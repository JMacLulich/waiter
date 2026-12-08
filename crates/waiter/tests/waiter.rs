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

// ---- step 2: Waiter, process groups, port/file/condition/duration ----
/// group waits register SIGTERM/SIGINT process-wide; serialize the tests that use them.
static SIGTERM_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
use std::io::BufRead;
use std::os::fd::AsFd;
use waiter::{
    spawn_group, wait_for_condition, wait_for_duration, wait_for_file, wait_for_port, Waiter,
};

/// A leader plus a grandchild blocked on stdin, both holding stdout.
fn tree() -> (waiter::GroupChild, std::process::ChildStdout) {
    let mut g = spawn_group(
        sh("cat <&0 & echo READY=1; wait")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped()),
    )
    .unwrap();
    let mut out = g.child_mut().stdout.take().unwrap();
    wait_for_ready(&mut out, BOUND, "tree ready").unwrap();
    (g, out)
}

/// EOF on stdout means every holder (leader and grandchild) is dead.
fn assert_tree_dead(out: &mut std::process::ChildStdout) {
    let err = wait_for_ready(out, BOUND, "tree gone").unwrap_err();
    assert!(matches!(err, WaitError::Closed { .. }), "{err:?}");
}

#[test]
fn waiter_returns_first_source_exit_over_signal() {
    let mut child = sh("exit 0").spawn().unwrap();
    let mut w = Waiter::new().unwrap();
    let sig = w.signal(libc::SIGWINCH).unwrap();
    let exit = w.exit(child.id()).unwrap();
    let fired = w.until(BOUND, "exit or usr1").unwrap();
    assert_eq!(fired.source, exit);
    assert_ne!(fired.source, sig);
    child.wait().unwrap();
}

#[test]
fn waiter_ready_then_signal_sources() {
    let mut child = sh("echo READY=1; cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let out = child.stdout.take().unwrap();
    let mut w = Waiter::new().unwrap();
    let ready = w.ready(out.as_fd()).unwrap();
    assert_eq!(w.until(BOUND, "ready").unwrap().source, ready);
    drop(w);
    let mut w = Waiter::new().unwrap();
    let stop = w.signal(libc::SIGURG).unwrap();
    unsafe { libc::kill(libc::getpid(), libc::SIGURG) };
    assert_eq!(w.until(BOUND, "stop").unwrap().source, stop);
    drop(child.stdin.take());
    child.wait().unwrap();
}

#[test]
fn waiter_timeout_lists_pending_sources() {
    let mut child = sh("cat").stdin(Stdio::piped()).spawn().unwrap();
    let mut w = Waiter::new().unwrap();
    w.exit(child.id()).unwrap();
    match w.until(Duration::from_millis(50), "cat").unwrap_err() {
        WaitError::TimedOut { last, .. } => assert!(last.contains("running"), "{last}"),
        other => panic!("{other:?}"),
    }
    drop(child.stdin.take());
    child.wait().unwrap();
}

#[test]
fn group_deadline_kills_whole_tree() {
    let _sig = SIGTERM_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (mut g, mut out) = tree();
    let err = g.wait(Duration::from_millis(50), "tree").unwrap_err();
    assert!(matches!(err, WaitError::TimedOut { .. }), "{err:?}");
    assert_tree_dead(&mut out);
}

#[test]
fn group_sigterm_to_waiter_kills_whole_tree() {
    let _sig = SIGTERM_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (mut g, mut out) = tree();
    let mut w = Waiter::new().unwrap();
    w.signal(libc::SIGTERM).unwrap();
    unsafe { libc::kill(libc::getpid(), libc::SIGTERM) };
    let err = g.wait_with(&mut w, BOUND, "tree").unwrap_err();
    assert!(
        matches!(err, WaitError::Interrupted { signal, .. } if signal == libc::SIGTERM),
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
    let mut g = spawn_group(
        sh("cat <&0 & exit 0")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped()),
    )
    .unwrap();
    let mut out = g.child_mut().stdout.take().unwrap();
    assert_eq!(g.wait(BOUND, "leader").unwrap().code(), Some(0));
    assert_tree_dead(&mut out);
}

#[test]
fn group_child_leads_its_own_group() {
    let mut g = spawn_group(
        sh("echo $$ >&2; exec cat")
            .stdin(Stdio::piped())
            .stderr(Stdio::piped()),
    )
    .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(g.child_mut().stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(line.trim().parse::<u32>().unwrap(), g.id());
    assert_eq!(unsafe { libc::getpgid(g.id() as i32) } as u32, g.id());
}

#[test]
fn port_connects_and_times_out() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    wait_for_port(addr, BOUND, "listener").unwrap();
    drop(l);
    let closed = "127.0.0.1:1".parse().unwrap();
    let err = wait_for_port(closed, Duration::from_millis(100), "closed port").unwrap_err();
    assert!(matches!(err, WaitError::TimedOut { .. }), "{err:?}");
}

#[test]
fn file_appears_by_event() {
    let dir = std::env::temp_dir().join(format!("waiter-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("made");
    let mut child = sh(&format!("echo hi > {}", path.display()))
        .spawn()
        .unwrap();
    wait_for_file(&path, BOUND, "made").unwrap();
    child.wait().unwrap();
    let err = wait_for_file(&dir.join("never"), Duration::from_millis(100), "never").unwrap_err();
    assert!(matches!(err, WaitError::TimedOut { .. }), "{err:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn condition_succeeds_and_names_interval_on_timeout() {
    let mut n = 0;
    let ms = Duration::from_millis(1);
    let check = || {
        n += 1;
        if n >= 3 {
            Ok(())
        } else {
            Err("not yet".to_string())
        }
    };
    wait_for_condition(check, BOUND, ms, "third").unwrap();
    assert_eq!(n, 3);
    let err = wait_for_condition(
        || Err("never".into()),
        Duration::from_millis(20),
        ms,
        "never",
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("polled every 1ms") && err.to_string().contains("never"),
        "{err}"
    );
}

#[test]
fn duration_requires_a_reason() {
    let err = wait_for_duration(Duration::ZERO, "  ").unwrap_err();
    assert!(matches!(err, WaitError::InvalidArgument(_)), "{err:?}");
    wait_for_duration(Duration::ZERO, "test: reason given").unwrap();
}
