//! Real processes, real signals, no sleeps. A blocker is `tail -f /dev/null`.
use std::io::Write;
use std::os::unix::process::CommandExt;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::Duration;
use waiter::{wait_for_exit, wait_for_ready, WaitError};

const BOUND: Duration = Duration::from_secs(30);
const BIN: &str = env!("CARGO_BIN_EXE_waiter");

fn waiter(args: &[&str]) -> Command {
    let mut c = Command::new(BIN);
    c.args(args).stdout(Stdio::piped());
    c
}

/// The three processes of a tree: a blocker, a TERM-ignoring blocker, and the leader.
const TREE: &str =
    "tail -f /dev/null & (trap \"\" TERM; exec tail -f /dev/null) & echo READY=1; wait";

fn ready(child: &mut Child) -> ChildStdout {
    let mut out = child.stdout.take().unwrap();
    wait_for_ready(&mut out, BOUND, "tree ready").unwrap();
    out
}

/// EOF on the shared stdout means every holder of it, at any depth, is dead.
fn assert_tree_dead(out: &mut ChildStdout) {
    let err = wait_for_ready(out, BOUND, "tree gone").unwrap_err();
    assert!(matches!(err, WaitError::Closed { .. }), "{err:?}");
}

fn finish(child: &mut Child) -> i32 {
    wait_for_exit(child, BOUND, "waiter")
        .unwrap()
        .code()
        .unwrap_or(-1)
}

#[test]
fn exit_code_passes_through() {
    let mut c = waiter(&["run", "--", "sh", "-c", "exit 7"])
        .spawn()
        .unwrap();
    assert_eq!(finish(&mut c), 7);
}

#[test]
fn signal_death_becomes_128_plus_signal() {
    let mut c = waiter(&["run", "--", "sh", "-c", "kill -9 $$"])
        .spawn()
        .unwrap();
    assert_eq!(finish(&mut c), 137);
}

#[test]
fn missing_command_is_127() {
    let mut c = waiter(&["run", "--", "/nonexistent/cmd"])
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    assert_eq!(finish(&mut c), 127);
}

#[test]
fn timeout_is_124_and_tree_gone() {
    let mut c = waiter(&[
        "run",
        "--timeout",
        "300ms",
        "--grace",
        "200ms",
        "--",
        "sh",
        "-c",
        TREE,
    ])
    .spawn()
    .unwrap();
    let mut out = ready(&mut c);
    assert_eq!(finish(&mut c), 124);
    assert_tree_dead(&mut out);
}

#[test]
fn leader_exit_kills_backgrounded_grandchild() {
    let mut c = waiter(&["run", "--", "sh", "-c", "tail -f /dev/null & exit 0"])
        .spawn()
        .unwrap();
    let mut out = c.stdout.take().unwrap();
    assert_eq!(finish(&mut c), 0);
    assert_tree_dead(&mut out);
}

#[test]
fn sigterm_to_waiter_kills_tree_and_exits_143() {
    let mut c = waiter(&["run", "--grace", "200ms", "--", "sh", "-c", TREE])
        .spawn()
        .unwrap();
    let mut out = ready(&mut c);
    unsafe { libc::kill(c.id() as i32, libc::SIGTERM) };
    assert_eq!(finish(&mut c), 143);
    assert_tree_dead(&mut out);
}

#[test]
fn starter_sigkill_kills_whole_tree() {
    // The starter is a shell running waiter in the background; kill -9 the shell.
    let script = "\"$0\" run --grace 200ms -- sh -c \"$1\" & wait";
    let mut starter = Command::new("sh")
        .args(["-c", script, BIN, TREE])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = ready(&mut starter);
    unsafe { libc::kill(starter.id() as i32, libc::SIGKILL) };
    wait_for_exit(&mut starter, BOUND, "starter").unwrap();
    assert_tree_dead(&mut out);
}

#[test]
fn parent_pipe_eof_kills_whole_tree() {
    let mut fds = [0i32; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    let (r, w) = (fds[0], fds[1]);
    unsafe {
        libc::fcntl(r, libc::F_SETFD, libc::FD_CLOEXEC);
        libc::fcntl(w, libc::F_SETFD, libc::FD_CLOEXEC);
    }
    let mut cmd = waiter(&[
        "run",
        "--grace",
        "200ms",
        "--parent-pipe",
        "3",
        "--",
        "sh",
        "-c",
        TREE,
    ]);
    // SAFETY: only async-signal-safe dup2 between fork and exec; dup2 clears CLOEXEC on fd 3.
    unsafe {
        cmd.pre_exec(move || {
            if (if r == 3 {
                libc::fcntl(3, libc::F_SETFD, 0)
            } else {
                libc::dup2(r, 3)
            }) < 0
            {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut c = cmd.spawn().unwrap();
    unsafe { libc::close(r) };
    let mut out = ready(&mut c);
    unsafe { libc::close(w) }; // EOF: the starter "died"
    assert_eq!(finish(&mut c), 129);
    assert_tree_dead(&mut out);
}

#[test]
fn kill_group_terms_then_kills() {
    let mut leader = Command::new("sh")
        .args(["-c", TREE])
        .process_group(0)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = ready(&mut leader);
    let pgid = leader.id().to_string();
    let mut k = Command::new(BIN)
        .args(["kill-group", &pgid, "--grace", "200ms"])
        .spawn()
        .unwrap();
    assert_eq!(finish(&mut k), 0);
    assert_tree_dead(&mut out);
    leader.wait().unwrap();
}

#[test]
fn kill_group_refuses_pgid_1() {
    let mut k = Command::new(BIN)
        .args(["kill-group", "1"])
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    assert_eq!(finish(&mut k), 2);
}

#[test]
fn wait_subcommands() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap().to_string();
    assert_eq!(
        finish(
            &mut Command::new(BIN)
                .args(["wait", "port", &addr, "--timeout", "30s"])
                .spawn()
                .unwrap()
        ),
        0
    );
    drop(l);
    assert_eq!(
        finish(
            &mut Command::new(BIN)
                .args(["wait", "port", "127.0.0.1:1", "--timeout", "100ms"])
                .stderr(Stdio::null())
                .spawn()
                .unwrap()
        ),
        124
    );

    let mut done = Command::new("sh").args(["-c", "exit 0"]).spawn().unwrap();
    let pid = done.id().to_string();
    assert_eq!(
        finish(
            &mut Command::new(BIN)
                .args(["wait", "pid", &pid, "--timeout", "30s"])
                .spawn()
                .unwrap()
        ),
        0
    );
    done.wait().unwrap();

    let mut ready_child = Command::new(BIN)
        .args(["wait", "ready", "--timeout", "30s"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = ready_child.stdin.take().unwrap();
    stdin.write_all(b"booting\nREADY=1\n").unwrap();
    assert_eq!(finish(&mut ready_child), 0);
}

#[test]
fn wait_file_by_event() {
    let dir = std::env::temp_dir().join(format!("waiter-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("made");
    let p = path.to_str().unwrap();
    let mut maker = Command::new("sh")
        .args(["-c", &format!("echo hi > {p}")])
        .spawn()
        .unwrap();
    assert_eq!(
        finish(
            &mut Command::new(BIN)
                .args(["wait", "file", p, "--timeout", "30s"])
                .spawn()
                .unwrap()
        ),
        0
    );
    maker.wait().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn nested_waiters_die_when_outermost_starter_is_killed() {
    // starter sh -> waiter -> waiter -> sh tree (blockers at the third level).
    let script = "\"$0\" run --grace 300ms -- \"$0\" run --grace 300ms -- sh -c \"$1\" & wait";
    let mut starter = Command::new("sh")
        .args(["-c", script, BIN, TREE])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = ready(&mut starter);
    unsafe { libc::kill(starter.id() as i32, libc::SIGKILL) };
    wait_for_exit(&mut starter, BOUND, "starter").unwrap();
    assert_tree_dead(&mut out);
}

#[test]
fn foreground_gives_child_the_terminal_and_takes_it_back() {
    use std::io::Read;
    use std::os::fd::{FromRawFd, OwnedFd};
    let (mut master, mut slave) = (0i32, 0i32);
    let rc = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, 0);
    let (master, slave) = unsafe { (OwnedFd::from_raw_fd(master), OwnedFd::from_raw_fd(slave)) };
    let ps = "ps -o pgid=,tpgid= -p $$";
    let script = "\"$0\" run --foreground -- sh -c \"$1\"; ps -o pgid=,tpgid= -p $$";
    let mut cmd = Command::new("sh");
    cmd.args(["-c", script, BIN, ps])
        .stdin(Stdio::from(slave))
        .stdout(Stdio::piped());
    // SAFETY: setsid + TIOCSCTTY make the slave the controlling terminal of the starter.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            libc::ioctl(0, libc::TIOCSCTTY as _, 0);
            Ok(())
        });
    }
    let mut starter = cmd.spawn().unwrap();
    drop(cmd);
    assert_eq!(finish(&mut starter), 0);
    let mut text = String::new();
    starter
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut text)
        .unwrap();
    let rows: Vec<Vec<u32>> = text
        .lines()
        .map(|l| l.split_whitespace().map(|n| n.parse().unwrap()).collect())
        .collect();
    assert_eq!(rows.len(), 2, "{text:?}");
    assert_eq!(
        rows[0][0], rows[0][1],
        "child group must be the foreground group: {text:?}"
    );
    assert_eq!(
        rows[1][0], rows[1][1],
        "terminal must be handed back: {text:?}"
    );
    assert_ne!(rows[0][0], rows[1][0]);
    drop(master);
}

fn pgids(args: &[&str]) -> Vec<u32> {
    let script = "echo $WAITER_PGID; ps -o pgid= -p $$; ps -o pgid= -p $PPID";
    let mut c = Command::new(BIN)
        .args(args)
        .args(["sh", "-c", script])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut text = String::new();
    std::io::Read::read_to_string(&mut c.stdout.take().unwrap(), &mut text).unwrap();
    assert_eq!(finish(&mut c), 0);
    text.split_whitespace()
        .map(|n| n.parse().unwrap())
        .collect()
}

#[test]
fn outermost_exports_its_group_and_nested_joins_it() {
    // [WAITER_PGID, pgid of sh, pgid of sh parent]
    let outer = pgids(&["run", "--"]);
    assert_eq!(
        outer[0], outer[1],
        "outermost child leads the exported group: {outer:?}"
    );
    assert_ne!(
        outer[1], outer[2],
        "waiter itself stays outside the group: {outer:?}"
    );
    let nested = pgids(&["run", "--", BIN, "run", "--"]);
    assert_eq!(
        nested[0], nested[1],
        "nested run does not make a new group: {nested:?}"
    );
    assert_eq!(
        nested[1], nested[2],
        "inner waiter is in the same group as its child: {nested:?}"
    );
}
