//! Real processes, no sleeps.
use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use waiter::wait_for_exit;

const BOUND: Duration = Duration::from_secs(30);
const BIN: &str = env!("CARGO_BIN_EXE_waiter");

fn finish(child: &mut Child) -> i32 {
    wait_for_exit(child, BOUND, "waiter")
        .unwrap()
        .code()
        .unwrap_or(-1)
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
