//! Async (tokio) waits. Same contract as the sync API: every wait has a bound and
//! fails with `WaitError::TimedOut`. Timers are tokio's, so a paused test clock works.
use crate::{StreamEnd, WaitError};
use std::future::{poll_fn, Future};
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
#[cfg(feature = "process")]
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::Notify;
use tokio::time::{timeout, Instant};

fn timed_out(what: &str, bound: Duration, start: Instant, last: String) -> WaitError {
    WaitError::TimedOut {
        what: what.into(),
        bound,
        elapsed: start.elapsed(),
        last,
    }
}

/// Async twin of `waiter::wait_for_stream`: read until `until(received)` holds, the stream
/// ends, or `quiet` passes with nothing received.
pub async fn wait_for_stream<R: AsyncRead + Unpin>(
    reader: &mut R,
    bound: Duration,
    quiet: Option<Duration>,
    mut until: impl FnMut(&[u8]) -> bool,
    what: &str,
) -> Result<(StreamEnd, Vec<u8>), WaitError> {
    let start = Instant::now();
    let mut received = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let left = bound.saturating_sub(start.elapsed());
        let silent = quiet.filter(|q| *q <= left);
        let mut buf = ReadBuf::new(&mut chunk);
        let read = poll_fn(|cx| Pin::new(&mut *reader).poll_read(cx, &mut buf));
        match timeout(silent.unwrap_or(left), read).await {
            Err(_) if silent.is_some() => return Ok((StreamEnd::Quiet, received)),
            Err(_) => break,
            Ok(done) => done?,
        }
        if buf.filled().is_empty() {
            return Ok((StreamEnd::Ended, received));
        }
        received.extend_from_slice(buf.filled());
        if until(&received) {
            return Ok((StreamEnd::Matched, received));
        }
        if start.elapsed() >= bound {
            break;
        }
    }
    let last = format!("{} bytes received", received.len());
    Err(timed_out(what, bound, start, last))
}

/// Last resort for conditions no OS event covers. Re-runs `check` every `interval`;
/// any `Err(state)` is retried until `bound`, and the last state is named in the error.
pub async fn wait_for_condition<F, Fut>(
    mut check: F,
    bound: Duration,
    interval: Duration,
    what: &str,
) -> Result<(), WaitError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let start = Instant::now();
    let mut last = String::from("never checked");
    let polled = timeout(bound, async {
        loop {
            match check().await {
                Ok(()) => return,
                Err(state) => last = state,
            }
            tokio::time::sleep(interval).await;
        }
    })
    .await;
    match polled {
        Ok(()) => Ok(()),
        Err(_) => Err(timed_out(
            what,
            bound,
            start,
            format!("{last} (polled every {interval:?})"),
        )),
    }
}

/// Wait until a TCP connect to `addr` succeeds (retried every 50 ms: a refused connect has no event).
pub async fn wait_for_port(addr: SocketAddr, bound: Duration, what: &str) -> Result<(), WaitError> {
    let check = || async move {
        tokio::net::TcpStream::connect(addr)
            .await
            .map(drop)
            .map_err(|e| format!("connect {addr}: {e}"))
    };
    wait_for_condition(check, bound, Duration::from_millis(50), what).await
}

#[cfg(feature = "process")]
/// Wait for `child` to exit and reap it. On timeout the child is left running.
pub async fn wait_for_exit(
    child: &mut tokio::process::Child,
    bound: Duration,
    what: &str,
) -> Result<ExitStatus, WaitError> {
    let start = Instant::now();
    match timeout(bound, child.wait()).await {
        Ok(status) => Ok(status?),
        Err(_) => {
            let pid = child.id().map_or("?".into(), |p| p.to_string());
            Err(timed_out(
                what,
                bound,
                start,
                format!("pid {pid} still running"),
            ))
        }
    }
}

/// Wait until `path` exists, woken by a watch on its directory (no polling).
pub async fn wait_for_file(path: &Path, bound: Duration, what: &str) -> Result<(), WaitError> {
    use notify::{RecursiveMode, Watcher};
    let start = Instant::now();
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let wake = Arc::new(Notify::new());
    let tx = wake.clone();
    let io_err = |e: notify::Error| WaitError::Io(std::io::Error::other(e));
    let mut watcher = notify::recommended_watcher(move |_| tx.notify_one()).map_err(io_err)?;
    watcher
        .watch(parent, RecursiveMode::NonRecursive)
        .map_err(io_err)?;
    // Check after the watch exists, so a creation in between is not missed.
    let seen = timeout(bound, async {
        while !path.exists() {
            wake.notified().await;
        }
    })
    .await;
    seen.map_err(|_| {
        timed_out(
            what,
            bound,
            start,
            format!("{} does not exist", path.display()),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    const S: Duration = Duration::from_secs(1);

    fn is_timeout<T: std::fmt::Debug>(r: Result<T, WaitError>) -> (String, Duration) {
        match r {
            Err(WaitError::TimedOut { last, elapsed, .. }) => (last, elapsed),
            other => panic!("expected TimedOut, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn port_connects_once_listening() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        wait_for_port(l.local_addr().unwrap(), S * 5, "port")
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn port_times_out_on_paused_clock_without_wall_time() {
        let addr = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        let wall = std::time::Instant::now();
        // The paused clock auto-advances to the bound while a real connect is still in
        // flight, so `last` may be "never checked"; condition_times_out_naming_last_state
        // owns the last-state message.
        let (_, elapsed) = is_timeout(wait_for_port(addr, Duration::from_secs(3600), "port").await);
        assert!(elapsed >= Duration::from_secs(3600));
        assert!(wall.elapsed() < Duration::from_secs(30), "used real time");
    }

    #[tokio::test(start_paused = true)]
    async fn condition_retries_err_then_succeeds() {
        let n = AtomicU32::new(0);
        let check = || async {
            if n.fetch_add(1, Ordering::SeqCst) < 3 {
                Err("not yet".into())
            } else {
                Ok(())
            }
        };
        wait_for_condition(check, S * 10, Duration::from_millis(100), "cond")
            .await
            .unwrap();
        assert_eq!(n.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn condition_times_out_naming_last_state() {
        let r = wait_for_condition(
            || async { Err("still 3".into()) },
            S,
            Duration::from_millis(100),
            "cond",
        )
        .await;
        let (last, _) = is_timeout(r);
        assert!(
            last.contains("still 3") && last.contains("polled every"),
            "{last}"
        );
    }

    #[cfg(feature = "process")]
    #[tokio::test]
    async fn exit_returns_status() {
        let mut c = tokio::process::Command::new("sh")
            .args(["-c", "exit 3"])
            .spawn()
            .unwrap();
        let st = wait_for_exit(&mut c, S * 10, "sh").await.unwrap();
        assert_eq!(st.code(), Some(3));
    }

    #[cfg(feature = "process")]
    #[tokio::test(start_paused = true)]
    async fn exit_times_out_and_leaves_child_running() {
        let mut c = tokio::process::Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let (last, _) = is_timeout(wait_for_exit(&mut c, S, "sleep").await);
        assert!(last.contains("still running"), "{last}");
        assert!(c.try_wait().unwrap().is_none());
    }

    #[tokio::test]
    async fn file_wakes_on_creation() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("ready");
        let q = p.clone();
        let t = tokio::spawn(async move { wait_for_file(&q, S * 10, "file").await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::write(&p, b"x").unwrap();
        t.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn file_times_out_when_never_created() {
        let dir = tempfile::tempdir().unwrap();
        let (last, _) = is_timeout(wait_for_file(&dir.path().join("no"), S, "file").await);
        assert!(last.contains("does not exist"), "{last}");
    }

    #[tokio::test]
    async fn stream_returns_on_match_quiet_and_end() {
        use std::io::Write;
        let (mut writer, reader) = std::os::unix::net::UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        let mut reader = tokio::net::UnixStream::from_std(reader).unwrap();
        writer.write_all(b"hi").unwrap();
        let got = wait_for_stream(&mut reader, S * 10, None, |b| b == b"hi", "hi")
            .await
            .unwrap();
        assert_eq!(got, (StreamEnd::Matched, b"hi".to_vec()));
        let quiet = Some(Duration::from_millis(100));
        let got = wait_for_stream(&mut reader, S * 10, quiet, |_| false, "silence")
            .await
            .unwrap();
        assert_eq!(got.0, StreamEnd::Quiet);
        let (last, _) = is_timeout(
            wait_for_stream(
                &mut reader,
                Duration::from_millis(100),
                None,
                |_| false,
                "no data",
            )
            .await,
        );
        assert!(last.contains("0 bytes"), "{last}");
        drop(writer);
        let got = wait_for_stream(&mut reader, S * 10, None, |_| false, "close")
            .await
            .unwrap();
        assert_eq!(got.0, StreamEnd::Ended);
    }
}
