use anyhow::{Context, Result};
use std::path::Path;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

/// A chunk of output from a supervised process, or its final exit status.
#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Out(Vec<u8>),
    Err(Vec<u8>),
    Exit(i32),
}

const CHUNK_SIZE: usize = 8 * 1024;

/// Runs an already verified executable staged beneath `root` and supervises it.
///
/// The executable is invoked directly (without a shell), with `root` as its
/// working directory and no stdin. Output is delivered in bounded chunks. The
/// process tree is stopped when `stop` fires or the event receiver is dropped.
pub async fn run(
    root: &Path,
    entry: &str,
    args: &[String],
    events: mpsc::Sender<Event>,
    stop: oneshot::Receiver<()>,
) -> Result<()> {
    let executable = root.join(entry);
    let mut command = Command::new(&executable);
    command
        .args(args)
        .current_dir(root)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());

    #[cfg(unix)]
    command.process_group(0);
    command.kill_on_drop(true);

    let mut child = command
        .spawn()
        .with_context(|| format!("failed to start staged executable {}", executable.display()))?;
    #[cfg(unix)]
    let pid = child.id().context("started process has no process id")?;
    let stdout = child.stdout.take().context("child stdout was not piped")?;
    let stderr = child.stderr.take().context("child stderr was not piped")?;
    let out_task = tokio::spawn(pump(stdout, events.clone(), true));
    let err_task = tokio::spawn(pump(stderr, events.clone(), false));

    let status = tokio::select! {
        result = child.wait() => Some(result.context("waiting for staged process")?),
        _ = stop => None,
        _ = events.closed() => None,
    };

    // Let a cancelled application flush state before forcing the group down.
    #[cfg(unix)]
    if status.is_none() {
        unsafe {
            libc::killpg(pid as libc::pid_t, libc::SIGTERM);
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), child.wait()).await;
    }
    // Descendants can keep the output pipes open after the leader returns.
    #[cfg(unix)]
    unsafe {
        libc::killpg(pid as libc::pid_t, libc::SIGKILL);
    }
    if status.is_none() {
        let _ = child.start_kill();
        child.wait().await?;

        out_task.abort();
        err_task.abort();
        let _ = out_task.await;
        let _ = err_task.await;
    } else {
        join_reader(out_task).await?;
        join_reader(err_task).await?;
    }

    if let Some(status) = status {
        let code = status.code().unwrap_or_else(|| {
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                128 + status.signal().unwrap_or(0)
            }
            #[cfg(not(unix))]
            {
                -1
            }
        });
        let _ = events.send(Event::Exit(code)).await;
    }
    Ok(())
}

async fn pump<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    events: mpsc::Sender<Event>,
    is_stdout: bool,
) -> Result<()> {
    let mut buffer = vec![0; CHUNK_SIZE];
    loop {
        let count = reader
            .read(&mut buffer)
            .await
            .context("failed reading child output")?;
        if count == 0 {
            return Ok(());
        }
        let chunk = buffer[..count].to_vec();
        let event = if is_stdout {
            Event::Out(chunk)
        } else {
            Event::Err(chunk)
        };
        if events.send(event).await.is_err() {
            return Ok(());
        }
    }
}

async fn join_reader(task: JoinHandle<Result<()>>) -> Result<()> {
    task.await.context("output reader task failed")??;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use tokio::time::{Duration, timeout};

    #[cfg(unix)]
    async fn write_script(dir: &Path, name: &str, script: &str) {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(name);
        tokio::fs::write(&path, script).await.unwrap();
        let mut perms = tokio::fs::metadata(&path).await.unwrap().permissions();
        perms.set_mode(0o755);
        tokio::fs::set_permissions(path, perms).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn streams_output_and_exit_status() {
        let dir = tempdir().unwrap();
        write_script(
            dir.path(),
            "run",
            "#!/bin/sh\nprintf out\nprintf err >&2\nexit 7\n",
        )
        .await;
        let (tx, mut rx) = mpsc::channel(8);
        let (_stop_tx, stop_rx) = oneshot::channel();
        run(dir.path(), "run", &[], tx, stop_rx).await.unwrap();
        let mut got_out = false;
        let mut got_err = false;
        let mut got_exit = false;
        while let Ok(Some(event)) = timeout(Duration::from_millis(20), rx.recv()).await {
            match event {
                Event::Out(b) if b == b"out" => got_out = true,
                Event::Err(b) if b == b"err" => got_err = true,
                Event::Exit(7) => got_exit = true,
                _ => {}
            }
        }
        assert!(got_out && got_err && got_exit);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_terminates_process() {
        let dir = tempdir().unwrap();
        write_script(dir.path(), "run", "#!/bin/sh\nsleep 30\n").await;
        let (tx, _rx) = mpsc::channel(8);
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(async move { run(dir.path(), "run", &[], tx, stop_rx).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = stop_tx.send(());
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn receiver_drop_terminates_process() {
        let dir = tempdir().unwrap();
        write_script(dir.path(), "run", "#!/bin/sh\nsleep 30\n").await;
        let (tx, rx) = mpsc::channel(8);
        let (_stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(async move { run(dir.path(), "run", &[], tx, stop_rx).await });
        drop(rx);
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
