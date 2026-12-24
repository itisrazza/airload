use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub active: bool,
    pub phase: String,
    pub peer: String,
    pub entry: String,
    pub received: u64,
    pub total: u64,
    pub history: Vec<String>,
}

struct State {
    snapshot: Snapshot,
    current: Option<quinn::Connection>,
}

#[derive(Clone)]
pub struct Monitor {
    state: Arc<Mutex<State>>,
    shutdown: Arc<Notify>,
}

impl Default for Monitor {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                snapshot: Snapshot {
                    active: false,
                    phase: "Ready".into(),
                    peer: String::new(),
                    entry: String::new(),
                    received: 0,
                    total: 0,
                    history: Vec::new(),
                },
                current: None,
            })),
            shutdown: Arc::new(Notify::new()),
        }
    }
}

impl Monitor {
    #[cfg(feature = "gui")]
    pub fn shutdown(&self) {
        self.stop();
        self.shutdown.notify_one();
    }

    pub fn stop(&self) {
        if let Ok(mut state) = self.state.lock()
            && let Some(conn) = &state.current
        {
            conn.close(0u8.into(), b"stopped by operator");
            state.snapshot.phase = "Stopping".into();
        }
    }

    #[cfg(feature = "gui")]
    pub fn snapshot(&self) -> Snapshot {
        self.state
            .lock()
            .map(|s| s.snapshot.clone())
            .unwrap_or_else(|_| Snapshot {
                active: false,
                phase: "Offline".into(),
                peer: String::new(),
                entry: String::new(),
                received: 0,
                total: 0,
                history: Vec::new(),
            })
    }

    pub(crate) async fn wait_shutdown(&self) {
        self.shutdown.notified().await;
    }
    pub(crate) fn connected(&self, conn: quinn::Connection) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.active = true;
            s.snapshot.phase = "Connected".into();
            s.snapshot.peer = conn.remote_address().to_string();
            s.snapshot.entry.clear();
            s.snapshot.received = 0;
            s.snapshot.total = 0;
            s.current = Some(conn);
            let event = format!("Connected {}", s.snapshot.peer);
            push(&mut s.snapshot, event);
        }
    }
    pub(crate) fn receiving(&self, entry: &str, total: u64) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.phase = "Receiving".into();
            s.snapshot.entry = entry.into();
            s.snapshot.received = 0;
            s.snapshot.total = total;
        }
    }
    pub(crate) fn progress(&self, received: u64) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.received = received;
        }
    }
    pub(crate) fn running(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.phase = "Running".into();
            let entry = s.snapshot.entry.clone();
            push(&mut s.snapshot, format!("Launching {entry}"));
        }
    }
    pub(crate) fn exit_code(&self, code: i32) {
        if let Ok(mut s) = self.state.lock() {
            push(&mut s.snapshot, format!("Exited with code {code}"));
        }
    }

    pub(crate) fn ended(&self, result: &anyhow::Result<()>) {
        if let Ok(mut s) = self.state.lock() {
            if s.snapshot.phase == "Stopping" {
                push(&mut s.snapshot, "Stopped by receiver".into());
            } else if let Err(e) = result {
                push(&mut s.snapshot, format!("Error: {e:#}"));
            }
            s.snapshot.active = false;
            s.snapshot.phase = "Ready".into();
            s.snapshot.peer.clear();
            s.snapshot.entry.clear();
            s.snapshot.received = 0;
            s.snapshot.total = 0;
            s.current = None;
        }
    }
    pub(crate) fn offline(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.active = false;
            s.snapshot.phase = "Offline".into();
            s.current = None;
        }
    }
}

fn push(snapshot: &mut Snapshot, event: String) {
    snapshot.history.insert(0, event);
    snapshot.history.truncate(20);
}

#[cfg(all(test, feature = "gui"))]
mod tests {
    use super::*;

    #[test]
    fn records_progress_and_resets_after_exit() {
        let monitor = Monitor::default();
        monitor.receiving("bin/game", 100);
        monitor.progress(42);
        let upload = monitor.snapshot();
        assert_eq!(upload.phase, "Receiving");
        assert_eq!((upload.received, upload.total), (42, 100));
        monitor.running();
        assert_eq!(monitor.snapshot().phase, "Running");
        monitor.exit_code(7);
        monitor.ended(&Ok(()));
        let ready = monitor.snapshot();
        assert_eq!(ready.phase, "Ready");
        assert!(ready.entry.is_empty());
        assert_eq!((ready.received, ready.total), (0, 0));
        assert_eq!(ready.history, ["Exited with code 7", "Launching bin/game"]);
    }

    #[tokio::test]
    async fn idle_stop_is_harmless_and_shutdown_is_remembered() {
        let monitor = Monitor::default();
        monitor.stop();
        assert_eq!(monitor.snapshot().phase, "Ready");
        monitor.shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(1), monitor.wait_shutdown())
            .await
            .unwrap();
    }
}
