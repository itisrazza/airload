use std::{
    net::IpAddr,
    sync::{Arc, Mutex},
};
use tokio::sync::{Notify, watch};

#[derive(Clone)]
pub struct Snapshot {
    pub active: bool,
    pub phase: String,
    pub pin: Option<String>,
    pub sender: Option<IpAddr>,
    pub approved: bool,
    pub trust: String,
    pub peer: String,
    pub entry: String,
    pub received: u64,
    pub total: u64,
    pub history: Vec<String>,
}

struct State {
    snapshot: Snapshot,
    current: Option<quinn::Connection>,
    action: Option<watch::Sender<Option<bool>>>,
}

#[derive(Clone)]
pub struct Monitor {
    state: Arc<Mutex<State>>,
    shutdown: Arc<Notify>,
    changed: Arc<Notify>,
}

impl Default for Monitor {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                snapshot: Snapshot {
                    active: false,
                    phase: "Ready".into(),
                    pin: None,
                    sender: None,
                    approved: false,
                    trust: "Unpaired".into(),
                    peer: String::new(),
                    entry: String::new(),
                    received: 0,
                    total: 0,
                    history: Vec::new(),
                },
                current: None,
                action: None,
            })),
            shutdown: Arc::new(Notify::new()),
            changed: Arc::new(Notify::new()),
        }
    }
}

impl Monitor {
    pub(crate) fn request(&self, ip: IpAddr, pin: String) -> watch::Receiver<Option<bool>> {
        let (tx, rx) = watch::channel(None);
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.sender = Some(ip);
            s.snapshot.pin = Some(pin);
            s.snapshot.approved = false;
            s.snapshot.trust = "Unpaired".into();
            s.snapshot.phase = "Pairing".into();
            s.action = Some(tx);
            self.changed.notify_one();
        }
        rx
    }
    pub(crate) fn clear_request(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.sender = None;
            s.snapshot.pin = None;
            s.snapshot.approved = false;
            s.snapshot.trust = "Unpaired".into();
            s.snapshot.phase = "Ready".into();
            s.action = None;
            self.changed.notify_one();
        }
    }
    #[cfg(feature = "gui")]
    pub fn decide(&self, shown: &Snapshot, trust: bool) {
        if let Ok(mut s) = self.state.lock()
            && s.snapshot.pin == shown.pin
            && s.snapshot.sender == shown.sender
            && let Some(tx) = &s.action
            && *tx.borrow() != Some(false)
        {
            tx.send_replace(Some(trust));
            s.snapshot.approved = trust;
            self.changed.notify_one();
        }
    }

    pub(crate) fn record(&self, event: String) {
        if let Ok(mut s) = self.state.lock() {
            push(&mut s.snapshot, event);
            self.changed.notify_one();
        }
    }

    pub(crate) fn pairing(&self, pin: Option<String>, status: &str) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.pin = pin;
            s.snapshot.sender = None;
            s.snapshot.approved = false;
            s.snapshot.trust = status.into();
            s.snapshot.phase = if status == "Paired" || status == "Unpaired" {
                "Ready"
            } else {
                "Pairing"
            }
            .into();
            self.changed.notify_one();
        }
    }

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
            self.changed.notify_one();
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
                pin: None,
                sender: None,
                approved: false,
                trust: String::new(),
                peer: String::new(),
                entry: String::new(),
                received: 0,
                total: 0,
                history: Vec::new(),
            })
    }

    // A single pending notification covers every change until the next frame.
    #[cfg(feature = "gui")]
    pub(crate) async fn changed(&self) {
        self.changed.notified().await;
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
            self.changed.notify_one();
        }
    }
    pub(crate) fn receiving(&self, entry: &str, total: u64) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.phase = "Receiving".into();
            s.snapshot.entry = entry.into();
            s.snapshot.received = 0;
            s.snapshot.total = total;
            self.changed.notify_one();
        }
    }
    pub(crate) fn progress(&self, received: u64) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.received = received;
            self.changed.notify_one();
        }
    }
    pub(crate) fn running(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.phase = "Running".into();
            let entry = s.snapshot.entry.clone();
            push(&mut s.snapshot, format!("Launching {entry}"));
            self.changed.notify_one();
        }
    }
    pub(crate) fn exit_code(&self, code: i32) {
        if let Ok(mut s) = self.state.lock() {
            push(&mut s.snapshot, format!("Exited with code {code}"));
            self.changed.notify_one();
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
            self.changed.notify_one();
        }
    }
    pub(crate) fn offline(&self) {
        if let Ok(mut s) = self.state.lock() {
            s.snapshot.active = false;
            s.snapshot.phase = "Offline".into();
            s.snapshot.pin = None;
            s.current = None;
            self.changed.notify_one();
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
    fn approval_is_scoped_to_the_displayed_request() {
        let monitor = Monitor::default();
        let ip = "127.0.0.1".parse().unwrap();
        let first = monitor.request(ip, "12345678".into());
        let shown = monitor.snapshot();
        monitor.decide(&shown, true);
        assert_eq!(*first.borrow(), Some(true));
        monitor.clear_request();
        let second = monitor.request(ip, "87654321".into());
        monitor.decide(&shown, true);
        assert_eq!(*second.borrow(), None);
        let current = monitor.snapshot();
        monitor.decide(&current, false);
        monitor.decide(&current, true);
        assert_eq!(*second.borrow(), Some(false));
    }

    #[tokio::test]
    async fn burst_updates_coalesce_and_idle_monitor_stays_quiet() {
        use tokio::time::{Duration, timeout};
        let monitor = Monitor::default();
        monitor.pairing(None, "Paired");
        let observer = monitor.clone();
        monitor.receiving("probe", 1000);
        for i in 1..=1000 {
            monitor.progress(i);
        }
        timeout(Duration::from_secs(1), observer.changed())
            .await
            .unwrap();
        assert_eq!(observer.snapshot().received, 1000);
        assert!(
            timeout(Duration::from_millis(20), observer.changed())
                .await
                .is_err()
        );
        monitor.running();
        timeout(Duration::from_secs(1), observer.changed())
            .await
            .unwrap();
        assert_eq!(observer.snapshot().phase, "Running");
        monitor.ended(&Ok(()));
        timeout(Duration::from_secs(1), observer.changed())
            .await
            .unwrap();
        assert_eq!(observer.snapshot().phase, "Ready");
    }

    #[test]
    fn records_progress_and_resets_after_exit() {
        let monitor = Monitor::default();
        monitor.pairing(None, "Paired");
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
        monitor.pairing(None, "Paired");
        monitor.stop();
        assert_eq!(monitor.snapshot().phase, "Ready");
        monitor.shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(1), monitor.wait_shutdown())
            .await
            .unwrap();
    }
}
