//! The window owns the lifetime of the receiver. Networking runs on a separate
//! runtime so closing the window can still wait for child-process cleanup.
use crate::{
    monitor::{Monitor, Snapshot},
    pairing, serve,
};
use anyhow::Result;
use iced::{
    Alignment, Border, Color, ContentFit, Element, Fill, Font, Size, Subscription, Task, Theme,
    color, font, keyboard,
    widget::{
        button, column, container, progress_bar, row, scrollable, space, stack, svg, text,
        text_input,
    },
    window,
};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{runtime::Handle, task::JoinHandle};

const BG: Color = color!(0x101118);
const PANEL: Color = color!(0x191b26);
const LINE: Color = color!(0x2c2e40);
const INK: Color = color!(0xf6f5ff);
const MUTED: Color = color!(0xa4a7bf);
const GREEN: Color = color!(0x66e1bb);
const ACCENT: Color = color!(0xb5aaff);
const RED: Color = color!(0xff999e);
const BOLD: Font = Font {
    weight: font::Weight::Bold,
    ..Font::DEFAULT
};

struct Worker {
    monitor: Monitor,
    task: JoinHandle<Result<i32>>,
}
type Shared = Arc<Mutex<Option<Worker>>>;
struct App {
    runtime: Handle,
    worker: Shared,
    dir: PathBuf,
    bind: String,
    draft_bind: String,
    forget_confirm: bool,
    settings: bool,
    error: String,
    actual: Option<SocketAddr>,
    snapshot: Snapshot,
    copied: Option<Instant>,
    stopping: bool,
}

#[derive(Clone, Debug)]
enum Msg {
    Refresh,
    Finished(Option<String>),
    ClearCopy(Instant),
    Stop,
    Toggle,
    Settings,
    Cancel,
    Apply,
    Bind(String),
    Forget,
    ForgetConfirm,
    Copy,
    Escape,
}

pub fn run(dir: PathBuf, bind: SocketAddr) -> Result<()> {
    let rt = tokio::runtime::Runtime::new()?;
    let runtime = rt.handle().clone();
    let owner: Shared = Arc::default();
    let worker = owner.clone();
    let boot = move || {
        let app = App {
            runtime: runtime.clone(),
            worker: worker.clone(),
            dir: dir.clone(),
            bind: bind.to_string(),
            draft_bind: String::new(),
            forget_confirm: false,
            settings: false,
            error: String::new(),
            actual: None,
            snapshot: Monitor::default().snapshot(),
            copied: None,
            stopping: false,
        };
        (app, Task::done(Msg::Toggle))
    };
    let result = iced::application(boot, App::update, App::view)
        .title("Airload Receiver")
        .theme(|_: &App| Theme::Dark)
        .style(|_, _| iced::theme::Style {
            background_color: BG,
            text_color: INK,
        })
        .window(window::Settings {
            size: Size::new(964., 660.),
            min_size: Some(Size::new(740., 580.)),
            ..Default::default()
        })
        .centered()
        .subscription(|_| {
            Subscription::batch([iced::event::listen_with(|event, _, _| match event {
                iced::Event::Keyboard(keyboard::Event::KeyPressed {
                    key: keyboard::Key::Named(keyboard::key::Named::Escape),
                    repeat: false,
                    ..
                }) => Some(Msg::Escape),
                _ => None,
            })])
        })
        .run();
    if let Some(w) = owner.lock().unwrap().take() {
        w.monitor.shutdown();
        rt.block_on(w.task)??;
    }
    result.map_err(|e| anyhow::anyhow!("{e}"))
}

// Sleep until a real change. Limit upload bursts to 30 updates per second,
// keeping only the newest snapshot instead of queueing one per 64 KiB chunk.
fn receiver_updates(
    monitor: Monitor,
    finished: tokio::sync::oneshot::Receiver<Option<String>>,
) -> Task<Msg> {
    let events = iced::futures::stream::unfold(
        Some((monitor, finished, Instant::now())),
        |state| async move {
            let (monitor, mut finished, next) = state?;
            tokio::select! {
                biased;
                result = &mut finished => Some((Msg::Finished(result.unwrap_or_else(|_|Some("Receiver stopped unexpectedly".into()))), None)),
                _ = monitor.changed() => {
                    tokio::time::sleep_until(next.into()).await;
                    let next = Instant::now() + Duration::from_millis(33);
                    Some((Msg::Refresh, Some((monitor, finished, next))))
                }
            }
        },
    );
    Task::run(events, |msg| msg)
}

impl App {
    fn start(&mut self) -> Task<Msg> {
        if self.actual.is_some() {
            return Task::none();
        }
        let _guard = self.runtime.enter();
        let result = (|| -> Result<_> {
            let receiver = pairing::receiver(&self.dir, self.bind.parse()?)?;
            Ok((receiver.local_addr()?, receiver))
        })();
        match result {
            Ok((addr, receiver)) => {
                let monitor = Monitor::default();
                self.actual = Some(addr);
                self.snapshot = monitor.snapshot();
                self.error.clear();
                let (done, finished) = tokio::sync::oneshot::channel();
                let server = serve(receiver, monitor.clone());
                let task = self.runtime.spawn(async move {
                    let result = server.await;
                    let _ = done.send(result.as_ref().err().map(|e| format!("{e:#}")));
                    result
                });
                let updates = receiver_updates(monitor.clone(), finished);
                *self.worker.lock().unwrap() = Some(Worker { monitor, task });
                return updates;
            }
            Err(e) => self.error = format!("{e:#}"),
        }
        Task::none()
    }

    fn update(&mut self, msg: Msg) -> Task<Msg> {
        match msg {
            Msg::Refresh => {
                if let Some(w) = self.worker.lock().unwrap().as_ref() {
                    self.snapshot = w.monitor.snapshot();
                }
            }
            Msg::Finished(error) => {
                self.error = match error {
                    Some(message) if message.contains("pairing PIN expired") => {
                        "PIN expired. Start the receiver for a new PIN.".into()
                    }
                    Some(message) if message.contains("early eof") => {
                        "Pairing interrupted. Start again for a new PIN.".into()
                    }
                    Some(message) => message,
                    None => String::new(),
                };
                if let Some(w) = self.worker.lock().unwrap().take() {
                    self.snapshot = w.monitor.snapshot();
                }
                if self.snapshot.pin.take().is_some() {
                    self.snapshot.trust = "Unpaired".into();
                }
                self.actual = None;
                self.stopping = false;
            }
            Msg::ClearCopy(at) => {
                if self.copied == Some(at) {
                    self.copied = None;
                }
            }
            Msg::Escape if self.settings => self.settings = false,
            Msg::Escape | Msg::Stop => {
                if let Some(w) = self.worker.lock().unwrap().as_ref()
                    && w.monitor.snapshot().active
                {
                    w.monitor.stop();
                }
            }
            Msg::Toggle if self.actual.is_none() => return self.start(),
            Msg::Toggle => {
                if let Some(w) = self.worker.lock().unwrap().as_ref() {
                    self.stopping = true;
                    w.monitor.shutdown();
                }
            }
            Msg::Settings => {
                self.draft_bind = self.bind.clone();
                self.forget_confirm = false;
                self.settings = true;
            }
            Msg::Cancel => self.settings = false,
            Msg::Bind(v) => self.draft_bind = v,
            Msg::Forget => self.forget_confirm = true,
            Msg::ForgetConfirm if self.actual.is_none() => {
                match crate::pairing::forget_client(&self.dir) {
                    Ok(()) => {
                        self.error.clear();
                        self.snapshot.trust = "Unpaired".into();
                    }
                    Err(e) => self.error = format!("{e:#}"),
                }
                self.forget_confirm = false;
            }
            Msg::ForgetConfirm => {}
            Msg::Apply if self.actual.is_none() => {
                self.bind = self.draft_bind.trim().to_owned();
                let task = self.start();
                self.settings = self.actual.is_none();
                return task;
            }
            Msg::Apply => {}
            Msg::Copy => {
                if let Some(addr) = self.actual {
                    let now = Instant::now();
                    self.copied = Some(now);
                    return Task::batch([
                        iced::clipboard::write(addr.to_string()),
                        Task::perform(
                            async { tokio::time::sleep(Duration::from_secs(2)).await },
                            move |_| Msg::ClearCopy(now),
                        ),
                    ]);
                }
            }
        }
        Task::none()
    }

    fn view(&self) -> Element<'_, Msg> {
        static LOGO: std::sync::LazyLock<svg::Handle> = std::sync::LazyLock::new(|| {
            svg::Handle::from_memory(include_bytes!("../assets/mark.svg").as_slice())
        });
        let logo = svg(LOGO.clone()).width(39).height(39);
        let mut header = row![
            logo,
            text("Airload").size(26).font(BOLD),
            text("Receiver").color(MUTED).size(18),
            space::horizontal()
        ]
        .spacing(12)
        .align_y(Alignment::Center);
        if !self.settings {
            header = header.push(action("Settings", Msg::Settings, false)).push(
                if self.snapshot.active && !self.stopping {
                    action("Stop app", Msg::Stop, true)
                } else if self.actual.is_some() {
                    action(
                        if self.stopping {
                            "Stopping…"
                        } else {
                            "Pause receiver"
                        },
                        Msg::Toggle,
                        false,
                    )
                } else {
                    action("Start receiver", Msg::Toggle, true)
                },
            );
        }
        let body = if self.settings {
            self.preferences()
        } else {
            self.dashboard()
        };
        container(
            container(column![header, body].spacing(24))
                .max_width(1040)
                .width(Fill)
                .height(Fill),
        )
        .padding([26, 32])
        .center_x(Fill)
        .height(Fill)
        .into()
    }

    fn preferences(&self) -> Element<'_, Msg> {
        let mut fields=column![text("Receiver settings").font(BOLD).size(27),
            text("Listen address").size(16),text_input("127.0.0.1:4587",&self.draft_bind).on_input(Msg::Bind).padding(12),
            text("Use loopback for testing on this computer. A LAN address allows remote connections.").size(14).color(MUTED),
            text("A client pairs on first use with a short PIN. The paired client can deploy and execute apps as your user.").size(14).color(MUTED),
        ].spacing(16);
        let control = if self.actual.is_some() {
            fields = fields.push(
                text(
                    "Pause the receiver before applying changes. This ends any active deployment.",
                )
                .color(MUTED)
                .size(14),
            );
            action("Pause receiver", Msg::Toggle, false)
        } else {
            if self.snapshot.trust == "Paired" {
                fields = fields.push(action("Forget paired client", Msg::Forget, false));
            } else {
                fields = fields
                    .push(text("No paired client. Start the receiver for a new PIN.").color(MUTED));
            }
            if self.forget_confirm {
                fields = fields.push(
                    text("Forget this paired client? It will need to pair again.").color(RED),
                );
                fields = fields.push(action("Confirm forget", Msg::ForgetConfirm, true));
            }
            action("Apply and start", Msg::Apply, true)
        };
        if !self.error.is_empty() {
            fields = fields.push(text(&self.error).color(RED));
        }
        fields = fields.push(row![
            action("Back", Msg::Cancel, false),
            space::horizontal(),
            control
        ]);
        scrollable(container(fields).padding(26).width(Fill).style(panel)).into()
    }
    fn dashboard(&self) -> Element<'_, Msg> {
        let s = &self.snapshot;
        let online = self.actual.is_some();
        let name;
        let (label, title, detail, accent) = if !self.error.is_empty() {
            (
                "OFFLINE",
                if self.error.to_ascii_lowercase().starts_with("pairing")
                    || self.error.starts_with("PIN expired")
                {
                    "Pairing ended"
                } else {
                    "Couldn’t start receiver"
                },
                self.error.clone(),
                RED,
            )
        } else if !online {
            (
                "OFFLINE",
                "Receiver paused",
                "Start the receiver to accept new builds.".into(),
                MUTED,
            )
        } else if self.stopping || s.phase == "Stopping" {
            (
                "STOPPING",
                "Ending session",
                "Closing connections and cleaning up…".into(),
                ACCENT,
            )
        } else if s.active {
            name = if s.entry.is_empty() {
                "Connecting…".into()
            } else {
                short(&s.entry, 23)
            };
            let phase = match s.phase.as_str() {
                "Receiving" => "RECEIVING",
                "Running" => "RUNNING",
                _ => "CONNECTED",
            };
            (phase, name.as_str(), format!("From {}", s.peer), GREEN)
        } else if s.pin.is_some() {
            (
                "PAIRING",
                "Pair a client",
                "Enter this PIN on the client within 2 minutes.".into(),
                ACCENT,
            )
        } else if s.phase == "Ready" {
            (
                "ONLINE",
                "Ready to receive",
                "Your paired client can deploy and run apps.".into(),
                GREEN,
            )
        } else {
            (
                "PAIRING",
                "Starting receiver",
                "Preparing the pairing session…".into(),
                ACCENT,
            )
        };
        let dot = container(space().width(9).height(9)).style(move |_| container::Style {
            background: Some(accent.into()),
            border: Border::default().rounded(5),
            ..Default::default()
        });
        let mut status = column![
            row![dot, text(label).size(13).font(BOLD).color(accent)]
                .spacing(9)
                .align_y(Alignment::Center),
            text(title.to_owned()).font(BOLD).size(36),
            text(short(&detail, 56)).color(color!(0xc5c6de)).size(16)
        ]
        .spacing(11);
        if let Some(pin) = &s.pin {
            status = status.push(text(pin).font(Font::MONOSPACE).size(48).color(ACCENT));
        }
        if s.phase == "Receiving" && online {
            let fraction = s.received as f32 / s.total.max(1) as f32;
            status = status.push(
                row![
                    progress_bar(0.0..=1.0, fraction).length(230).girth(7),
                    text(format!("{:.0}%", fraction * 100.)).size(14)
                ]
                .spacing(12)
                .align_y(Alignment::Center),
            );
        }
        static BACKDROP: std::sync::LazyLock<svg::Handle> = std::sync::LazyLock::new(|| {
            svg::Handle::from_memory(include_bytes!("../assets/flight.svg").as_slice())
        });
        let backdrop = svg(BACKDROP.clone())
            .width(Fill)
            .height(214)
            .content_fit(ContentFit::Fill);
        let hero = stack![backdrop, container(status).padding([12, 34]).center_y(214)];
        let addr = self
            .actual
            .map(|a| a.to_string())
            .unwrap_or_else(|| self.bind.clone());
        let mut address = row![text(addr).font(Font::MONOSPACE).size(16)]
            .spacing(12)
            .align_y(Alignment::Center);
        if online {
            address = address.push(action(
                if self.copied.is_some() {
                    "Copied"
                } else {
                    "Copy"
                },
                Msg::Copy,
                false,
            ));
        }
        let platform = match std::env::consts::OS {
            "macos" => "macOS",
            "linux" => "Linux",
            "windows" => "Windows",
            v => v,
        };
        let info = row![
            column![caption("Listen address"), address]
                .spacing(6)
                .width(iced::Length::FillPortion(5)),
            column![
                caption("Platform"),
                text(format!("{platform}  /  {}", std::env::consts::ARCH)).size(16)
            ]
            .spacing(14)
            .width(iced::Length::FillPortion(3)),
            column![caption("Pairing"), text(&s.trust).size(16)]
                .spacing(14)
                .width(iced::Length::FillPortion(3))
        ]
        .spacing(12);
        let mut events = column![].spacing(12);
        for line in &s.history {
            events = events.push(event_row(
                line,
                if line.starts_with("Error") {
                    RED
                } else {
                    ACCENT
                },
            ));
        }
        if !self.error.is_empty() {
            events = events.push(event_row(&self.error, RED));
        } else if online {
            events = events.push(event_row("Receiver started", GREEN));
        } else {
            events = events.push(event_row("Receiver paused", MUTED));
        }
        let activity = column![
            row![
                text("Activity").font(BOLD).size(20),
                space::horizontal(),
                text("Latest first").color(MUTED).size(13)
            ]
            .align_y(Alignment::Center),
            scrollable(events.width(Fill)).height(Fill)
        ]
        .spacing(16);
        column![
            hero,
            container(info).padding([18, 24]).width(Fill).style(panel),
            container(activity)
                .width(Fill)
                .height(Fill)
                .style(panel)
                .padding([20, 24])
        ]
        .spacing(18)
        .into()
    }
}

fn short(s: &str, n: usize) -> String {
    if s.chars().count() > n {
        format!("{}…", s.chars().take(n - 1).collect::<String>())
    } else {
        s.to_owned()
    }
}
fn event_row(line: &str, accent: Color) -> Element<'_, Msg> {
    row![
        container(space().width(7).height(7)).style(move |_| container::Style {
            background: Some(accent.into()),
            border: Border::default().rounded(5),
            ..Default::default()
        }),
        text(line).size(15).color(color!(0xd0d2e2))
    ]
    .spacing(12)
    .align_y(Alignment::Center)
    .into()
}
fn caption(s: &str) -> Element<'_, Msg> {
    text(s).size(14).color(MUTED).into()
}
fn panel(_: &Theme) -> container::Style {
    container::Style {
        background: Some(PANEL.into()),
        border: Border::default().rounded(15).width(1).color(LINE),
        ..Default::default()
    }
}
fn action(label: &str, msg: Msg, primary: bool) -> Element<'_, Msg> {
    button(text(label).size(15))
        .padding([9, 15])
        .on_press(msg)
        .style(move |_, state| {
            let hover = matches!(state, button::Status::Hovered | button::Status::Pressed);
            let bg = match (primary, hover) {
                (true, true) => color!(0x897bff),
                (true, false) => color!(0x705ced),
                (false, true) => color!(0x36384e),
                _ => color!(0x252736),
            };
            button::Style {
                background: Some(bg.into()),
                text_color: INK,
                border: Border::default().rounded(9).width(1).color(if primary {
                    color!(0x9386ff)
                } else {
                    color!(0x393b50)
                }),
                ..Default::default()
            }
        })
        .into()
}
