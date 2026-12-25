//! The window owns the lifetime of the receiver. Networking runs on a separate
//! runtime so closing the window can still wait for child-process cleanup.
use crate::{
    monitor::{Monitor, Snapshot},
    pairing, serve,
};
use anyhow::Result;
use iced::{
    Alignment, Border, Color, Element, Fill, Font, Size, Subscription, Task, Theme, color, font,
    keyboard,
    widget::{
        button, column, container, progress_bar, responsive, row, scrollable, space, stack, svg,
        text, text_input,
    },
    window,
};
use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{runtime::Handle, task::JoinHandle};

const BG: Color = Color::BLACK;
const INK: Color = Color::WHITE;
const MUTED: Color = color!(0xbababd);
const RED: Color = color!(0xffaaa5);
const FACE: Font = Font::with_name("AirLoad Nunito Sans 540");
const BOLD: Font = Font {
    weight: font::Weight::ExtraBold,
    ..FACE
};
const PIN: Font = Font {
    weight: font::Weight::Bold,
    ..Font::with_name("IBM Plex Mono")
};

#[derive(Clone, Copy, PartialEq)]
enum Page {
    Home,
    Settings,
    Information,
    Fonts,
}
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
    page: Page,
    blocked: Vec<IpAddr>,
    focus: Option<usize>,
    quitting: bool,
    error: String,
    actual: Option<SocketAddr>,
    snapshot: Snapshot,
    copied: Option<Instant>,
    stopping: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Msg {
    Refresh,
    Finished(Option<String>),
    ClearCopy(Instant),
    Stop,
    Toggle,
    Settings,
    Information,
    Fonts,
    Trust,
    Ban,
    Unban(IpAddr),
    Quit,
    Step(bool),
    Activate,
    Cancel,
    Apply,
    Bind(String),
    Forget,
    ForgetConfirm,
    Copy,
    Escape,
    #[cfg(target_os = "linux")]
    Gamepad(crate::gamepad::Press),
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
            page: Page::Home,
            blocked: Vec::new(),
            focus: None,
            quitting: false,
            error: String::new(),
            actual: None,
            snapshot: Monitor::default().snapshot(),
            copied: None,
            stopping: false,
        };
        (app, Task::done(Msg::Toggle))
    };
    let result = iced::application(boot, App::update, App::view)
        .title("AirLoad Receiver")
        .font(include_bytes!("../assets/fonts/NunitoSans540-Regular.ttf").as_slice())
        .font(include_bytes!("../assets/fonts/NunitoSans540-Bold.ttf").as_slice())
        .font(include_bytes!("../assets/fonts/IBMPlexMono-Bold.ttf").as_slice())
        .default_font(FACE)
        .theme(|_: &App| Theme::Dark)
        .style(|_, _| iced::theme::Style {
            background_color: BG,
            text_color: INK,
        })
        .window(window::Settings {
            size: Size::new(1280., 800.),
            min_size: Some(Size::new(680., 420.)),
            ..Default::default()
        })
        .centered()
        .exit_on_close_request(false)
        .subscription(|_| {
            Subscription::batch([
                window::close_requests().map(|_| Msg::Quit),
                #[cfg(target_os = "linux")]
                Subscription::run(crate::gamepad::presses).map(Msg::Gamepad),
                iced::event::listen_with(|event, status, _| {
                    use keyboard::key::Named;
                    let iced::Event::Keyboard(keyboard::Event::KeyPressed {
                        key: keyboard::Key::Named(key),
                        repeat: false,
                        modifiers,
                        ..
                    }) = event
                    else {
                        return None;
                    };
                    match key {
                        Named::Escape => Some(Msg::Escape),
                        _ if status == iced::event::Status::Captured => None,
                        Named::ArrowLeft | Named::ArrowUp => Some(Msg::Step(false)),
                        Named::ArrowRight | Named::ArrowDown => Some(Msg::Step(true)),
                        Named::Tab => Some(Msg::Step(!modifiers.shift())),
                        Named::Enter | Named::Space => Some(Msg::Activate),
                        _ => None,
                    }
                }),
            ])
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
                    let next = w.monitor.snapshot();
                    if next.pin != self.snapshot.pin || next.active != self.snapshot.active {
                        self.focus = None;
                        if next.pin.is_some() {
                            self.page = Page::Home;
                        }
                    }
                    self.snapshot = next;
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
                if self.quitting {
                    return iced::exit();
                }
            }
            Msg::ClearCopy(at) => {
                if self.copied == Some(at) {
                    self.copied = None;
                }
            }
            // The running game reads the same controller.
            #[cfg(target_os = "linux")]
            Msg::Gamepad(_) if self.snapshot.active => {}
            #[cfg(target_os = "linux")]
            Msg::Gamepad(press) => {
                use crate::gamepad::Press;
                return self.update(match press {
                    Press::Previous => Msg::Step(false),
                    Press::Next => Msg::Step(true),
                    Press::Select => Msg::Activate,
                    Press::Back => Msg::Escape,
                });
            }
            Msg::Escape if self.page != Page::Home => {
                self.page = Page::Home;
                self.focus = None;
            }
            Msg::Fonts => {
                self.page = Page::Fonts;
                self.focus = None;
            }
            Msg::Information => {
                self.page = Page::Information;
                self.focus = None;
            }
            Msg::Quit => {
                if self.actual.is_none() {
                    return iced::exit();
                }
                self.quitting = true;
                return self.update(Msg::Toggle);
            }
            Msg::Step(forward) => {
                let n = self.actions().len();
                self.focus = Some(match self.focus {
                    None if forward => 0,
                    None => n - 1,
                    Some(i) if forward => (i + 1) % n,
                    Some(i) => (i + n - 1) % n,
                });
            }
            Msg::Activate => {
                if let Some(action) = self.focused() {
                    self.focus = None;
                    return self.update(action);
                }
            }
            Msg::Trust | Msg::Ban => {
                if let Some(w) = self.worker.lock().unwrap().as_ref() {
                    w.monitor.decide(&self.snapshot, matches!(msg, Msg::Trust));
                }
                self.focus = None;
            }
            Msg::Unban(ip) => match pairing::unban(&self.dir, ip) {
                Ok(()) => self.blocked.retain(|a| *a != ip),
                Err(e) => self.error = format!("{e:#}"),
            },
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
                self.focus = None;
                self.page = Page::Settings;
                match pairing::banned(&self.dir) {
                    Ok(list) => self.blocked = list,
                    Err(e) => self.error = format!("{e:#}"),
                }
            }
            Msg::Cancel => {
                self.page = Page::Home;
                self.focus = None;
            }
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
                if self.actual.is_some() {
                    self.page = Page::Home;
                }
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
        responsive(move |size| self.layout(size)).into()
    }

    /// Everything a keyboard or controller can reach on this page, in screen order.
    fn actions(&self) -> Vec<Msg> {
        let stopped = self.actual.is_none();
        match self.page {
            Page::Home => self.controls().into_iter().map(|(_, _, msg)| msg).collect(),
            Page::Settings => {
                let forget = (stopped && self.snapshot.trust == "Paired").then_some(
                    if self.forget_confirm {
                        Msg::ForgetConfirm
                    } else {
                        Msg::Forget
                    },
                );
                std::iter::once(if stopped { Msg::Apply } else { Msg::Toggle })
                    .chain(forget)
                    .chain(self.blocked.iter().copied().map(Msg::Unban))
                    .chain([Msg::Cancel])
                    .collect()
            }
            Page::Information => (!stopped)
                .then_some(Msg::Copy)
                .into_iter()
                .chain([Msg::Fonts, Msg::Cancel])
                .collect(),
            Page::Fonts => vec![Msg::Information],
        }
    }

    fn focused(&self) -> Option<Msg> {
        self.actions().into_iter().nth(self.focus?)
    }

    fn small_button<'a>(&self, label: &'a str, msg: Msg) -> Element<'a, Msg> {
        let focus = self.focused().as_ref() == Some(&msg);
        button(text(label).size(18))
            .on_press(msg)
            .padding([10, 22])
            .style(move |_, state| button_style(state, focus, 0.66))
            .into()
    }

    fn controls(&self) -> Vec<(&'static str, Option<&'static [u8]>, Msg)> {
        if self.snapshot.pin.is_some() && self.actual.is_some() {
            return vec![("Ban sender", None, Msg::Ban), ("Trust", None, Msg::Trust)];
        }
        let mut actions: Vec<(&str, Option<&[u8]>, Msg)> = vec![
            (
                "Settings",
                Some(include_bytes!("../assets/settings.svg")),
                Msg::Settings,
            ),
            (
                "Information",
                Some(include_bytes!("../assets/info.svg")),
                Msg::Information,
            ),
            (
                "Quit",
                Some(include_bytes!("../assets/quit.svg")),
                Msg::Quit,
            ),
        ];
        if self.snapshot.active {
            actions[0] = ("Stop app", None, Msg::Stop);
        } else if self.actual.is_none() {
            actions[1] = ("Start receiver", None, Msg::Toggle);
        }
        actions
    }

    fn layout(&self, size: Size) -> Element<'_, Msg> {
        let scale = (size.width / 1280.).min(size.height / 720.);
        let pairing = self.snapshot.pin.is_some() && self.actual.is_some();
        let subtitle = match self.page {
            Page::Home if pairing => "Receiver Pairing",
            Page::Home => "Receiver",
            Page::Settings => "Receiver Settings",
            Page::Information => "Receiver Information",
            Page::Fonts => "Font licenses",
        };
        let header = row![
            text("AirLoad").size(40. * scale).font(BOLD),
            text(subtitle).size(40. * scale)
        ]
        .spacing(12. * scale)
        .align_y(Alignment::Center);
        if self.page != Page::Home {
            let content = if self.page == Page::Settings {
                self.preferences()
            } else if self.page == Page::Fonts {
                column![
                    text(include_str!("../assets/fonts/NunitoSans-OFL.txt")),
                    text(include_str!("../assets/fonts/IBMPlexMono-OFL.txt"))
                ]
                .spacing(22)
                .into()
            } else {
                self.information()
            };
            return column![
                header,
                scrollable(container(content).max_width(760).center_x(Fill)).height(Fill),
                container(self.small_button(
                    "Back",
                    if self.page == Page::Fonts {
                        Msg::Information
                    } else {
                        Msg::Cancel
                    }
                ))
                .center_x(Fill)
            ]
            .spacing(24. * scale)
            .padding(40. * scale)
            .into();
        }

        let s = &self.snapshot;
        let main: Element<'_, Msg> = if let Some(pin) = s.pin.as_deref().filter(|_| pairing) {
            let grouped = format!("{}-{}", &pin[..4], &pin[4..]);
            let sender = s
                .sender
                .map(|ip| format!("Sender IP: {ip}"))
                .unwrap_or_default();
            column![
                text(grouped).font(PIN).size(128. * scale),
                space().height(6. * scale),
                text("Enter this PIN on the sender, or choose Trust").size(40. * scale),
                space().height(10. * scale),
                text(sender).size(32. * scale)
            ]
            .align_x(Alignment::Center)
            .into()
        } else if s.active {
            let title = match s.phase.as_str() {
                "Receiving" => "Receiving",
                "Running" => "Running",
                "Stopping" => "Stopping",
                _ => "Connected",
            };
            let mut body = column![
                text(title).size(40. * scale),
                text(short(&s.entry, 36)).size(36. * scale).font(BOLD)
            ]
            .spacing(16. * scale)
            .align_x(Alignment::Center);
            if s.phase == "Receiving" {
                let fraction = s.received as f32 / s.total.max(1) as f32;
                body = body
                    .push(
                        progress_bar(0.0..=1.0, fraction)
                            .length(540. * scale)
                            .girth(9. * scale)
                            .style(|_| progress_bar::Style {
                                background: color!(0x393939).into(),
                                bar: INK.into(),
                                border: Border::default().rounded(5),
                            }),
                    )
                    .push(text(format!("{:.0}%", fraction * 100.)).size(26. * scale));
            }
            body.push(
                text(format!("Sender: {}", s.peer))
                    .color(MUTED)
                    .size(23. * scale),
            )
            .into()
        } else if self.actual.is_none() || self.stopping {
            let title = if self.stopping {
                "Stopping receiver"
            } else if self.error.is_empty() {
                "Receiver paused"
            } else {
                "Receiver offline"
            };
            column![
                text(title).size(44. * scale),
                text(&self.error)
                    .width(900. * scale)
                    .align_x(Alignment::Center)
                    .color(MUTED)
                    .size(24. * scale)
            ]
            .spacing(18. * scale)
            .align_x(Alignment::Center)
            .into()
        } else {
            static RECEIVE: std::sync::LazyLock<svg::Handle> = std::sync::LazyLock::new(|| {
                svg::Handle::from_memory(include_bytes!("../assets/receive.svg").as_slice())
            });
            column![
                svg(RECEIVE.clone())
                    .width(192. * scale)
                    .height(240. * scale),
                text("Ready to receive").size(40. * scale)
            ]
            .align_x(Alignment::Center)
            .spacing(28. * scale)
            .into()
        };

        let mut nav = row![].spacing(16. * scale);
        for (idx, (label, icon, msg)) in self.controls().into_iter().enumerate() {
            let mut content = row![].spacing(10. * scale).align_y(Alignment::Center);
            if let Some(bytes) = icon {
                content = content.push(
                    svg(svg::Handle::from_memory(bytes))
                        .width(32. * scale)
                        .height(32. * scale),
                );
            }
            content = content.push(text(label).size(32. * scale));
            let focus = self.focus == Some(idx);
            let enabled = !self.stopping;
            nav = nav.push(
                button(container(content).center_x(Fill).center_y(Fill))
                    .width(322. * scale)
                    .height(64. * scale)
                    .padding(0)
                    .on_press_maybe(enabled.then_some(msg))
                    .style(move |_, state| button_style(state, focus, scale)),
            );
        }
        let top = container(header).padding([29. * scale, 40. * scale]);
        let bottom = (size.height - 720. * scale) * 0.5 + 94. * scale;
        let center_offset = if pairing { 0. } else { 45. * scale };
        stack![
            container(main)
                .padding(iced::Padding::default().bottom(2. * center_offset))
                .center(Fill),
            top,
            container(nav)
                .padding(iced::Padding::default().bottom(bottom))
                .center_x(Fill)
                .align_bottom(Fill)
        ]
        .width(Fill)
        .height(Fill)
        .into()
    }

    fn preferences(&self) -> Element<'_, Msg> {
        let mut fields=column![
            text("Listen address").font(BOLD).size(22),
            text_input("127.0.0.1:4587",&self.draft_bind).on_input(Msg::Bind).padding(13).size(19),
            text("Use 127.0.0.1 for local testing or this device’s LAN address to receive builds from another computer.").color(MUTED)
        ].spacing(14);
        if self.actual.is_some() {
            fields = fields
                .push(self.small_button("Pause receiver", Msg::Toggle))
                .push(
                    text("Pause before applying changes. This ends the current session.")
                        .color(MUTED),
                );
        } else {
            fields = fields.push(self.small_button("Apply and start", Msg::Apply));
        }
        fields = fields
            .push(space().height(6))
            .push(text("Sender access").font(BOLD).size(22));
        if self.snapshot.trust == "Paired" {
            if self.actual.is_some() {
                fields = fields
                    .push(text("Pause the receiver to forget the paired sender.").color(MUTED));
            } else if self.forget_confirm {
                fields = fields
                    .push(text("The sender will need to pair again."))
                    .push(self.small_button("Confirm forget", Msg::ForgetConfirm));
            } else {
                fields = fields.push(self.small_button("Forget paired sender", Msg::Forget));
            }
        } else {
            fields = fields
                .push(text("Trust only a sender you allow to run apps as your user.").color(MUTED));
        }
        for &ip in &self.blocked {
            fields = fields.push(
                row![
                    text(format!("Banned IP: {ip}")).size(18),
                    space::horizontal(),
                    self.small_button("Unban", Msg::Unban(ip))
                ]
                .align_y(Alignment::Center),
            );
        }
        if !self.error.is_empty() {
            fields = fields.push(text(&self.error).color(RED));
        }
        fields.width(Fill).into()
    }

    fn information(&self) -> Element<'_, Msg> {
        let address = self
            .actual
            .map(|a| a.to_string())
            .unwrap_or_else(|| self.bind.clone());
        let mut line =
            row![text(address).size(24).font(BOLD), space::horizontal()].align_y(Alignment::Center);
        if self.actual.is_some() {
            line = line.push(self.small_button(
                if self.copied.is_some() {
                    "Copied"
                } else {
                    "Copy address"
                },
                Msg::Copy,
            ));
        }
        let mut content = column![
            text("Listen address").color(MUTED),
            line,
            text(format!(
                "{}  /  {}     •     AirLoad {}     •     {}",
                std::env::consts::OS,
                std::env::consts::ARCH,
                env!("CARGO_PKG_VERSION"),
                self.snapshot.trust
            ))
            .color(MUTED),
            space().height(12),
            text("Recent activity").size(22).font(BOLD)
        ]
        .spacing(14);
        if !self.error.is_empty() {
            content = content.push(text(&self.error).color(RED));
        }
        for item in &self.snapshot.history {
            content = content.push(text(item).size(17));
        }
        content
            .push(
                text(if self.actual.is_some() {
                    "Receiver started"
                } else {
                    "Receiver paused"
                })
                .color(MUTED),
            )
            .push(self.small_button("Font licenses", Msg::Fonts))
            .width(Fill)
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

fn button_style(state: button::Status, focus: bool, scale: f32) -> button::Style {
    let hover = state == button::Status::Hovered;
    let bg = match state {
        button::Status::Pressed => color!(0x292929),
        button::Status::Disabled => color!(0x242424),
        _ if hover || focus => color!(0x595959),
        _ => color!(0x414141),
    };
    button::Style {
        background: Some(bg.into()),
        text_color: if state == button::Status::Disabled {
            MUTED
        } else {
            INK
        },
        border: Border::default()
            .rounded(16. * scale)
            .width((2. * scale).max(1.))
            .color(if hover || focus {
                INK
            } else {
                color!(0x909090)
            }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_page_can_be_left_without_a_pointer() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let mut app = App {
            runtime: runtime.handle().clone(),
            worker: Shared::default(),
            dir: PathBuf::new(),
            bind: String::new(),
            draft_bind: String::new(),
            forget_confirm: false,
            page: Page::Home,
            blocked: vec!["127.0.0.1".parse().unwrap()],
            focus: None,
            quitting: false,
            error: String::new(),
            actual: Some("127.0.0.1:4587".parse().unwrap()),
            snapshot: Monitor::default().snapshot(),
            copied: None,
            stopping: false,
        };
        for (page, exit, destination) in [
            (Page::Settings, Msg::Cancel, Page::Home),
            (Page::Information, Msg::Cancel, Page::Home),
            (Page::Fonts, Msg::Information, Page::Information),
        ] {
            app.page = page;
            app.focus = None;
            let _ = app.update(Msg::Step(false));
            assert_eq!(app.focused(), Some(exit));
            let _ = app.update(Msg::Activate);
            assert!(app.page == destination);
            assert_eq!(app.focus, None);
        }
        // Stepping wraps through every action and never lands outside the page.
        app.page = Page::Settings;
        for expected in [
            Msg::Toggle,
            Msg::Unban("127.0.0.1".parse().unwrap()),
            Msg::Cancel,
            Msg::Toggle,
        ] {
            let _ = app.update(Msg::Step(true));
            assert_eq!(app.focused(), Some(expected));
        }
    }
}
