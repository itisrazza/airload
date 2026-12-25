//! Steam Input presents the Steam Deck's controls to Airload as a gamepad.
use gilrs::{Button, EventType, Gilrs};
use iced::futures::{Stream, channel::mpsc};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Press {
    Previous,
    Next,
    Select,
    Back,
}

fn press(button: Button) -> Option<Press> {
    match button {
        Button::DPadLeft | Button::DPadUp => Some(Press::Previous),
        Button::DPadRight | Button::DPadDown => Some(Press::Next),
        Button::South => Some(Press::Select),
        Button::East => Some(Press::Back),
        _ => None,
    }
}

pub fn presses() -> impl Stream<Item = Press> {
    let (tx, rx) = mpsc::unbounded();
    std::thread::spawn(move || {
        let mut gilrs = match Gilrs::new() {
            Ok(gilrs) => gilrs,
            Err(e) => return eprintln!("Controller unavailable: {e}"),
        };
        while !tx.is_closed() {
            let Some(event) = gilrs.next_event_blocking(None) else {
                continue;
            };
            if let EventType::ButtonPressed(button, _) = event.event
                && let Some(press) = press(button)
            {
                let _ = tx.unbounded_send(press);
            }
        }
    });
    rx
}
