use tokio::sync::mpsc;

use crate::event::Event;

pub fn bounded_channel(capacity: usize) -> (mpsc::Sender<Event>, mpsc::Receiver<Event>) {
    mpsc::channel(capacity.max(1))
}
