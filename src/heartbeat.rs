//! Gateway heartbeat lifecycle for one connection. The adapter supplies
//! monotonic milliseconds and drops this instance (and its ACK stream) on
//! disconnect. A heartbeat sequence is never a durable resume checkpoint.

use std::{
    collections::VecDeque,
    io::{self, Read, Write},
};
use tungstenite::{
    Message, WebSocket,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

#[derive(Debug, Clone, Copy)]
pub enum Signal {
    Timer,
    Request,
    Ack,
    /// Only after the adapter validates the dispatch sequence.
    Dispatch(u64),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    Wait,
    Send(Option<u64>),
    Disconnect,
}

pub struct Heartbeat {
    interval: u64,
    last: u64,
    periodic: u64,
    sequence: Option<u64>,
    deadlines: VecDeque<u64>,
    closed: bool,
}

impl Heartbeat {
    /// Start on HELLO. Choose the initial delay in the host, independently
    /// from the payload. Seed a resume only from a committed checkpoint.
    pub fn new(now: u64, interval: u64, delay: u64, saved: Option<u64>) -> Option<Self> {
        if interval == 0 || delay > interval || saved == Some(0) {
            return None;
        }
        Some(Self {
            interval,
            last: now,
            periodic: now.checked_add(delay)?,
            sequence: saved,
            deadlines: VecDeque::new(),
            closed: false,
        })
    }

    /// Arm the adapter's next timer even when the socket is silent.
    pub fn wake_at(&self) -> Option<u64> {
        (!self.closed).then(|| {
            self.deadlines
                .front()
                .copied()
                .unwrap_or(u64::MAX)
                .min(self.periodic)
        })
    }

    /// Write on this connection's client socket, including the close on
    /// expiry. The returned action is a receipt for tracing only. After a
    /// failed write, discard the socket without flushing or resending.
    pub fn drive<S: Read + Write>(
        &mut self,
        socket: &mut WebSocket<S>,
        now: u64,
        signal: Signal,
    ) -> io::Result<Action> {
        if self.closed {
            return Err(io::ErrorKind::NotConnected.into());
        }
        let action = self.receive(now, signal);
        let result = match action {
            Action::Wait => Ok(()),
            Action::Send(seq) => socket.send(Message::text(
                serde_json::json!({"op":1,"d":seq}).to_string(),
            )),
            Action::Disconnect => socket.close(Some(CloseFrame {
                code: CloseCode::Library(4000),
                reason: "heartbeat".into(),
            })),
        };
        if let Err(error) = result {
            self.closed = true;
            return Err(io::Error::other(error));
        }
        Ok(action)
    }

    /// A deadline wins a tie with a late ACK. An unsolicited ACK never
    /// covers a future send. Failed writes require dropping the connection.
    fn receive(&mut self, now: u64, signal: Signal) -> Action {
        if self.closed || now < self.last || self.deadlines.front().is_some_and(|&d| d <= now) {
            self.closed = true;
            return Action::Disconnect;
        }
        self.last = now;
        match signal {
            Signal::Ack => {
                self.deadlines.pop_front();
            }
            Signal::Dispatch(seq) => self.sequence = self.sequence.max(Some(seq)),
            _ => {}
        }
        let due = now >= self.periodic;
        if !due && !matches!(signal, Signal::Request) {
            return Action::Wait;
        }
        // Do not let repeated requests extend an outstanding deadline,
        // accumulate unlimited state or induce a catch-up burst.
        let Some(deadline) = now
            .checked_add(self.interval)
            .filter(|_| self.deadlines.len() < 64)
        else {
            self.closed = true;
            return Action::Disconnect;
        };
        if due {
            self.periodic = deadline;
        }
        self.deadlines.push_back(deadline);
        Action::Send(self.sequence)
    }
}

#[cfg(test)]
mod tests {
    use super::{Action::*, Heartbeat, Signal::*};

    use std::io::Cursor;
    use tungstenite::{Message, WebSocket, protocol::Role};

    #[test]
    fn heartbeat_server_reads_masked_requests_and_one_close() {
        let mut client = WebSocket::from_raw_socket(Cursor::new(Vec::new()), Role::Client, None);
        let mut h = Heartbeat::new(0, 40, 20, None).unwrap();
        assert_eq!(h.drive(&mut client, 1, Request).unwrap(), Send(None));
        h.drive(&mut client, 2, Ack).unwrap();
        h.drive(&mut client, 3, Dispatch(42)).unwrap();
        assert_eq!(h.drive(&mut client, 20, Timer).unwrap(), Send(Some(42)));
        assert_eq!(h.drive(&mut client, 60, Timer).unwrap(), Disconnect);
        assert!(h.drive(&mut client, 61, Request).is_err());
        let mut data = client.into_inner();
        data.set_position(0);
        let mut server = WebSocket::from_raw_socket(data, Role::Server, None);
        for expected in [None, Some(42)] {
            let text = server.read().unwrap().into_text().unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&text).unwrap(),
                serde_json::json!({"op":1,"d":expected})
            );
        }
        let Message::Close(Some(frame)) = server.read().unwrap() else {
            panic!("missing close")
        };
        assert_eq!(u16::from(frame.code), 4000);
    }

    #[test]
    fn heartbeat_partial_write_permanently_retires_the_connection() {
        let mut client = WebSocket::from_raw_socket(Cursor::new([0u8; 4]), Role::Client, None);
        let mut h = Heartbeat::new(0, 40, 20, None).unwrap();
        assert!(h.drive(&mut client, 1, Request).is_err());
        assert_eq!(client.get_ref().position(), 4);
        assert_eq!(h.wake_at(), None);
        assert_eq!(
            h.drive(&mut client, 2, Ack).unwrap_err().kind(),
            std::io::ErrorKind::NotConnected
        );
    }

    #[test]
    fn heartbeat_request_preserves_cadence_and_each_send_needs_an_ack() {
        let mut h = Heartbeat::new(100, 40, 20, None).unwrap();
        assert_eq!(h.receive(101, Ack), Wait);
        assert_eq!(h.receive(115, Request), Send(None));
        assert_eq!(h.wake_at(), Some(120));
        assert_eq!(h.receive(119, Dispatch(1)), Wait);
        assert_eq!(h.receive(120, Timer), Send(Some(1)));
        assert_eq!(h.wake_at(), Some(155));
        assert_eq!(h.receive(121, Ack), Wait);
        assert_eq!(h.wake_at(), Some(160));
        assert_eq!(h.receive(160, Ack), Disconnect);
        assert_eq!(h.receive(161, Request), Disconnect);
        assert_eq!(h.wake_at(), None);
    }

    #[test]
    fn heartbeat_late_wake_and_resume_overlap_never_burst_or_regress() {
        let mut h = Heartbeat::new(0, 10, 5, Some(7)).unwrap();
        assert_eq!(h.receive(1, Dispatch(6)), Wait);
        assert_eq!(h.receive(99, Request), Send(Some(7)));
        assert_eq!(h.wake_at(), Some(109));
        assert_eq!(h.receive(100, Ack), Wait);
        assert_eq!(h.receive(101, Dispatch(8)), Wait);
        assert_eq!(h.receive(109, Timer), Send(Some(8)));
        assert_eq!(h.receive(108, Ack), Disconnect);
    }

    #[test]
    fn heartbeat_limits_are_terminal() {
        assert!(Heartbeat::new(0, 0, 0, None).is_none());
        assert!(Heartbeat::new(0, 1, 2, None).is_none());
        assert!(Heartbeat::new(u64::MAX, 1, 1, None).is_none());
        let mut h = Heartbeat::new(0, u64::MAX, 1, None).unwrap();
        assert_eq!(h.receive(1, Timer), Disconnect);
        let mut h = Heartbeat::new(0, 5, 3, None).unwrap();
        for _ in 0..64 {
            assert_eq!(h.receive(1, Request), Send(None));
        }
        assert_eq!(h.receive(1, Request), Disconnect);
    }
}
