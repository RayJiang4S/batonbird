//! A read timeout can occur inside either decoder. Count bytes on both
//! sides of rustls from the first read, including any Upgrade read-ahead.
//! Only the protocol libraries decode or deliver messages.
use super::{LIMIT, invalid};
use std::io::{self, Read, Write};
use tungstenite::protocol::frame::{FrameHeader, coding::OpCode};

#[derive(Default)]
pub(super) struct Records {
    header: [u8; 5],
    used: usize,
    left: usize,
}

impl Records {
    #[cfg(test)]
    pub(super) fn pending(&self) -> bool {
        self.used != 0 || self.left != 0
    }

    pub(super) fn observe(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            if self.left == 0 {
                let n = bytes.len().min(self.header.len() - self.used);
                self.header[self.used..self.used + n].copy_from_slice(&bytes[..n]);
                self.used += n;
                bytes = &bytes[n..];
                if self.used != self.header.len() {
                    return;
                }
                self.left = u16::from_be_bytes([self.header[3], self.header[4]]) as usize;
                self.used = 0;
            }
            skip_payload(&mut bytes, &mut self.left);
        }
    }
}

fn skip_payload(bytes: &mut &[u8], left: &mut usize) {
    let n = (*left).min(bytes.len());
    *left -= n;
    *bytes = &bytes[n..];
}

#[derive(Default)]
struct Frames {
    header: [u8; 14],
    used: usize,
    left: usize,
    fragmented: bool,
}

impl Frames {
    #[cfg(test)]
    fn pending(&self) -> bool {
        self.used != 0 || self.left != 0 || self.fragmented
    }

    fn observe(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            if self.left != 0 {
                skip_payload(&mut bytes, &mut self.left);
                continue;
            }
            *self.header.get_mut(self.used).ok_or_else(invalid)? = bytes[0];
            self.used += 1;
            bytes = &bytes[1..];
            let mut cursor = io::Cursor::new(&self.header[..self.used]);
            if let Some((header, length)) =
                FrameHeader::parse(&mut cursor).map_err(|_| invalid())?
            {
                if header.mask.is_some() || length > LIMIT as u64 {
                    return Err(invalid());
                }
                // Interleaved control frames cannot complete a data message.
                if let OpCode::Data(_) = header.opcode {
                    self.fragmented = !header.is_final;
                }
                self.left = length as usize;
                self.used = 0;
            }
        }
        Ok(())
    }
}

// Match the HTTP decoder's leading empty lines and LF or CRLF endings.
// The first blank line *after* the status line ends the Upgrade response.
enum Upgrade {
    Leading,
    InLine,
    AfterLine,
    Done,
}

pub(super) struct Observed<S> {
    pub(super) inner: S,
    upgrade: Upgrade,
    frames: Frames,
    failed: bool,
}

impl<S> Observed<S> {
    pub(super) fn new(inner: S) -> Self {
        Self {
            inner,
            upgrade: Upgrade::Leading,
            frames: Frames::default(),
            failed: false,
        }
    }

    pub(super) fn upgraded(&self) -> bool {
        matches!(self.upgrade, Upgrade::Done)
    }

    #[cfg(test)]
    pub(super) fn pending(&self) -> bool {
        self.failed || !self.upgraded() || self.frames.pending()
    }
}

impl<S: Read> Read for Observed<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        let mut data = &buf[..n];
        while !self.upgraded() {
            let Some((&byte, tail)) = data.split_first() else {
                return Ok(n);
            };
            data = tail;
            match byte {
                b'\r' => {}
                b'\n' => {
                    self.upgrade = match self.upgrade {
                        Upgrade::Leading => Upgrade::Leading,
                        Upgrade::InLine => Upgrade::AfterLine,
                        Upgrade::AfterLine | Upgrade::Done => Upgrade::Done,
                    }
                }
                _ => self.upgrade = Upgrade::InLine,
            }
        }
        // Pass even malformed read-ahead through. A later bad header must
        // not suppress a valid dispatch earlier in the same read.
        if !self.failed && self.frames.observe(data).is_err() {
            self.failed = true;
        }
        Ok(n)
    }
}

impl<S: Write> Write for Observed<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_count_only_the_declared_ciphertext_across_reads() {
        let first = [23, 3, 3, 0, 3, 23, 3, 3];
        let next = [23, 3, 3, 0, 1, 0];
        for cut in 0..=next.len() {
            let mut records = Records::default();
            records.observe(&[first.as_slice(), &next[..cut]].concat());
            assert_eq!(records.pending(), cut != 0 && cut < next.len());
            records.observe(&next[cut..]);
            assert!(!records.pending());
        }
        let mut records = Records::default();
        for byte in [23, 3, 3, 1, 0] {
            records.observe(&[byte]);
            assert!(records.pending());
        }
        records.observe(&[0; 255]);
        assert!(records.pending());
        records.observe(&[0]);
        assert!(!records.pending());
    }

    #[test]
    fn split_headers_payloads_and_interleaved_control_frames() {
        for len in [0usize, 1, 125, 126, 65535, 65536, LIMIT] {
            let mut frame = vec![0x81];
            match len {
                0..=125 => frame.push(len as u8),
                126..=65535 => {
                    frame.push(126);
                    frame.extend((len as u16).to_be_bytes());
                }
                _ => {
                    frame.push(127);
                    frame.extend((len as u64).to_be_bytes());
                }
            }
            let header = frame.len();
            frame.resize(header + len, 65);
            for cut in (1..=header).chain([frame.len() - 1, frame.len()]) {
                let mut frames = Frames::default();
                frames.observe(&frame[..cut]).unwrap();
                assert_eq!(frames.pending(), cut < frame.len());
                frames.observe(&frame[cut..]).unwrap();
                assert!(!frames.pending());
            }
        }
        let bytes = [
            1, 2, 65, 65, 0x89, 1, 85, 0x8a, 1, 85, 0, 0, 0x80, 2, 66, 66,
        ];
        let mut frames = Frames::default();
        for (i, byte) in bytes.iter().enumerate() {
            frames.observe(&[*byte]).unwrap();
            assert_eq!(frames.pending(), i + 1 < bytes.len());
        }
    }

    #[test]
    fn malformed_read_ahead_does_not_swallow_a_preceding_frame() {
        for bad in [
            &[0x81, 0x80, 0, 0, 0, 0][..],
            &[0x81, 127, 0, 0, 0, 0, 0, 32, 0, 1],
            &[0x83, 0],
        ] {
            let bytes = [b"\r\n\r\nHTTP/1.1 101 OK\n\n\x81\x01A".as_slice(), bad].concat();
            let mut stream = Observed::new(io::Cursor::new(&bytes));
            let mut read = Vec::new();
            stream.read_to_end(&mut read).unwrap();
            assert_eq!(read, bytes);
            assert!(stream.upgraded() && stream.failed && stream.pending());
        }
    }
    #[derive(Default)]
    struct Peer {
        request: Vec<u8>,
        reply: Option<io::Cursor<Vec<u8>>>,
        chunk: usize,
    }
    impl Write for Peer {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.request.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl Read for Peer {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.reply.is_none() {
                let request = std::str::from_utf8(&self.request).unwrap();
                let key = request
                    .lines()
                    .find_map(|line| line.strip_prefix("Sec-WebSocket-Key: "))
                    .unwrap();
                let accept = tungstenite::handshake::derive_accept_key(key.as_bytes());
                let mut reply=format!("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n").into_bytes();
                reply.extend_from_slice(&[0x81, 2, 65, 65, 0x81, 2, 66]);
                self.reply = Some(io::Cursor::new(reply));
            }
            let limit = buf.len().min(self.chunk);
            let n = self.reply.as_mut().unwrap().read(&mut buf[..limit])?;
            if n == 0 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            Ok(n)
        }
    }
    #[test]
    fn upgrade_read_ahead_preserves_complete_and_partial_messages() {
        for chunk in 8..=167 {
            let peer = Observed::new(Peer {
                chunk,
                ..Peer::default()
            });
            let (mut ws, _) = tungstenite::client("wss://fixture.invalid/", peer)
                .unwrap_or_else(|e| panic!("chunk {chunk} {e}"));
            assert_eq!(ws.read().unwrap().to_text().unwrap(), "AA");
            assert!(
                matches!(ws.read(),Err(tungstenite::Error::Io(e)) if e.kind()==io::ErrorKind::WouldBlock)
            );
            assert!(ws.get_ref().pending());
            ws.get_mut()
                .inner
                .reply
                .as_mut()
                .unwrap()
                .get_mut()
                .push(66);
            assert_eq!(ws.read().unwrap().to_text().unwrap(), "BB");
            assert!(!ws.get_ref().pending());
        }
    }
}
