//! Shared Discord Gateway WebSocket transport primitives (TLS + bounded reads +
//! hello/frame decoding) used by `gateway::wire::discord`.
mod boundary;
pub mod discord;
use crate::turn_stream::decode_json;
use boundary::{Observed, Records};
use serde_json::Value;
use std::{
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    sync::mpsc,
    time::{Duration, Instant},
};
use tungstenite::{Message, WebSocket, protocol::WebSocketConfig};

const GATEWAY: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
const LIMIT: usize = 2 * 1024 * 1024;

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}

// Enforce an absolute budget even if TLS or the WebSocket decoder issues
// multiple partial reads in one call. Only an idle read is recoverable.
struct Bounded {
    tcp: TcpStream,
    records: Records,
    quiet: bool,
    until: Instant,
}

impl Read for Bounded {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // Losing the time slice before the syscall says nothing about
        // bytes waiting in the kernel. Only a socket read can attest idle.
        self.quiet = false;
        self.tcp.set_read_timeout(Some(remaining(self.until)?))?;
        let n = self.tcp.read(buf).inspect_err(|error| {
            self.quiet = matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            );
        })?;
        self.records.observe(&buf[..n]);
        Ok(n)
    }
}

impl Write for Bounded {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let wait = remaining(self.until).map_err(|_| io::ErrorKind::BrokenPipe)?;
        self.tcp.set_write_timeout(Some(wait))?;
        self.tcp
            .write(buf)
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.tcp.flush()
    }
}

enum Incoming {
    Timeout,
    Control,
    Payload(Value),
}

type Transport = Observed<rustls::StreamOwned<rustls::ClientConnection, Bounded>>;
type Socket = WebSocket<Transport>;

fn connect(deadline: Instant) -> io::Result<Socket> {
    remaining(deadline)?;
    let (tx, rx) = mpsc::sync_channel(1);
    // Platform DNS has no deadline. A late resolver owns no credentials or
    // socket and can never initiate a connection.
    std::thread::Builder::new().spawn(move || {
        let _ = tx.send(("gateway.discord.gg", 443).to_socket_addrs());
    })?;
    let addresses = rx
        .recv_timeout(remaining(deadline)?)
        .map_err(|_| io::ErrorKind::TimedOut)??;
    let mut connected = None;
    for addr in addresses.take(4) {
        let wait = remaining(deadline)?.min(Duration::from_secs(2));
        if let Ok(tcp) = TcpStream::connect_timeout(&addr, wait) {
            connected = Some(tcp);
            break;
        }
    }
    let tcp = connected.ok_or(io::ErrorKind::NotConnected)?;
    tcp.set_nodelay(true)?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(LIMIT))
        .max_frame_size(Some(LIMIT));
    // Direct TLS handshake using compiled WebPKI roots. No HTTP redirect,
    // proxy, or session-supplied URL can select a different destination.
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls = rustls::ClientConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .map_err(|_| invalid())?
    .with_root_certificates(roots)
    .with_no_client_auth();
    let name = "gateway.discord.gg".try_into().map_err(|_| invalid())?;
    let conn = rustls::ClientConnection::new(tls.into(), name).map_err(|_| invalid())?;
    let raw = Bounded {
        tcp,
        until: deadline,
        records: Records::default(),
        quiet: false,
    };
    let stream = Observed::new(rustls::StreamOwned::new(conn, raw));
    let (socket, _) = tungstenite::client::client_with_config(GATEWAY, stream, Some(config))
        .map_err(|_| invalid())?;
    if !socket.get_ref().upgraded() {
        return Err(invalid());
    }
    Ok(socket)
}

fn set_deadline(ws: &mut Socket, deadline: Instant) -> io::Result<()> {
    ws.get_mut().inner.sock.until = deadline;
    Ok(())
}

fn receive<S: Read + Write>(ws: &mut WebSocket<S>) -> io::Result<Incoming> {
    match ws.read() {
        Ok(Message::Text(data)) => decode_json(data.as_bytes())
            .map(Incoming::Payload)
            .map_err(|_| invalid()),
        Ok(Message::Ping(_)) => {
            ws.flush().map_err(|_| invalid())?;
            Ok(Incoming::Control)
        }
        Ok(Message::Pong(_)) => Ok(Incoming::Control),
        Err(tungstenite::Error::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) =>
        {
            Ok(Incoming::Timeout)
        }
        Err(tungstenite::Error::Protocol(
            tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
        )) => Err(io::ErrorKind::ConnectionReset.into()),
        Err(tungstenite::Error::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof
            ) =>
        {
            Err(io::ErrorKind::ConnectionReset.into())
        }
        _ => Err(invalid()),
    }
}

fn control(frame: &Value) -> bool {
    frame.get("d").is_some()
        && frame["s"].is_null()
        && frame["t"].is_null()
        && frame.as_object().is_some_and(|fields| {
            fields
                .keys()
                .all(|k| matches!(k.as_str(), "op" | "s" | "t" | "d"))
        })
}

fn hello(frame: &Value) -> io::Result<u64> {
    if frame["op"] != 10 || !control(frame) {
        return Err(invalid());
    }
    frame["d"]["heartbeat_interval"]
        .as_u64()
        .filter(|ms| (1_000..=300_000).contains(ms))
        .ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Cursor;
    use tungstenite::protocol::Role;

    #[test]
    fn valid_hello_only() {
        assert_eq!(
            hello(&json!({"op":10,"d":{"heartbeat_interval":41250,"_trace":[]}})).unwrap(),
            41250
        );
        for bad in [
            json!({"op":10,"d":{"heartbeat_interval":0}}),
            json!({"op":10,"s":3,"d":{"heartbeat_interval":41250}}),
            json!({"op":0,"s":7,"t":"READY","d":{}}),
        ] {
            assert!(hello(&bad).is_err());
        }
    }

    #[test]
    fn reject_duplicate_json_keys_and_non_text_payloads_on_the_wire() {
        for bytes in [
            br#"{"op":11,"d":null,"op":1}"#.as_slice(),
            br#"{"op":0,"d":{"id":"5","id":"6"}}"#,
        ] {
            let mut frame = vec![0x81, bytes.len() as u8];
            frame.extend_from_slice(bytes);
            let mut socket = WebSocket::from_raw_socket(Cursor::new(frame), Role::Client, None);
            assert!(receive(&mut socket).is_err());
        }
        let mut socket =
            WebSocket::from_raw_socket(Cursor::new(vec![0x82, 2, 123, 125]), Role::Client, None);
        assert!(receive(&mut socket).is_err());
    }

    #[test]
    fn bounded_distinguishes_expired_local_deadline_from_quiet_socket() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        client.set_nodelay(true).unwrap();
        server.set_nodelay(true).unwrap();

        // Case 1: bytes are already waiting in the kernel, but the local budget
        // expired before the syscall started -> TimedOut MUST clear prior quiet=true.
        server.write_all(b"frame").unwrap();
        let mut bounded = Bounded {
            tcp: client,
            records: Records::default(),
            quiet: true,
            until: Instant::now() - Duration::from_millis(1),
        };
        let mut buf = [0u8; 16];
        let err = bounded.read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert!(!bounded.quiet);

        // Extending the budget consumes the queued bytes cleanly with quiet=false.
        bounded.until = Instant::now() + Duration::from_secs(1);
        let n = bounded.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"frame");
        assert!(!bounded.quiet);

        // Case 2: socket genuinely has no bytes waiting -> read timeout sets quiet=true.
        bounded.until = Instant::now() + Duration::from_millis(30);
        let err = bounded.read(&mut buf).unwrap_err();
        assert!(matches!(
            err.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ));
        assert!(bounded.quiet);

        // Case 3: subsequent pre-syscall deadline expiry clears prior quiet=true.
        bounded.until = Instant::now() - Duration::from_millis(1);
        let err = bounded.read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert!(!bounded.quiet);
    }
}
