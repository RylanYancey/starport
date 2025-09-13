use std::{io::{self, Write}, net::{SocketAddr, ToSocketAddrs}, sync::{Arc, Weak}, thread::JoinHandle, time::Duration};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use mio::net::TcpStream;
use parking_lot::{Mutex};
use web_time::Instant;

use crate::{channels::ChannelOptions, codec::TcpDecoder, exit::{ExitCode, ExitStatus}, session::Session};

pub struct Connector {
    events: Arc<Mutex<Vec<ConnectEvent>>>,
    handle: Option<JoinHandle<()>>,
    auth_msg: Bytes,
}

impl Connector {
    pub fn new() -> Self {
        Self {
            events: Arc::new(Mutex::new(Vec::new())),
            handle: None,
            auth_msg: Bytes::from([0u8; 6].as_slice())
        }
    }

    pub fn connect<A>(&mut self, addrs: A, timeout: Duration)
    where
        A: ToSocketAddrs + Send + 'static
    {
        self.cancel();
        let auth_msg = self.auth_msg.clone();
        let event_tx = EventTx { 
            events: Arc::downgrade(&self.events.clone()),
            deadline: Instant::now() + timeout,
        };
        self.handle = Some(std::thread::spawn(move || {
            connect(event_tx, auth_msg, addrs)
        }));
    }

    pub fn is_connecting(&self) -> bool {
        self.handle.is_some()
    }

    pub fn poll(&mut self) -> Option<ConnectEvent> {
        let mut lock = self.events.lock();
        if lock.is_empty() { None } else {
            let ev = lock.remove(0);
            if let ConnectEvent::Success { .. } = &ev {
                self.handle = None;
            }
            Some(ev)
        }
    }

    pub fn cancel(&mut self) {
        if self.handle.take().is_some() {
            self.events = Arc::new(Mutex::new(Vec::new()));
        }
    }

    pub fn set_auth_payload(&mut self, data: &[u8]) {
        let mut buf = BytesMut::with_capacity(data.len() + 6);
        buf.put_u32_le(data.len() as u32);
        buf.put_u16_le(u16::MAX - 1);
        buf.put_slice(data);
        self.auth_msg = buf.freeze();
    }
}

pub enum ConnectEvent {
    /// Either the initial connection or authentication failed.
    Failed(ExitCode),

    /// Initial connection established, awaiting auth.
    Authenticating,

    /// Authentication successful, ready to begin operations.
    Success {
        stream: TcpStream,
        decoder: TcpDecoder,
        channels: Vec<ChannelOptions>,
        session: Session,
        remote: SocketAddr,
    }
}

fn connect<A>(
    events: EventTx,
    payload: Bytes,
    addrs: A, 
) 
where
    A: ToSocketAddrs + Send + 'static
{
    // Resolve the given address to a socket
    let addr = match addrs.to_socket_addrs() {
        Ok(mut iter) => match iter.next() {
            Some(addr) => addr,
            None => {
                events.exit(ExitCode::new(ExitStatus::AddressUnresolvable));
                return;
            },
        },
        Err(e) => {
            events.exit(
                ExitCode::new(ExitStatus::AddressUnresolvable)
                    .with_short("[Network Error 070] (IO Error while resolving IP Address)")
                    .with_long(e.to_string())
            );
            return;
        }
    };

    // check for time outs and cancellation
    if !events.check() { return }

    // establish initial connection
    let mut stream = match std::net::TcpStream::connect_timeout(&addr, events.time_until_deadline()) {
        Ok(stream) => stream,
        Err(e) => {
            if e.kind() == io::ErrorKind::TimedOut {
                events.exit(ExitCode::new(ExitStatus::TimedOut));
            } else {
                events.exit(
                    ExitCode::new(ExitStatus::NetworkError)
                        .with_short("[Network Error 071] (Unhandled IO Error During Connection)")
                        .with_long(e.to_string())
                );
            }
            return
        }
    };

    // check for timeout and cancellation
    if !events.check() { return }

    // inform client of successful connection and auth start
    events.send(ConnectEvent::Authenticating);

    // send auth payload
    if let Err(e) = stream.write_all(&payload) {
        events.exit(
            ExitCode::new(ExitStatus::NetworkError)
                .with_short("[Network Error 072] (Unhandled IO Error while writing Client Auth Payload)")
                .with_long(e.to_string())
        );
        return;
    }

    // initialize decoder and wait for a response. 
    let mut decoder = TcpDecoder::new(4096);
    loop {
        if !events.check() { return }

        // attempt to read 
        if let Err(exit) = decoder.read_blocking(&mut stream) {
            events.exit(exit);
            return;
        }

        // attempt to decode 
        match decoder.decode() {
            Ok(None) => {},
            Ok(Some((_, mut data))) => {
                if data.len() < 8 {
                    events.exit(ExitCode::new(ExitStatus::ProtocolViolation)
                        .with_short("[Network Error 081] (Incomplete Auth Success Message)"));
                    return;
                }
                let session = Session {
                    idx: data.get_u32_le(),
                    tag: data.get_u32_le(),
                };

                let channels = match crate::channels::decode(data) {
                    Ok(data) => data,
                    Err(exit) => {
                        events.exit(exit);
                        return;
                    }
                };

                if let Err(e) = stream.set_nonblocking(true) {
                    events.exit(ExitCode::new(ExitStatus::NetworkError)
                        .with_short("[Network Error 086] (Failed to set TcpStream to nonblocking)")
                        .with_long(e.to_string()));
                    return;
                }

                if let Err(e) = stream.set_nodelay(true) {
                    events.exit(ExitCode::new(ExitStatus::NetworkError)
                        .with_short("[Network Error 087] (Failed to set TcpStream to nodelay)")
                        .with_long(e.to_string()));
                    return;
                }

                events.send(ConnectEvent::Success {
                    stream: TcpStream::from_std(stream),
                    decoder,
                    channels,
                    session,
                    remote: addr,
                });
                return;
            },
            Err(exit) => {
                events.exit(exit);
                return;
            }
        }
    }
}

struct EventTx {
    events: Weak<Mutex<Vec<ConnectEvent>>>,
    deadline: Instant,
}

impl EventTx {
    fn send(&self, event: ConnectEvent) {
        if let Some(arc) = self.events.upgrade() {
            arc.lock().push(event)
        }
    }

    fn exit(&self, code: ExitCode) {
        if let Some(arc) = self.events.upgrade() {
            arc.lock().push(ConnectEvent::Failed(code));
        }
    }

    fn check(&self) -> bool {
        if let Some(arc) = self.events.upgrade() {
            if Instant::now() < self.deadline {
                return true
            } else {
                arc.lock().push(ConnectEvent::Failed(ExitCode::new(ExitStatus::TimedOut)));
            }
        }
        false
    }

    fn time_until_deadline(&self) -> Duration {
        self.deadline.checked_duration_since(Instant::now()).unwrap_or_else(|| Duration::from_secs(0))
    }
}
