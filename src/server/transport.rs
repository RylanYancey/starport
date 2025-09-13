use std::{sync::{atomic::{AtomicU8, Ordering}, Arc}, time::Duration};

use bytes::{Bytes, BytesMut};
use mio::net::TcpStream;
use parking_lot::{RwLock, RwLockReadGuard};
use web_time::Instant;

use crate::{channels::{ChannelKey, Channels, Protocol}, codec::{TcpDecoder, TcpEncoder, UdpEncoder}, exit::{ExitCode, ExitStatus}, session::Session, sync::{channel, Rx, Tx}};
use super::{ServerConfig, socket::Pending};

/// The IO Status of a Transport
#[derive(Copy, Clone, Eq, PartialEq, Debug, Hash)]
pub enum Status {
    /// The transport has connected and is awaiting authentication.
    /// Transports in this state cannot send or receive packets.
    Pending = 0,

    /// The transport is authenticated and can send/receive packets.
    /// Transports in this state can send or receive packets freely.
    Authenticated = 1,

    /// The transport has disconnected and can no longer send/receive packets.
    /// Transports in this state cannot send or receive packets, but the Server
    /// will keep them alive until their ExitCode is written. 
    Exited = 2,
}

#[derive(Clone)]
pub struct Transport(Arc<Inner>);

struct Inner {
    session: Session,
    tcp_send: Tx<(u16, Bytes)>,
    udp_send: Tx<(u16, Bytes)>,
    channels: Channels,
    joined_at: Instant,
    auth_msg: Bytes,
    status: AtomicU8,
    exit: RwLock<ExitCode>,
}

impl Transport {
    /// The Session token automatically assigned by the 
    /// Server to uniquely identify a connection. 
    /// 
    /// Feel free to use this Session, but keep in mind that
    /// it is not cryptographically secure. 
    pub fn session(&self) -> Session {
        self.0.session
    }

    /// Get the Transport's connection status. 
    pub fn status(&self) -> Status {
        match self.0.status.load(Ordering::Relaxed) {
            0 => Status::Pending,
            1 => Status::Authenticated,
            _ => Status::Exited,
        }
    }

    /// Whether the Transport is awaiting authentication via `.accept()`.
    pub fn is_pending(&self) -> bool {
        self.0.status.load(Ordering::Relaxed) == 0
    }

    /// Whether the Transport has been authenticated by calling `.accept()`.
    pub fn is_authenticated(&self) -> bool {
        self.0.status.load(Ordering::Relaxed) == 1
    }

    /// Whether the Transport has disconnected, either by 
    /// the client closing their TcpStream, an internal error
    /// or protocol violation, or an explicit call to `.disconnect()`.
    pub fn is_exited(&self) -> bool {
        self.0.status.load(Ordering::Relaxed) >= 2
    }

    /// If the Transport is exited, read its exit status.
    pub fn exit_status<'a>(&'a self) -> Option<RwLockReadGuard<'a, ExitCode>> {
        if self.is_exited() {
            Some(self.0.exit.read())
        } else {
            None
        }
    }

    /// Disconnect the Transport with the given status code. 
    /// 
    /// If the Transport is already disconnected, the given status 
    /// will be returned immediately.
    /// 
    /// The Transport will no longer be able to send or receive packets, 
    /// but the Server runtime will keep the transport alive until all 
    /// packets currently in its TCP Encoder are written, including the
    /// ExitCode itself. (which will be sent automatically)
    pub fn disconnect(&self, status: ExitCode) -> Option<ExitCode> {
        if self.0.status.swap(2, Ordering::Relaxed) < 2 {
            *self.0.exit.write() = status;
            None
        } else {
            Some(status)
        }
    } 

    /// The time the client joined at.
    pub fn join_time(&self) -> Instant {
        self.0.joined_at
    }

    /// Read the initial message sent by the Client on this Transport.
    /// This is intended to contain useful information for confirming
    /// identity, such as a UserId or a session token from an 
    /// external auth server.
    pub fn auth_payload(&self) -> Bytes {
        self.0.auth_msg.clone()
    }

    /// Authenticate the Transport.
    /// Returns "false" if the Transport has disconnected, or already been accepted.
    pub fn accept(&self) -> bool {
        self.0.status.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire).is_ok()
    }

    /// Send a message on a specific channel.
    /// 
    /// Does nothing if: 
    ///  - data is empty
    ///  - the channel label or index does not exist
    ///  - the channel is not sendable
    pub fn send<K: ChannelKey>(&self, channel: K, data: Bytes) {
        if data.len() == 0 { return }
        if let Some(i) = K::resolve(channel, &self.0.channels) {
            if let Some(protocol) = self.0.channels.get_unchecked(i).send {
                if protocol == Protocol::Tcp || data.len() > 255 {
                    let _ = self.0.udp_send.try_send((i as u16, data));
                } else {
                    let _ = self.0.tcp_send.try_send((i as u16, data));
                }
            }
        }
    }

    /// Receive a message on a specific channel.
    /// 
    /// Returns an empty iterator if: 
    ///  - the channel label or index does not exist
    ///  - the channel is not receivable
    pub fn recv<K: ChannelKey>(&self, channel: K) -> impl Iterator<Item=Bytes> {
        self.0.channels.get(channel)
            .and_then(|ch| ch.recv.as_ref())
            .map(|q| q.iter())
            .into_iter()
            .flatten()
    }
}

/// The server side of a transport, with the actual writers and such.
pub struct Internal {
    pub transport: Transport,
    pub tcp_rx: Rx<(u16, Bytes)>,
    pub udp_rx: Rx<(u16, Bytes)>,
    pub udp_encoder: UdpEncoder,
    pub stream: TcpStream,
    pub tcp_encoder: TcpEncoder,
    pub tcp_decoder: TcpDecoder,
    pub status: Status,
}

impl Internal {
    pub fn new(
        config: &ServerConfig, 
        session: Session, 
        pending: Pending,
        channels: &Channels,
        auth_msg: Bytes,
    ) -> Self {
        let (tcp_tx, tcp_rx) = channel(config.tcp_send_cap);
        let (udp_tx, udp_rx) = channel(config.udp_send_cap);
        Self {
            transport: Transport(Arc::new(Inner {
                session, 
                tcp_send: tcp_tx,
                udp_send: udp_tx, 
                channels: channels.clone_with_empty_recv_channels(),
                joined_at: Instant::now(),
                auth_msg,
                status: AtomicU8::new(0),
                exit: RwLock::new(ExitCode::dc()),
            })),
            tcp_rx,
            udp_rx,
            udp_encoder: UdpEncoder::new(session, pending.addr, pending.socket),
            stream: pending.stream,
            tcp_encoder: TcpEncoder::new(),
            tcp_decoder: pending.decoder,
            status: Status::Pending,
        }
    }

    pub fn status_change(&mut self) -> Option<Status> {
        let status = self.transport.status();
        if status != self.status {
            self.status = status;
            Some(status)
        } else {
            None
        }
    }

    /// Checks if the status has changed and responds accordingly.
    /// If the transport is pending, timeout will be checked for. 
    /// If the transport has just been authenticated, the chan_bytes is encoded with channel 65534
    /// If the transport has just exited, the exit code is written on channel 65535.
    /// 
    /// Returns "true" if the transport has exited
    pub fn check_status(&mut self, chan_bytes: &[u8], auth_timeout: Duration) -> bool {
        match self.status {
            Status::Pending => {
                if Instant::now() > self.transport.0.joined_at + auth_timeout {
                    let exit = ExitCode::new(ExitStatus::TimedOut);
                    self.transport.disconnect(exit);
                }
            }
            Status::Authenticated => {
                // todo: check recv timeout
            },
            _ => {}
        }

        if Arc::strong_count(&self.transport.0) == 1 {
            self.transport.disconnect(ExitCode::new(ExitStatus::Disconnected));
        }

        match self.status_change() {
            Some(Status::Authenticated) => {
                self.tcp_encoder.encode_auth_success(self.transport.session(), chan_bytes);
            },
            Some(Status::Exited) => {
                self.tcp_encoder.encode_exit(&*self.transport.0.exit.read());
            },
            _ => {}
        }

        self.status == Status::Exited
    }

    pub fn udp_write(&mut self) {
        while let Ok((channel, data)) = self.udp_rx.try_recv() {
            self.udp_encoder.encode(channel, &data);
        }
        self.udp_encoder.flush();
    }

    pub fn tcp_write(&mut self) {
        while let Ok((channel, data)) = self.tcp_rx.try_recv() {
            self.tcp_encoder.encode(channel, &data);
        }

        if let Err(exit) = self.tcp_encoder.flush(&mut self.stream) {
            self.transport.disconnect(exit);
        }
    }

    pub fn tcp_read(&mut self) {
        loop {
            match self.tcp_decoder.read(&mut self.stream) {
                Ok(0) => return,
                Err(exit) => {
                    self.transport.disconnect(exit);
                    return;
                },
                Ok(_) => {
                    loop {
                        match self.tcp_decoder.decode() {
                            Ok(None) => break,
                            Err(exit) => {
                                self.transport.disconnect(exit);
                                return;
                            },
                            Ok(Some((channel, data))) => {
                                self.push(channel, data);
                            }
                        }
                    }
                }
            }
        }
    }

    pub fn push(&self, channel: u16, data: Bytes) {
        self.transport.0.channels.push(channel, data);
    }

    pub fn to_exiting(self) -> Exiting {
        Exiting {
            encoder: self.tcp_encoder,
            stream: self.stream,
            deadline: Instant::now() + Duration::from_secs_f32(3.0),
        }
    }
}

pub struct Exiting {
    encoder: TcpEncoder,
    stream: TcpStream,
    deadline: Instant,  
}

impl Exiting {
    /// Returns "true" when finished or failed.
    pub fn try_finish(&mut self) -> bool {
        if self.encoder.flush(&mut self.stream).is_err() {
            return true
        }

        Instant::now() > self.deadline || !self.encoder.has_remaining()
    }
}