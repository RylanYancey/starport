
use std::{io, net::SocketAddr, time::{Duration, Instant}};

use bytes::{BufMut, Bytes, BytesMut};
use mio::net::TcpStream;

use crate::{channels::{ChannelOptions, Channels}, session::{Session, SessionArena}, sync::{channel, Rx, Tx}};

mod transport;
pub use transport::{Transport, Status};
use transport::{Internal, Exiting};

mod socket;
use socket::{Socket, Pending};

#[derive(Clone)]
pub struct ServerConfig {
    /// The max amount of time the server will wait until a
    /// pending client is timed out. 
    pub auth_timeout: Duration,

    /// The max size, in bytes, of a TCP Message from a client.
    pub max_tcp_recv: usize,

    /// The size of the TCP Send Queue, per-transport.
    pub tcp_send_cap: usize,

    /// The size of the UDP Send Queue, per-transport. 
    pub udp_send_cap: usize,
}

pub struct Server {
    channels: Channels,
    signals: Vec<RuntimeSignal>,
    event_rx: Rx<Vec<ServerEvent>>,
    signal_tx: Tx<Vec<RuntimeSignal>>,
    started_at: Instant,
    ping_buf: BytesMut,
}

impl Server {
    pub fn init(
        channels: &[ChannelOptions],
        config: ServerConfig,
    ) -> Self {
        let (event_tx, event_rx) = channel(1);
        let (signal_tx, signal_rx) = channel(1);
        let chans = Channels::server(channels);
        let rt = IoRuntime {
            config: config.clone(), 
            channels: chans.clone_with_empty_recv_channels(),
            chan_bytes: crate::channels::encode(channels),
            transports: SessionArena::new(),
            sockets: Vec::new(),
            exiting: Vec::new(),
            events: Vec::new(),
            pending: Vec::new(),
        };

        std::thread::spawn(move || runtime(rt, event_tx, signal_rx));
        Self {
            channels: chans,
            signals: Vec::new(),
            event_rx,
            signal_tx,
            started_at: Instant::now(),
            ping_buf: BytesMut::new(),
        }
    }

    /// Get the index assigned to a channel by name. 
    /// This is more efficient to use than the label when sending/receiving, 
    /// which requires hashing to resolve the index.
    /// 
    /// Unlike the client, channel indices don't change. They are 
    /// assigned at startup and used for the duration the Server is up.
    pub fn get_channel_index(&self, name: impl AsRef<str>) -> Option<usize> {
        self.channels.get_index(name.as_ref())
    }

    /// The amount of time the Server has been up.
    pub fn uptime(&self) -> Duration {
        self.started_at.elapsed()
    }

    /// This function will block if the Server Thread hasn't finished its tick yet. 
    pub fn tick(&mut self) -> Vec<ServerEvent> {
        let start = Instant::now();
        match self.event_rx.recv() {
            None => return Vec::new(),
            Some(events) => {
                let elapsed = start.elapsed();
                if elapsed > Duration::from_secs_f32(1.0 / 1000.0) {
                    let ms = elapsed.as_millis();
                    log::warn!("(Starport) Server Runtime is lagging behind by {ms} ms, consider decreasing tickrate!");
                }
                let _ = self.signal_tx.send(std::mem::take(&mut self.signals));
                events
            }
        }
    }

    /// Begin serving on this address. 
    pub fn bind(&mut self, addr: SocketAddr) -> io::Result<()> {
        self.signals.push(RuntimeSignal::Bind(Box::new(Socket::new(addr)?)));
        Ok(())  
    }

    /// Set the response payload that will be sent when the server is pinged.
    pub fn set_ping_response(&mut self, data: &[u8]) {
        self.ping_buf.reserve(data.len() + 8);
        self.ping_buf.put_u64_le(0);
        self.ping_buf.put_slice(data);
        self.signals.push(RuntimeSignal::SetPing(self.ping_buf.split().freeze()));
    }
}

pub enum ServerEvent {
    /// A Client has connected and is awaiting authentication.
    Joined(Transport),

    /// A Client with this session has left and should be removed
    /// from any structures managed by your system. 
    Left(Session),
}

enum RuntimeSignal {
    Bind(Box<Socket>),
    SetPing(Bytes),
}

struct IoRuntime {
    config: ServerConfig,
    channels: Channels,
    chan_bytes: Bytes,
    transports: SessionArena<Internal>,
    sockets: Vec<Socket>,
    exiting: Vec<Exiting>,
    events: Vec<ServerEvent>,
    pending: Vec<Pending>,
}

impl IoRuntime {
    /// Update connection statuses
    fn connection_tick(&mut self) {
        // Check for changes to transport status and remove any that have exited. 
        for exiting in self.transports.extract(|_, tr| {
            tr.check_status(&self.chan_bytes, self.config.auth_timeout)
        }) {
            self.events.push(ServerEvent::Left(exiting.transport.session()));
            self.exiting.push(exiting.to_exiting());
        }

        let mut i = 0;
        while i < self.pending.len() {
            match self.pending[i].try_recv_auth_msg(self.config.auth_timeout) {
                Ok(None) => i += 1,
                Err(_) => { self.pending.swap_remove(i); },
                Ok(Some(auth_msg)) => {
                    let pending = self.pending.swap_remove(i);
                    self.insert(pending, auth_msg);
                }
            }
        }

        let mut i = 0;
        while i < self.exiting.len() {
            if self.exiting[i].try_finish() {
                self.exiting.swap_remove(i);
            } else {
                i += 1;
            }
        }

        for socket in &mut self.sockets {
            while let Some(pending) = socket.accept() {
                self.pending.push(pending);
            }
        }
    }

    /// Add a Transport
    fn insert(&mut self, mut pending: Pending, auth_msg: Bytes) {
        pending.decoder.set_limit(self.config.max_tcp_recv);
        let session = self.transports.insert_with(|session| {
            Internal::new(&self.config, session, pending, 
                &self.channels, auth_msg)
        });
        let transport = self.transports.get(session).unwrap().transport.clone();
        self.events.push(ServerEvent::Joined(transport));           
    }

    /// Run the UDP tick schedule
    fn udp_tick(&mut self) {
        // receive and decode udp packets
        for socket in &mut self.sockets {
            while let Some((addr, session)) = socket.udp_recv() {
                if let Some(transport) = self.transports.get_mut(session) {
                    transport.udp_encoder.set_target(addr);
                    while let Some((channel, data)) = socket.udp_decode() {
                        transport.push(channel, data);
                    }
                }
            }
        }

        // encode and send udp packets
        for transport in self.transports.values_mut() {
            transport.udp_write();
        }
    }

    /// Run the TCP tick schedule
    fn tcp_tick(&mut self) {
        // Send and Receive TCP packets
        for transport in self.transports.values_mut() {
            if transport.status == Status::Authenticated {
                transport.tcp_write();
                transport.tcp_read();
            }
        }
    }
}

fn runtime(
    mut rt: IoRuntime,
    event_tx: Tx<Vec<ServerEvent>>,
    signal_rx: Rx<Vec<RuntimeSignal>>,
) {
    log::info!("(Starport) Server Runtime has started.");
    let mut last_connection_tick = Instant::now();
    loop {
        if event_tx.send(std::mem::take(&mut rt.events)).is_err() {
            break;
        }

        match signal_rx.recv() {
            None => break,
            Some(mut signals) => {
                for signal in signals.drain(..) {
                    match signal {
                        RuntimeSignal::Bind(socket) => {
                            rt.sockets.push(*socket)
                        },
                        RuntimeSignal::SetPing(data) => {
                            for socket in &mut rt.sockets {
                                socket.ping_res = data.clone();
                            }
                        }
                    }
                }
            }
        }        

        rt.udp_tick();
        rt.tcp_tick();

        if Instant::now().duration_since(last_connection_tick) > Duration::from_secs_f32(0.5) {
            last_connection_tick = Instant::now();   
            rt.connection_tick();
        }
    }

    log::info!("(Starport) Server Runtime has exited.");
}