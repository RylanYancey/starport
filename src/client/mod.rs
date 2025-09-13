use std::{net::{Ipv4Addr, SocketAddr, ToSocketAddrs}, sync::Arc, time::Duration};

use crate::{channels::Protocol, exit::{ExitCode, ExitStatus}};

mod transport;
use bytes::Bytes;
use mio::net::UdpSocket;
use transport::Transport;
mod connect;
use connect::{ConnectEvent, Connector};

#[derive(Clone)]
pub struct ClientConfig {
    pub auth_timeout: Duration,
    pub udp_send_cap: usize,
    pub tcp_send_cap: usize,
    pub max_tcp_recv: usize,
}

#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub enum ClientStatus {
    /// The client is not connected to a server, 
    /// nor is connected to a server. 
    #[default]
    Offline,

    /// The client is in the process of establishing a
    /// connection to a server. 
    Connecting,

    /// A connection was established, the client 
    /// is now waiting for the server to send a rejection
    /// or accept the connection by assigning a session.
    Authenticating,

    /// The Client is connected and authenticated, and 
    /// can now start sending / receiving messages. 
    Joined,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct StatusChange {
    pub prev: ClientStatus,
    pub curr: ClientStatus,
}

pub struct Client {
    config: ClientConfig,
    prev_status: ClientStatus,
    curr_status: ClientStatus,
    transport: Option<Transport>,
    exit_code: Option<ExitCode>,
    connector: Connector,
}

impl Client {
    pub fn new(config: ClientConfig) -> Self {
        Self {
            config,
            prev_status: ClientStatus::Offline,
            curr_status: ClientStatus::Offline,
            transport: None,
            exit_code: None,
            connector: Connector::new(),
        }
    }  

    fn set_status(&mut self, new: ClientStatus) {
        self.prev_status = self.curr_status;
        self.curr_status = new;
    }

    /// Get the connection status of the client. 
    pub fn status(&self) -> ClientStatus {
        self.curr_status
    }

    /// Consumes the exit code. 
    pub fn exit_code(&mut self) -> Option<ExitCode> {
        self.exit_code.take()
    }

    /// Terminate an existing connection, or cancel a pending one.
    pub fn disconnect(&mut self, exit: ExitCode) {
        if let Some(mut transport) = self.transport.take() {
            transport.disconnect(&exit);
            self.exit_code = Some(exit);
            self.set_status(ClientStatus::Offline);
        } else if self.connector.is_connecting() {
            self.connector.cancel();
            self.set_status(ClientStatus::Offline);
        }
    }

    /// Begin connecting to a server. 
    pub fn connect<A>(&mut self, addr: A) 
    where
        A: ToSocketAddrs + Send + 'static
    {
        self.disconnect(ExitCode::dc());
        self.connector.connect(addr, self.config.auth_timeout);
        self.set_status(ClientStatus::Connecting);
    }

    /// Set the message sent to the server on connection.
    pub fn set_auth_payload(&mut self, payload: &[u8]) {
        self.connector.set_auth_payload(payload);
    }

    /// Receive incoming messages from the server on this channel.
    pub fn recv(&self, channel: impl AsRef<str>) -> &[Bytes] {
        if let Some(transport) = &self.transport {
            transport.recv(channel.as_ref())
        } else {
            &[]
        }
    }

    /// Send a message to the Server on this channel, using the
    /// protocol set by the Server. 
    pub fn send(&self, channel: impl AsRef<str>, data: Bytes) {
        if let Some(transport) = &self.transport {
            transport.send(channel.as_ref(), data);
        }
    } 

    /// Send a message to the Server on this channel, overriding the 
    /// server's set protocol. 
    pub fn send_on(&self, channel: impl AsRef<str>, data: Bytes, protocol: Protocol) {
        if let Some(transport) = &self.transport {
            transport.send_on(channel.as_ref(), data, protocol);
        }
    }

    /// Tick Client state.
    /// 
    /// If the client is connecting, the connect thread is polled for events. 
    /// 
    /// If the client is connected, the send buffers are flushed and 
    /// incoming messages are read. Any existing incoming messages before
    /// the tick will be cleared. 
    pub fn tick(&mut self) -> Option<StatusChange> {
        if let Some(transport) = &mut self.transport {
            if let Err(exit) = transport.tick() {
                self.disconnect(exit);
            }
        } else {
            if self.connector.is_connecting() {
                match self.connector.poll() {
                    None => {},
                    Some(ConnectEvent::Authenticating) => {
                        self.set_status(ClientStatus::Authenticating)
                    },
                    Some(ConnectEvent::Failed(exit)) => {
                        self.disconnect(exit);
                    }
                    Some(ConnectEvent::Success { stream, mut decoder, channels, session, remote }) => {
                        match UdpSocket::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))) {
                            Ok(socket) => {
                                decoder.set_limit(self.config.max_tcp_recv);
                                self.set_status(ClientStatus::Joined);
                                self.transport = Some(Transport::new(
                                    &self.config, channels, stream, decoder, 
                                    session, remote, Arc::new(socket),
                                ));
                            },
                            Err(e) => {
                                self.disconnect(
                                    ExitCode::new(ExitStatus::NetworkError)
                                        .with_short("[Network Error 081] (Failed to bind UdpSocket)")
                                        .with_long(e.to_string())
                                );
                            }
                        }
                    }
                }
            }
        }

        (self.curr_status != self.prev_status).then(|| {
            let prev = self.prev_status;
            self.prev_status = self.curr_status;
            StatusChange {
                curr: self.curr_status,
                prev,
            }
        })
    }
}