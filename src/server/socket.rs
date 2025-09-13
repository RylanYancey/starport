use std::{io, net::{IpAddr, SocketAddr}, sync::Arc, time::Duration};

use bytes::Bytes;
use mio::net::{TcpListener, TcpStream, UdpSocket};
use web_time::Instant;

use crate::{codec::{TcpDecoder, UdpDecoder}, exit::{ExitCode, ExitStatus}, session::Session};

pub struct Socket {
    pub listener: TcpListener,
    pub last_err: io::Result<()>,
    pub ping_res: Bytes,
    pub decoder: UdpDecoder,
    pub socket: Arc<UdpSocket>,
}

impl Socket {
    pub fn new(addr: SocketAddr) -> io::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind(addr)?,
            last_err: Ok(()),
            ping_res: Bytes::from([0u8; 8].as_slice()),
            decoder: UdpDecoder::new(),
            socket: Arc::new(UdpSocket::bind(addr)?)
        })
    }

    pub fn accept(&mut self) -> Option<Pending> {
        loop {
            match self.listener.accept() {
                Ok((stream, addr)) => {
                    return Some(Pending {
                        joined_at: Instant::now(),
                        decoder: TcpDecoder::new(1024),
                        socket: self.socket.clone(),
                        stream,
                        addr
                    })
                },
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return None,
                Err(e) => {
                    self.last_err = Err(e);
                    return None;
                }
            }
        }
    }

    pub fn udp_recv(&mut self) -> Option<(SocketAddr, Session)> {
        self.decoder.recv(&self.socket).ok()
    }

    pub fn udp_decode(&mut self) -> Option<(u16, Bytes)> {
        self.decoder.decode()
    }
}

pub struct Pending {
    pub joined_at: Instant,
    pub decoder: TcpDecoder,
    pub socket: Arc<UdpSocket>,
    pub stream: TcpStream,
    pub addr: SocketAddr,
}

impl Pending {
    pub fn try_recv_auth_msg(&mut self, auth_timeout: Duration) -> Result<Option<Bytes>, ExitCode> {
        if self.decoder.read(&mut self.stream)? != 0 {
            if let Some((_, data)) = self.decoder.decode()? {
                return Ok(Some(data))
            }
        } 

        if Instant::now() > self.joined_at + auth_timeout {
            return Err(ExitCode::new(ExitStatus::TimedOut));
        }

        Ok(None)
    }
}
