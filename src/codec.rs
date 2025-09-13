use std::{io::{self, Read, Write}, net::SocketAddr, sync::Arc};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use mio::net::{TcpStream, UdpSocket};

use crate::{exit::{ExitStatus, ExitCode}, session::Session};


pub struct UdpEncoder {
    target: SocketAddr,
    socket: Arc<UdpSocket>,
    buffer: Vec<u8>,    
}

impl UdpEncoder {
    pub fn new(session: Session, target: SocketAddr, socket: Arc<UdpSocket>) -> Self {
        let mut buffer = Vec::with_capacity(1200);
        buffer.put_u32_le(session.idx);
        buffer.put_u32_le(session.tag);
        Self { target, socket, buffer }
    }

    pub fn set_target(&mut self, addr: SocketAddr) {
        self.target = addr;
    }

    pub fn encode(&mut self, channel: u16, data: &[u8]) {
        if self.buffer.len() + 4 + data.len() > 1200 {
            self.flush()
        }
        self.buffer.put_u16_le(data.len() as u16);
        self.buffer.put_u16_le(channel);
        self.buffer.put_slice(data);
    }

    pub fn flush(&mut self) {
        if self.buffer.len() > 8 {
            let _ = self.socket.send_to(&self.buffer, self.target);
            self.buffer.resize(8, 0);
        }
    }
}

pub struct UdpDecoder {
    buffer: BytesMut,
}

impl UdpDecoder {
    pub fn new() -> Self {
        Self { buffer: BytesMut::with_capacity(4096) }
    }

    pub fn recv(&mut self, socket: &UdpSocket) -> Result<(SocketAddr, Session), ()> {
        self.buffer.clear();
        self.buffer.reserve(1500);
        let spare = unsafe {
            let spare = self.buffer.spare_capacity_mut();
            std::slice::from_raw_parts_mut(
                spare.as_mut_ptr().cast::<u8>(), spare.len()
            )
        };

        loop {
            match socket.recv_from(spare) {
                Ok((amt, addr)) => {
                    if amt < 8 {  continue }
                    unsafe { self.buffer.set_len(amt); }
                    let session = Session{
                        idx: self.buffer.get_u32_le(),
                        tag: self.buffer.get_u32_le(),
                    };
                    return Ok((addr, session))
                },
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return Err(()),
            } 
        }
    }

    pub fn decode(&mut self) -> Option<(u16, Bytes)> {
        if self.buffer.len() >= 4 {
            let len = self.buffer.get_u16_le() as usize;
            let channel = self.buffer.get_u16_le();
            if self.buffer.len() >= len {
                return Some((channel, self.buffer.split_to(len).freeze()));
            }
        }
        None
    }
}

pub struct TcpEncoder {
    buffer: BytesMut,
}

impl TcpEncoder {
    pub fn new() -> Self {
        Self { buffer: BytesMut::with_capacity(4096) }
    }

    pub fn encode(&mut self, channel: u16, data: &[u8]) {
        self.buffer.reserve(data.len() + 6);
        self.buffer.put_u32_le(data.len() as u32);
        self.buffer.put_u16_le(channel);
        self.buffer.put_slice(data);
    }

    pub fn encode_exit(&mut self, exit: &ExitCode) {
        self.buffer.reserve(exit.encoded_len() + 6);
        self.buffer.put_u32_le(exit.encoded_len() as u32);
        self.buffer.put_u16_le(u16::MAX);
        exit.encode(&mut self.buffer);
    }

    pub fn encode_auth_success(&mut self, session: Session, chan_bytes: &[u8]) {
        self.buffer.reserve(8 + 6 + chan_bytes.len());
        self.buffer.put_u32_le((chan_bytes.len() + 8) as u32);
        self.buffer.put_u16_le(u16::MAX - 1);
        self.buffer.put_u32_le(session.idx);
        self.buffer.put_u32_le(session.tag);
        self.buffer.put_slice(chan_bytes);
    }

    pub fn has_remaining(&self) -> bool {
        self.buffer.has_remaining()
    }

    pub fn flush(&mut self, stream: &mut TcpStream) -> Result<(), ExitCode> {
        while self.buffer.has_remaining() {
            match stream.write(&self.buffer) {
                Ok(0) => return Err(
                    ExitCode::new(ExitStatus::Disconnected)
                        .with_short("[Network Error 000] (Tcp Disconnection while Writing)")
                ),
                Ok(amt) => self.buffer.advance(amt),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(
                    ExitCode::new(ExitStatus::NetworkError)
                        .with_short("[Network Error 001] (Io Error while Writing Tcp Stream)")
                        .with_long(e.to_string())
                ),
            }
        }
        Ok(())
    }
}

pub struct TcpDecoder {
    header: Option<(usize, u16)>,
    buffer: BytesMut,
    limit: usize,
}

impl TcpDecoder {
    pub fn new(limit: usize) -> Self {
        Self {
            header: None,
            buffer: BytesMut::with_capacity(4096),
            limit,
        }
    }

    /// Change the message size limit
    pub fn set_limit(&mut self, new_limit: usize) {
        self.limit = new_limit;
    }

    pub fn read_blocking(&mut self, stream: &mut std::net::TcpStream) -> Result<usize, ExitCode> {
        self.buffer.reserve(2048);
        let spare = unsafe {
            let spare = self.buffer.spare_capacity_mut();
            std::slice::from_raw_parts_mut(
                spare.as_mut_ptr().cast::<u8>(), spare.len()
            )
        };

        loop {
            match stream.read(spare) {
                Ok(0) => return Err(ExitCode::new(ExitStatus::Disconnected)),
                Ok(amt) => {
                    unsafe { self.buffer.set_len(self.buffer.len() + amt); }
                    return Ok(amt);
                },
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(0),
                Err(e) => {
                    return Err(
                        ExitCode::new(ExitStatus::NetworkError)
                            .with_short("[Network Error 002] (Tcp Read Error)")
                            .with_long(e.to_string())
                    )
                }
            }
        }
    }

    /// Returns Ok(0) if there is nothing else to read.
    pub fn read(&mut self, stream: &mut TcpStream) -> Result<usize, ExitCode> {
        self.buffer.reserve(2048);
        let spare = unsafe {
            let spare = self.buffer.spare_capacity_mut();
            std::slice::from_raw_parts_mut(
                spare.as_mut_ptr().cast::<u8>(), spare.len()
            )
        };

        loop {
            match stream.read(spare) {
                Ok(0) => return Err(ExitCode::new(ExitStatus::Disconnected)),
                Ok(amt) => {
                    unsafe { self.buffer.set_len(self.buffer.len() + amt) }
                    return Ok(amt);
                },
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(0),
                Err(e) => {
                    return Err(
                        ExitCode::new(ExitStatus::NetworkError)
                            .with_short("[Network Error 002] (Tcp Read Error)")
                            .with_long(e.to_string())
                    )
                }
            }
        }
    }

    pub fn decode(&mut self) -> Result<Option<(u16, Bytes)>, ExitCode> {
        let (len, channel) = match self.header {
            Some(v) => v,
            None => {
                if self.buffer.len() < 6 { return Ok(None) }
                let len = self.buffer.get_u32_le() as usize;
                if len > self.limit { 
                    return Err(ExitCode::new(ExitStatus::ProtocolViolation)
                        .with_short("[Network Error 003] (Tcp Packet Size Limit Reached)"));
                }
                let channel = self.buffer.get_u16_le();
                self.header = Some((len, channel));
                (len, channel)
            }
        };

        if self.buffer.len() >= len {
            self.header = None;
            Ok(Some((channel, self.buffer.split_to(len).freeze())))
        } else {
            self.buffer.reserve(len);
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, net::SocketAddr, sync::Arc, time::{Duration, Instant}};

    use bytes::Buf;
    use mio::net::UdpSocket;

    use crate::{codec::{UdpDecoder, UdpEncoder}, Session};

    #[test]
    fn udp_encode() {
        let recv_addr = "127.0.0.1:34991".parse::<SocketAddr>().unwrap();
        let unspecified = "0.0.0.0:0".parse::<SocketAddr>().unwrap();
        let send_socket = Arc::new(UdpSocket::bind(unspecified).unwrap());
        let recv_socket = Arc::new(UdpSocket::bind(recv_addr).unwrap());
        let session = Session::new(99, 334191);
        let mut encoder = UdpEncoder::new(session, recv_addr, send_socket);
        let mut decoder = UdpDecoder::new();

        let mut check = HashSet::new();
        for i in 0..128_u32 {
            check.insert(i);
            encoder.encode(i as u16, &i.to_le_bytes());
        }
        encoder.flush();
        
        let start = Instant::now();
        loop {
            if let Ok((_, s)) = decoder.recv(&recv_socket) {
                assert_eq!(s, session);
                while let Some((channel, mut data)) = decoder.decode() {
                    assert_eq!(channel as u32, data.get_u32_le());
                    assert!(check.remove(&(channel as u32)), "{channel}");
                }
                break;
            }

            std::thread::sleep(Duration::from_secs_f32(1.0 / 20.0));
            if start.elapsed().as_millis() > 500 {
                panic!("Did not receive");
            }
        }

        assert_eq!(check.len(), 0);
    }
}