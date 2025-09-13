use std::{collections::HashMap, net::{IpAddr, Ipv4Addr, SocketAddr}, sync::Arc};

use bytes::Bytes;
use mio::net::{TcpStream, UdpSocket};

use crate::{channels::{ChannelOptions, Protocol, SentBy}, client::ClientConfig, codec::{TcpDecoder, TcpEncoder, UdpDecoder, UdpEncoder}, exit::{ExitCode, ExitStatus}, session::Session, sync::AtomicQueue};


pub struct Transport {
    sendable: HashMap<String, (Protocol, u16)>,
    recvable: HashMap<String, usize>,
    recv_bufs: Vec<Option<Vec<Bytes>>>,
    stream: TcpStream,
    socket: Arc<UdpSocket>,
    session: Session,
    udp_encoder: UdpEncoder,
    udp_decoder: UdpDecoder,
    tcp_encoder: TcpEncoder,
    tcp_decoder: TcpDecoder,
    udp_queue: AtomicQueue<(u16, Bytes)>,
    tcp_queue: AtomicQueue<(u16, Bytes)>,
}

impl Transport {
    pub fn new(
        config: &ClientConfig,
        mut channels: Vec<ChannelOptions>,
        stream: TcpStream,
        tcp_decoder: TcpDecoder,
        session: Session,
        remote: SocketAddr,
        socket: Arc<UdpSocket>,
    ) -> Self {
        // send 3 empty udp packets with our session so the server knows our socket address.
        let b = session.to_bytes();
        for _ in 0..3 {
            let _ = socket.send_to(&b, remote);
        }

        // initialize the send/recv map.
        let mut sendable = HashMap::with_capacity(channels.len());
        let mut recvable = HashMap::with_capacity(channels.len());
        let mut recv_bufs = Vec::with_capacity(channels.len());
        for (i, opt) in channels.drain(..).enumerate() {
            if matches!(opt.sent_by, SentBy::Client | SentBy::Both) {
                sendable.insert(opt.name.clone(), (opt.send_protocol, i as u16));
            }

            if matches!(opt.sent_by, SentBy::Server | SentBy::Both) {
                recvable.insert(opt.name, i);
                recv_bufs.push(Some(Vec::new()));
            } else {
                recv_bufs.push(None);
            }
        }

        Self {
            sendable,
            recvable,
            recv_bufs,
            stream,
            socket: socket.clone(),
            session,
            udp_encoder: UdpEncoder::new(session, remote, socket),
            udp_decoder: UdpDecoder::new(),
            tcp_encoder: TcpEncoder::new(),
            tcp_decoder,
            udp_queue: AtomicQueue::new(config.udp_send_cap),
            tcp_queue: AtomicQueue::new(config.tcp_send_cap),
        }
    }

    pub fn send(&self, channel: &str, data: Bytes) {
        if data.len() == 0 { return }
        if let Some((protocol, key)) = self.sendable.get(channel).copied() {
            if protocol == Protocol::Tcp || data.len() > 255 {
                if let Some(_) = self.tcp_queue.force_push((key, data)) {
                    log::warn!("[Network Error 074] (Attempted to send a message on channel '{channel}', but the send TCP queue was full.");
                }
            } else {
                if let Some(_) = self.udp_queue.force_push((key, data)) {
                    log::warn!("[Network Error 075] (Attempted to send a message on channel '{channel}', but the UDP send queue was full.");
                }
            }
        } else {
            log::warn!("[Network Error 072] (Attempted to send message on channel '{channel}', but it does not exist or is not sendable.)")
        }
    }

    pub fn send_on(&self, channel: &str, data: Bytes, on: Protocol) {
        if data.len() == 0 { return }
        if let Some((_, key)) = self.sendable.get(channel).copied() {
            match on {
                Protocol::Tcp | _ if data.len() > 255 => {
                    if let Some(_) = self.tcp_queue.force_push((key, data)) {
                        log::warn!("[Network Error 074] (Attempted to send a message on channel '{channel}', but the send TCP queue was full.");
                    }
                },
                _ => {
                    if let Some(_) = self.udp_queue.force_push((key, data)) {
                        log::warn!("[Network Error 075] (Attempted to send a message on channel '{channel}', but the UDP send queue was full.");
                    }
                }
            }
        } else {
            log::warn!("[Network Error 072] (Attempted to send message on channel '{channel}', but it does not exist or is not sendable.)")
        }
    }

    pub fn recv(&self, channel: &str) -> &[Bytes] {
        if let Some(i) = self.recvable.get(channel).copied() {
            self.recv_bufs.get(i).unwrap().as_ref().unwrap().as_slice()
        } else {
            log::warn!("[Network Error 076] (Attempted to recv messages on channel '{channel}', but it does not exist or is not receivable)");
            &[]
        }
    }

    pub fn push(&mut self, channel: usize, data: Bytes) {
        if let Some(buf) = self.recv_bufs.get_mut(channel) {
            if let Some(buf) = buf.as_mut() {
                buf.push(data);
                return;
            }
        }

        if let Some(name) = self.sendable.iter().find_map(|(label, &(_, id))| (id == channel as u16).then(|| label.as_str())) {
            log::warn!("[Network Error 078] (A Message was received on channel '{name}', but it was not receivable.")
        } else {
            log::warn!("[Network Error 077] (A Message was received on channel index '{channel}', but it did not exist)");
        }
    }

    pub fn tick(&mut self) -> Result<(), ExitCode> {
        // encode outgoing udp packets
        while let Some((channel, data)) = self.udp_queue.pop() {
            self.udp_encoder.encode(channel, &data);
        }
        self.udp_encoder.flush();

        // encode outgoing tcp packets
        while let Some((channel, data)) = self.tcp_queue.pop() {
            self.tcp_encoder.encode(channel, &data);
        }
        self.tcp_encoder.flush(&mut self.stream)?;

        // clear receive buffers
        for buf in self.recv_bufs.iter_mut() {
            if let Some(buf) = buf {
                buf.clear();
            }
        }

        // decode incoming tcp packets
        loop {
            if self.tcp_decoder.read(&mut self.stream)? == 0 {
                break;
            }

            while let Some((channel, data)) = self.tcp_decoder.decode()? {
                self.push(channel as usize, data);
            } 
        }

        // decode incoming udp packets
        while let Ok((addr, session)) = self.udp_decoder.recv(&self.socket) {
            if session == self.session {
                self.udp_encoder.set_target(addr);
                while let Some((channel, data)) = self.udp_decoder.decode() {
                    self.push(channel as usize, data)
                }
            }
        }

        Ok(())
    }

    pub fn disconnect(&mut self, exit: &ExitCode) {
        self.tcp_encoder.encode_exit(exit);
        let _ = self.tcp_encoder.flush(&mut self.stream);
    }
}
