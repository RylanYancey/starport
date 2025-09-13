
use std::{collections::HashMap, sync::Arc};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

use crate::{sync::AtomicQueue, ExitCode, ExitStatus};

#[derive(Copy, Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub enum Protocol {
    /// Ordered, Reliable, High-Latency
    Tcp, 

    /// Unordered, Unreliable, Low-Latency
    Udp
}

#[derive(Copy, Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub enum SentBy {
    /// The channel is Client -> Server
    Client,
    /// The channel is Server -> Client
    Server,
    /// The channel is Server <-> Client
    Both,
}

/// Configurations for message channels.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChannelOptions {
    /// The name used to identify the Channel. Maps
    /// to an index after initialization or joining.
    pub name: String,

    /// The protocol to use when sending messages on this channel.
    pub send_protocol: Protocol,

    /// The capacity of the receive buffer for this channel.
    /// This is ignored on the Client, which use Vectors instead of Atomic Queues. 
    /// On the Server, if the recv buffer fills up, the oldest elements will be discarded.
    pub recv_capacity: usize,

    /// The "side" that sends messages of this type. 
    pub sent_by: SentBy,
}

pub struct Channel {
    pub send: Option<Protocol>,
    pub recv: Option<AtomicQueue<Bytes>>,
}

pub struct Channels {
    /// Lookup table for channel names to indices.
    names: Arc<HashMap<Arc<str>, usize>>,
    items: Vec<Channel>,
}

impl Channels {
    pub fn server(options: &[ChannelOptions]) -> Self {
        let mut names = HashMap::with_capacity(options.len());
        let mut items = Vec::with_capacity(options.len());
        for (i, opt) in options.iter().enumerate() {
            names.insert(Arc::from(&*opt.name), i);
            items.push(
                Channel {
                    send: matches!(opt.sent_by, SentBy::Server | SentBy::Both)
                        .then(|| opt.send_protocol),
                    recv: matches!(opt.sent_by, SentBy::Client | SentBy::Both)
                        .then(|| AtomicQueue::new(opt.recv_capacity)),
                }
            )
        }
        Self {
            names: Arc::new(names),
            items,
        }
    }

    pub fn get_unchecked(&self, i: usize) -> &Channel {
        debug_assert!(i < self.items.len());
        unsafe { self.items.get_unchecked(i) }
    }

    pub fn get<K>(&self, channel: K) -> Option<&Channel>
    where
        K: ChannelKey
    {
        if let Some(i) = K::resolve(channel, self) {
            Some(self.get_unchecked(i))
        } else {
            None
        }
    }

    pub fn get_index(&self, name: &str) -> Option<usize> {
        self.names.get(name).copied()
    }

    pub fn push(&self, channel: u16, data: Bytes) {
        if let Some(ch) = self.items.get(channel as usize) {
            if let Some(recv) = &ch.recv {
                recv.force_push(data);
                return;
            }
        }

        #[cfg(debug_assertions)]
        log::warn!("[Network Error 083] (Received message on unknown channel: '{channel}')");
    }

    pub fn clone_with_empty_recv_channels(&self) -> Self {
        Self {
            names: self.names.clone(),
            items: self.items.iter().map(|ch| {
                Channel {
                    send: ch.send,
                    recv: ch.recv.as_ref().map(|q| {
                        AtomicQueue::new(q.capacity())
                    })
                }
            }).collect::<Vec<_>>()
        }
    }
}

pub trait ChannelKey {
    fn resolve(key: Self, channels: &Channels) -> Option<usize>;
}

impl ChannelKey for usize {
    fn resolve(key: Self, channels: &Channels) -> Option<usize> {
        if key < channels.items.len() { Some(key) } else { None }
    }
}

impl ChannelKey for &str {
    fn resolve(key: Self, channels: &Channels) -> Option<usize> {
        channels.names.get(key).copied()
    }
}

pub fn encode(options: &[ChannelOptions]) -> Bytes {
    let mut buf = BytesMut::new();
    ciborium::into_writer(options, (&mut buf).writer()).unwrap();
    buf.freeze()
}

pub fn decode(buf: Bytes) -> Result<Vec<ChannelOptions>, ExitCode> {
    match ciborium::from_reader::<Vec<ChannelOptions>, _>(buf.reader()) {
        Ok(vec) => Ok(vec),
        Err(e) => {
            Err(ExitCode::new(ExitStatus::NetworkError)
                .with_short("[Network Error 083] (Failed to deserialize channel map)")
                .with_long(e.to_string()))
        }
    }
}