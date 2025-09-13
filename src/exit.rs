use bytes::{Buf, BufMut};


#[derive(Clone, Debug, Default)]
pub struct ExitCode {
    pub status: ExitStatus,
    pub short: Option<String>,
    pub long: Option<String>,
}

impl ExitCode {
    pub fn new(status: ExitStatus) -> Self {
        Self { status, short: None, long: None }
    }

    pub fn dc() -> Self {
        Self::new(ExitStatus::Disconnected)
    }

    pub fn with_short(mut self, short: impl Into<String>) -> Self {
        self.short = Some(short.into());
        self
    }

    pub fn with_long(mut self, long: impl Into<String>) -> Self {
        self.long = Some(long.into());
        self
    }

    pub fn encoded_len(&self) -> usize {
        3 + self.short.as_ref().map(String::len).unwrap_or(0) + 
            self.long.as_ref().map(String::len).unwrap_or(0)
    }

    pub fn encode(&self, mut buf: impl BufMut) {
        buf.put_u8(self.status as u8);
        buf.put_u16(self.short.as_ref().map(String::len).unwrap_or(0) as u16);
        if let Some(short) = &self.short {
            buf.put_slice(short.as_bytes());
        }
        if let Some(long) = &self.long {
            buf.put_slice(long.as_bytes());
        }
    }

    pub fn decode(mut buf: &[u8]) -> Self {
        if buf.remaining() < 3 { return Self::dc() }
        let status = ExitStatus::from(buf.get_u8());
        let short_len = usize::min(buf.get_u16_le() as usize, buf.remaining());
        let short = (short_len != 0).then(|| {
            let s = String::from_utf8(buf[..short_len].to_vec()).unwrap_or_else(|_| "Not Valid UTF-8".into());
            buf.advance(short_len);
            s
        });
        let long = (buf.remaining() != 0).then(|| {
            String::from_utf8(buf[..].to_vec())
                .unwrap_or_else(|_| "Not Valid UTF-8".into())
        });
        Self { status, short, long }
    }
}

#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub enum ExitStatus {
    /// TcpStream dropped or dc requested.
    #[default]
    Disconnected = 0,

    /// An unexpected IO Error occurred.
    NetworkError = 1,

    /// A message was not sent for some period of time.
    TimedOut = 2,

    /// A message violated an expectation.
    ProtocolViolation = 3,

    /// Couldn't resolve an ip string to a socket addr.
    AddressUnresolvable = 4,
}

impl From<u8> for ExitStatus {
    fn from(value: u8) -> Self {
        match value {
            1 => ExitStatus::NetworkError,
            2 => ExitStatus::TimedOut,
            3 => ExitStatus::ProtocolViolation,
            4 => ExitStatus::AddressUnresolvable,
            _ => ExitStatus::Disconnected,            
        }
    }
}
