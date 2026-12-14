//! `RecordPipe`: a reliable, ordered, message-framed byte pipe carrying one handshake message or
//! one sealed record per message. Direct WebSocket (`/ws/c`) and relay pipe sockets implement it.

use hrn_kernel::Result;
use std::future::Future;

/// WebSocket close codes the tunnel uses (4.7).
pub mod close {
    /// Normal end.
    pub const NORMAL: u16 = 1000;
    /// Protocol violation, wrong sizes, bad key.
    pub const PROTOCOL: u16 = 4400;
    /// Handshake rejected (unknown key, failed finish).
    pub const REJECTED: u16 = 4403;
    /// Handshake or HELLO timeout.
    pub const TIMEOUT: u16 = 4408;
    /// Duplicate CH.
    pub const DUPLICATE: u16 = 4409;
    /// Device revoked.
    pub const GONE: u16 = 4410;
    /// Version unsupported.
    pub const VERSION: u16 = 4426;
    /// Slots full or contested pairing.
    pub const BUSY: u16 = 4429;
}

/// Receiving half.
pub trait PipeSource: Send + 'static {
    /// Next binary message; `Ok(None)` once the peer closed.
    fn recv(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;
}

/// Sending half.
pub trait PipeSink: Send + 'static {
    /// Send one binary message.
    fn send(&mut self, frame: Vec<u8>) -> impl Future<Output = Result<()>> + Send;
    /// Close the pipe with a WebSocket close `code`.
    fn close(&mut self, code: u16) -> impl Future<Output = ()> + Send;
}

/// A pipe that can be split into independent halves.
pub trait RecordPipe: Send + 'static {
    /// Receiving half.
    type Source: PipeSource;
    /// Sending half.
    type Sink: PipeSink;
    /// Split into halves.
    fn split(self) -> (Self::Source, Self::Sink);
}
