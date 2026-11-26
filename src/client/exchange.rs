//! One request and its reply over a fresh TCP connection, as libslurm does it.

use std::io;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::frame::MAX_LEN;

/// Sends a framed request and returns the reply frame without its length prefix.
pub(crate) async fn round_trip(address: &str, request: &[u8]) -> io::Result<Vec<u8>> {
    let mut stream = TcpStream::connect(address).await?;
    stream.write_all(request).await?;
    let len = stream.read_u32().await? as usize;
    if len > MAX_LEN {
        return Err(io::Error::other(format!("a {len}-byte reply is too large")));
    }
    let mut reply = vec![0; len];
    stream.read_exact(&mut reply).await?;
    Ok(reply)
}
