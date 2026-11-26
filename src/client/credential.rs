//! Asks the local munged or SACK socket for a credential.

use std::io;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use crate::auth::{Auth, munge, sack};
use crate::error::Error;
use crate::frame::{Credential, MAX_LEN};
use crate::protocol::Protocol;

/// A credential carrying `payload`, the hash of the message it will sign.
pub(crate) async fn credential(
    auth: &Auth,
    protocol: Protocol,
    payload: &[u8],
) -> Result<Credential, Error> {
    let issued = match auth {
        Auth::Munge { socket } => munge_credential(socket, payload).await,
        Auth::Slurm { socket } => sack_token(socket, protocol, payload).await,
    };
    let (plugin, token) = issued.map_err(|error| Error::Credential {
        socket: auth.socket().to_owned(),
        reason: error.to_string(),
    })?;
    Ok(Credential { plugin, token })
}

async fn munge_credential(socket: &std::path::Path, payload: &[u8]) -> io::Result<(u32, String)> {
    let mut stream = UnixStream::connect(socket).await?;
    stream.write_all(&munge::request(payload)).await?;
    let mut header = [0; munge::HEADER_LEN];
    stream.read_exact(&mut header).await?;
    let len = munge::reply_len(&header)
        .filter(|&len| len <= MAX_LEN)
        .ok_or_else(|| io::Error::other("munged sent no encode response"))?;
    let mut body = vec![0; len];
    stream.read_exact(&mut body).await?;
    match munge::credential(&body) {
        Ok(Ok(credential)) => Ok((munge::PLUGIN, credential)),
        Ok(Err(refusal)) => Err(io::Error::other(format!("munged refused: {refusal}"))),
        Err(error) => Err(io::Error::other(error)),
    }
}

async fn sack_token(
    socket: &std::path::Path,
    protocol: Protocol,
    payload: &[u8],
) -> io::Result<(u32, String)> {
    let mut stream = UnixStream::connect(socket).await?;
    stream.write_all(&sack::request(protocol, payload)).await?;
    let len = stream.read_u32().await? as usize;
    if len == 0 || len > MAX_LEN {
        return Err(io::Error::other("sack sent no token"));
    }
    let mut token = vec![0; len];
    stream.read_exact(&mut token).await?;
    let token = token.strip_suffix(b"\0").unwrap_or(&token);
    Ok((sack::PLUGIN, String::from_utf8_lossy(token).into_owned()))
}
