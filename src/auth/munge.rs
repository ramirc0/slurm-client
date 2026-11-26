//! The bytes of munged's socket protocol, as libmunge's `munge_encode` speaks it.
//!
//! On Linux, munged reads the caller's UID from the socket, so one request and one reply suffice.

use crate::error::DecodeError;
use crate::pack::{Pack, Unpack};

/// Slurm's number for `auth/munge`.
pub(crate) const PLUGIN: u32 = 101;

/// The socket munged listens on unless `AuthInfo` names another.
pub(crate) const SOCKET: &str = "/run/munge/munge.socket.2";

/// The length of the header before a request or reply body.
pub(crate) const HEADER_LEN: usize = 11;

const MAGIC: u32 = 0x0060_6D4B;
const VERSION: u8 = 4;
const ENCODE_REQUEST: u8 = 2;
const ENCODE_RESPONSE: u8 = 3;
const DEFAULT: u8 = 1;
const ANY: u32 = u32::MAX;

/// A request to encode `payload` into a credential that any UID and GID may decode, with munged's
/// default cipher, MAC, compression, realm and lifetime.
pub(crate) fn request(payload: &[u8]) -> Vec<u8> {
    let mut body = Pack::default();
    body.raw(&[DEFAULT, DEFAULT, DEFAULT, 0])
        .u32(0)
        .u32(ANY)
        .u32(ANY)
        .mem(payload);
    let body = body.into_bytes();
    let mut request = Pack::default();
    request
        .u32(MAGIC)
        .raw(&[VERSION, ENCODE_REQUEST, 0])
        .mem(&body);
    request.into_bytes()
}

/// The length of the body that follows a reply header, or `None` when the header is not an encode
/// response.
pub(crate) fn reply_len(header: &[u8; HEADER_LEN]) -> Option<usize> {
    let mut fields = Unpack::new(header);
    let (magic, version, kind) = (fields.u32().ok()?, fields.u8().ok()?, fields.u8().ok()?);
    fields.u8().ok()?;
    let len = fields.u32().ok()?;
    ((magic, version, kind) == (MAGIC, VERSION, ENCODE_RESPONSE)).then_some(len as usize)
}

/// The credential in a reply body, or munged's refusal as `Ok(Err(message))`.
pub(crate) fn credential(body: &[u8]) -> Result<Result<String, String>, DecodeError> {
    let mut reply = Unpack::new(body);
    let error = reply.u8()?;
    let message_len = reply.u8()?;
    let message = reply.take(usize::from(message_len))?;
    if error != 0 {
        let message = String::from_utf8_lossy(message);
        return Ok(Err(message.trim_end_matches('\0').to_owned()));
    }
    let credential = reply.mem()?.unwrap_or_default();
    let credential = credential.strip_suffix(b"\0").unwrap_or(credential);
    Ok(Ok(String::from_utf8_lossy(credential).into_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reply_gives_its_credential_or_its_refusal() {
        let mut granted = Pack::default();
        granted.u8(0).u8(0).mem(b"MUNGE:abc:\0");
        assert_eq!(
            credential(&granted.into_bytes()).unwrap(),
            Ok("MUNGE:abc:".to_owned())
        );
        let mut refused = Pack::default();
        refused.u8(5).u8(4).raw(b"no\0\0");
        assert_eq!(
            credential(&refused.into_bytes()).unwrap(),
            Err("no".to_owned())
        );
    }

    #[test]
    fn a_request_header_counts_its_body() {
        let request = request(b"payload");
        assert_eq!(request.len(), HEADER_LEN + 4 + 12 + 4 + 7);
        assert_eq!(request[7..11], [0, 0, 0, 27]);
        let mut header = [0; HEADER_LEN];
        header.copy_from_slice(&request[..HEADER_LEN]);
        assert_eq!(reply_len(&header), None, "a request is not a response");
        header[5] = ENCODE_RESPONSE;
        assert_eq!(reply_len(&header), Some(27));
    }
}
