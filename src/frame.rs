//! A message as it crosses the wire: its length, a header, a credential and the body.

use k12::{CustomRefKt128, ExtendableOutput, Update, XofReader};

use crate::error::DecodeError;
use crate::message::MessageType;
use crate::pack::{Pack, Unpack};
use crate::protocol::Protocol;

/// The header flag of a message without a credential, which every reply sets since Slurm 23.02.
const NO_AUTH_CRED: u16 = 1 << 6;
const AF_INET: u16 = 2;
const AF_INET6: u16 = 10;
/// Slurm's `HASH_PLUGIN_K12`.
const HASH_K12: u8 = 2;

/// The largest message Slurm accepts, 1 GiB.
pub(crate) const MAX_LEN: usize = 1 << 30;

/// What an auth plugin puts in a message to prove who sent it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Credential {
    /// The plugin's number, such as 101 for `auth/munge`.
    pub(crate) plugin: u32,
    /// The plugin's token.
    pub(crate) token: String,
}

/// The hash of a message that its credential carries, which ties the credential to the message: a
/// type byte, then `KangarooTwelve` of the body, customized by the message type.
pub(crate) fn hash(message: MessageType, body: &[u8]) -> [u8; 33] {
    let customization = message.0.to_be_bytes();
    let mut hasher = CustomRefKt128::new_customized(&customization);
    hasher.update(body);
    let mut hash = [HASH_K12; 33];
    hasher.finalize_xof().read(&mut hash[1..]);
    hash
}

/// Header flags of the message that opens a persistent connection to slurmdbd: its credential is
/// good for any recipient, and the message type is written before the header too.
const GLOBAL_AUTH_KEY: u16 = 1;
const SLURMDBD_CONNECTION: u16 = 1 << 1;

/// Frames a request to slurmctld.
///
/// # Panics
///
/// Panics when the body is 4 GiB or longer.
pub(crate) fn request(
    protocol: Protocol,
    message: MessageType,
    credential: &Credential,
    body: &[u8],
) -> Vec<u8> {
    let mut rest = Pack::default();
    header(&mut rest, protocol, 0, message, credential, body);
    let rest = rest.into_bytes();
    let mut frame = Pack::default();
    frame.mem(&rest);
    frame.into_bytes()
}

/// Frames the message that opens a persistent connection to slurmdbd.
///
/// # Panics
///
/// Panics when the body is 4 GiB or longer.
pub(crate) fn persistent_request(
    protocol: Protocol,
    message: MessageType,
    credential: &Credential,
    body: &[u8],
) -> Vec<u8> {
    let mut rest = Pack::default();
    rest.u16(message.0);
    let flags = GLOBAL_AUTH_KEY | SLURMDBD_CONNECTION;
    header(&mut rest, protocol, flags, message, credential, body);
    let rest = rest.into_bytes();
    let mut frame = Pack::default();
    frame.mem(&rest);
    frame.into_bytes()
}

/// Writes a message's header, its credential and its body.
fn header(
    pack: &mut Pack,
    protocol: Protocol,
    flags: u16,
    message: MessageType,
    credential: &Credential,
    body: &[u8],
) {
    pack.u16(protocol.number())
        .u16(flags)
        .u16(message.0)
        .u32(u32::try_from(body.len()).expect("under 4 GiB"))
        // No forwarding, no returned replies and no origin address.
        .u16(0)
        .u16(0)
        .u16(0)
        .u32(credential.plugin)
        .str(Some(&credential.token))
        .raw(body);
}

/// Strips the header and any credential from a reply, without its length prefix, and gives its type
/// and body.
pub(crate) fn reply(frame: &[u8], protocol: Protocol) -> Result<(MessageType, &[u8]), DecodeError> {
    let mut unpack = Unpack::new(frame);
    let version = unpack.u16()?;
    if version != protocol.number() {
        return Err(DecodeError::Version {
            got: version,
            expected: protocol.number(),
        });
    }
    let flags = unpack.u16()?;
    let message = MessageType(unpack.u16()?);
    let body_len = unpack.u32()? as usize;
    if unpack.u16()? != 0 || unpack.u16()? != 0 {
        return Err(DecodeError::Forwarded);
    }
    match unpack.u16()? {
        AF_INET => {
            unpack.take(6)?;
        }
        AF_INET6 => {
            unpack.mem()?;
            unpack.u16()?;
        }
        _ => {}
    }
    if flags & NO_AUTH_CRED == 0 {
        unpack.u32()?;
        unpack.mem()?;
    }
    let body = unpack.take(body_len)?;
    unpack.finish()?;
    Ok((message, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reply_frame(flags: u16, body: &[u8]) -> Vec<u8> {
        let mut frame = Pack::default();
        frame
            .u16(Protocol::V23_11.number())
            .u16(flags)
            .u16(2010)
            .u32(u32::try_from(body.len()).unwrap())
            .u16(0)
            .u16(0)
            .u16(0);
        if flags & NO_AUTH_CRED == 0 {
            frame.u32(101).str(Some("MUNGE:credential"));
        }
        frame.raw(body);
        frame.into_bytes()
    }

    #[test]
    fn a_reply_gives_its_type_and_body_with_or_without_a_credential() {
        for flags in [0, NO_AUTH_CRED] {
            let frame = reply_frame(flags, b"body");
            let (message, body) = reply(&frame, Protocol::V23_11).unwrap();
            assert_eq!(message, MessageType::RESPONSE_PARTITION_INFO);
            assert_eq!(body, b"body");
            for len in 0..frame.len() {
                assert!(reply(&frame[..len], Protocol::V23_11).is_err(), "{len}");
            }
        }
    }

    #[test]
    fn a_reply_in_another_version_or_with_extra_bytes_fails() {
        let mut frame = reply_frame(NO_AUTH_CRED, b"body");
        frame.push(0);
        assert!(matches!(
            reply(&frame, Protocol::V23_11),
            Err(DecodeError::Trailing { .. })
        ));
        frame[0] = 0x2c;
        assert!(matches!(
            reply(&frame, Protocol::V23_11),
            Err(DecodeError::Version { got: 0x2c00, .. })
        ));
    }

    #[test]
    fn a_request_is_length_header_credential_body() {
        let credential = Credential {
            plugin: 101,
            token: "t".into(),
        };
        let frame = request(
            Protocol::V23_11,
            MessageType::REQUEST_PING,
            &credential,
            b"xy",
        );
        let expected: &[u8] = &[
            0, 0, 0, 28, // length
            0x28, 0, 0, 0, 0x03, 0xf0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, // header
            0, 0, 0, 101, 0, 0, 0, 2, b't', 0, // credential
            b'x', b'y',
        ];
        assert_eq!(frame, expected);
    }

    #[test]
    fn the_hash_depends_on_the_body_and_the_type() {
        let ping = hash(MessageType::REQUEST_PING, b"");
        assert_eq!(ping[0], HASH_K12);
        assert_ne!(ping, hash(MessageType::REQUEST_PARTITION_INFO, b""));
        assert_ne!(ping, hash(MessageType::REQUEST_PING, b"x"));
    }

    proptest::proptest! {
        #[test]
        fn a_framed_request_reads_back_as_its_type_and_body(
            message: u16,
            plugin: u32,
            token: String,
            body: Vec<u8>,
        ) {
            for protocol in Protocol::NEWEST_FIRST {
                let credential = Credential { plugin, token: token.clone() };
                let frame = request(protocol, MessageType(message), &credential, &body);
                let len = u32::try_from(frame.len() - 4).unwrap();
                proptest::prop_assert_eq!(&frame[..4], len.to_be_bytes());
                let read = reply(&frame[4..], protocol);
                proptest::prop_assert_eq!(read, Ok((MessageType(message), body.as_slice())));
            }
        }
    }
}
